"""Tests for cloud_tasks.queue_manager.gcp: GCPPubSubQueue and GCP Pub/Sub operations."""

# Manually verified 4/29/2025

import asyncio
import json
import logging
import sys
import time
import uuid
import warnings
from pathlib import Path
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import pytest
from google.api_core import exceptions as gcp_exceptions

# Add the src directory to the path so we can import cloud_tasks modules
sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from cloud_tasks.queue_manager.gcp import GCPPubSubQueue  # noqa

#: The maximum ack deadline GCP Pub/Sub accepts, per its published limits. Deliberately
#: spelled out here instead of read from GCPPubSubQueue._MAXIMUM_VISIBILITY_TIMEOUT: these
#: tests exist to pin that constant to the real GCP limit, and sourcing the expected value
#: from the code under test would make them pass for any value at all - which is how the
#: constant sat at 30 seconds undetected.
GCP_MAX_ACK_DEADLINE_SECONDS = 600

# Filter coroutine warnings for these tests
warnings.filterwarnings("ignore", message="coroutine .* was never awaited")


def make_subscription(
    topic: str = "projects/test-project/topics/test-queue-topic",
    ack_deadline_seconds: int = 60,
) -> MagicMock:
    """Build a stand-in for a Pub/Sub Subscription as get_subscription returns it.

    Parameters:
        topic: Value of the subscription's topic field. GCPPubSubQueue refuses to use a
            subscription that is attached to anything but its own topic, and Pub/Sub reports
            "_deleted-topic_" for a subscription whose topic has been deleted.
        ack_deadline_seconds: Value of the subscription's ack_deadline_seconds field.

    Returns:
        A MagicMock with the topic and ack_deadline_seconds attributes set.
    """
    subscription = MagicMock()
    subscription.topic = topic
    subscription.ack_deadline_seconds = ack_deadline_seconds
    return subscription


@pytest.fixture
def mock_pubsub_client():
    """Create mocked Pub/Sub clients with all necessary method mocks.

    The topic and subscription operations are backed by enough state that a resource created
    through the mock is afterwards reported by get_topic/get_subscription, and is gone again
    once it has been deleted. GCPPubSubQueue reads a subscription back before it will publish
    to a queue, so a mock whose get_subscription always raised NotFound could never be used to
    reach the code past creation. A test that wants a different answer can still override the
    side_effect of any individual method.
    """
    with (
        patch("cloud_tasks.queue_manager.gcp.PublisherClient") as mock_publisher_cls,
        patch("cloud_tasks.queue_manager.gcp.SubscriberClient") as mock_subscriber_cls,
        # The queue is reached as whatever the runner runs as, so building one asks for
        # the runner's credentials
        patch(
            "cloud_tasks.common.gcp_credentials.get_default_credentials",
            return_value=(MagicMock(), "test-project"),
        ),
        patch(
            "cloud_tasks.queue_manager.gcp.time.sleep"
        ),  # Avoid real 2s sleep while creating a topic or subscription
    ):
        # Create the mock instances
        publisher = MagicMock()
        subscriber = MagicMock()

        # Set up the class mocks to return our instances
        mock_publisher_cls.return_value = publisher
        mock_subscriber_cls.return_value = subscriber

        # Mock the from_service_account_file class methods
        mock_publisher_cls.from_service_account_file.return_value = publisher
        mock_subscriber_cls.from_service_account_file.return_value = subscriber

        # Setup mock topic and subscription paths
        publisher.topic_path.return_value = "projects/test-project/topics/test-queue-topic"
        subscriber.subscription_path.return_value = (
            "projects/test-project/subscriptions/test-queue-subscription"
        )

        # What the fake Pub/Sub currently holds; neither resource exists to begin with
        state = {"topic": None, "subscription": None}

        def get_topic(request=None, **kwargs):
            if state["topic"] is None:
                raise gcp_exceptions.NotFound("Topic not found")
            return state["topic"]

        def create_topic(request=None, **kwargs):
            state["topic"] = MagicMock(name="test-topic")
            return state["topic"]

        def delete_topic(request=None, **kwargs):
            state["topic"] = None

        def get_subscription(request=None, **kwargs):
            if state["subscription"] is None:
                raise gcp_exceptions.NotFound("Subscription not found")
            return state["subscription"]

        def create_subscription(request=None, **kwargs):
            request = request or {}
            state["subscription"] = make_subscription(
                topic=request.get("topic", publisher.topic_path.return_value),
                ack_deadline_seconds=request.get("ack_deadline_seconds"),
            )
            return state["subscription"]

        def delete_subscription(request=None, **kwargs):
            state["subscription"] = None

        # Mock the topic operations
        publisher.get_topic.side_effect = get_topic
        publisher.create_topic.side_effect = create_topic
        publisher.delete_topic.side_effect = delete_topic

        # Mock the subscription operations
        subscriber.get_subscription.side_effect = get_subscription
        subscriber.create_subscription.side_effect = create_subscription
        subscriber.delete_subscription.side_effect = delete_subscription

        # Setup mock pull for queue depth
        mock_pull_response = MagicMock()
        mock_pull_response.received_messages = []
        subscriber.pull.return_value = mock_pull_response

        yield (publisher, subscriber)


@pytest.fixture
def gcp_config():
    """Create a mock GCP configuration."""
    return MagicMock(
        project_id="test-project",
        queue_name="test-queue",
        credentials_file=None,  # Test with default credentials
        runner_service_account=None,
        exactly_once_queue=False,
    )


@pytest.fixture
def gcp_queue(mock_pubsub_client, gcp_config):
    """Fixture to provide a GCPPubSubQueue instance."""
    return GCPPubSubQueue(gcp_config)


def test_gcp_init_no_config_no_queue_name() -> None:
    """GCPPubSubQueue raises ValueError when both gcp_config and queue_name are missing."""
    with pytest.raises(ValueError) as exc_info:
        GCPPubSubQueue(None)
    assert "either gcp_config or queue_name must be provided" in str(exc_info.value).lower()


def test_gcp_init_queue_name_required() -> None:
    """GCPPubSubQueue raises ValueError when gcp_config has no queue_name and queue_name not passed."""
    config = MagicMock()
    config.queue_name = None
    config.exactly_once_queue = False
    with pytest.raises(ValueError) as exc_info:
        GCPPubSubQueue(config)
    assert "queue name is required" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_initialize(gcp_queue, mock_pubsub_client):
    """Test initializing the GCP Pub/Sub queue."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Verify paths are set up correctly
    assert gcp_queue._topic_path == "projects/test-project/topics/test-queue-topic"
    assert (
        gcp_queue._subscription_path
        == "projects/test-project/subscriptions/test-queue-subscription"
    )

    # Topic and subscription should not be created yet (lazy initialization)
    assert not mock_publisher.create_topic.called
    assert not mock_subscriber.create_subscription.called

    # Trigger creation by sending a task
    task_id = f"test-task-{uuid.uuid4()}"
    task_data = {"value": 42}
    await gcp_queue.send_task(task_id, task_data)

    # Now verify that topic and subscription were created
    assert mock_publisher.create_topic.called
    assert mock_subscriber.create_subscription.called


@pytest.mark.asyncio
async def test_send_task(gcp_queue, mock_pubsub_client):
    """Test sending a task to the queue."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Setup mock for publisher.publish
    future = MagicMock()
    future.result.return_value = "message-id-1234"
    mock_publisher.publish.return_value = future

    # Send task
    task_id = f"test-task-{uuid.uuid4()}"
    task_data = {"value": 42}
    await gcp_queue.send_task(task_id, task_data)

    # Verify publish was called
    mock_publisher.publish.assert_called_once()
    args, kwargs = mock_publisher.publish.call_args
    assert args[0] == gcp_queue._topic_path
    assert "data" in kwargs
    assert json.loads(kwargs["data"].decode("utf-8"))["task_id"] == task_id


@pytest.mark.asyncio
async def test_receive_tasks(gcp_queue, mock_pubsub_client):
    """Test receiving tasks from the queue."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Create a mock message
    mock_message = MagicMock()
    mock_message.ack_id = "test-ack-id"
    mock_message.message = MagicMock()
    mock_message.message.data = b'{"task_id": "test-task-id", "data": {"key": "value"}}'

    # Create a mock response with the message
    mock_response = MagicMock()
    mock_response.received_messages = [mock_message]
    mock_subscriber.pull.return_value = mock_response

    # Receive tasks
    tasks = await gcp_queue.receive_tasks(max_count=2)

    # Verify pull was called
    mock_subscriber.pull.assert_called_with(
        request={
            "subscription": gcp_queue._subscription_path,
            "max_messages": 2,
        }
    )

    # Verify returned tasks
    assert len(tasks) == 1
    assert tasks[0]["task_id"] == "test-task-id"
    assert tasks[0]["data"] == {"key": "value"}
    assert tasks[0]["ack_id"] == "test-ack-id"


@pytest.mark.asyncio
async def test_acknowledge_task(gcp_queue, mock_pubsub_client):
    """Test completing a task."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Complete task
    await gcp_queue.acknowledge_task("test-ack-id")

    # Verify acknowledge was called
    mock_subscriber.acknowledge.assert_called_with(
        request={
            "subscription": gcp_queue._subscription_path,
            "ack_ids": ["test-ack-id"],
        }
    )


@pytest.mark.asyncio
async def test_send_message_quiet(gcp_queue, mock_pubsub_client, caplog: pytest.LogCaptureFixture):
    """send_message with _quiet=True does not log debug (covers _quiet branch)."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    future = MagicMock()
    future.result.return_value = "msg-id"
    mock_publisher.publish.return_value = future
    with caplog.at_level(logging.DEBUG):
        await gcp_queue.send_message({"task_id": "t1", "data": {}}, _quiet=True)
    mock_publisher.publish.assert_called_once()
    debug_records = [r for r in caplog.records if r.levelname == "DEBUG"]
    assert not any(
        "send" in r.message.lower() or "publish" in r.message.lower() for r in debug_records
    )


@pytest.mark.asyncio
async def test_receive_messages_exactly_once(mock_pubsub_client):
    """receive_messages with exactly_once=True uses _receive_messages_exactly_once path."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    config = MagicMock(
        project_id="test-project",
        queue_name="test-queue",
        credentials_file=None,
        runner_service_account=None,
        exactly_once_queue=True,
    )
    queue = GCPPubSubQueue(config)
    queue._topic_path = "projects/test-project/topics/test-queue-topic"
    queue._subscription_path = "projects/test-project/subscriptions/test-queue-subscription"
    queue._message_queue = asyncio.Queue()
    queue._message_queue.put_nowait(
        {
            "message_id": "m1",
            "data": {"task_id": "t1", "data": {"x": 1}},
            "ack_id": "ack1",
        }
    )
    with patch.object(queue, "_create_topic_and_subscription", new_callable=AsyncMock):
        with patch.object(queue, "_start_streaming_pull"):
            messages = await queue.receive_messages(max_count=2, acknowledge=True)
    assert len(messages) == 1
    assert messages[0]["message_id"] == "m1"
    assert messages[0]["data"]["task_id"] == "t1"


@pytest.mark.asyncio
async def test_cancel_streaming_pull_exactly_once(mock_pubsub_client):
    """_cancel_streaming_pull when exactly_once and future set cancels and clears future."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    config = MagicMock(
        project_id="test-project",
        queue_name="test-queue",
        credentials_file=None,
        runner_service_account=None,
        exactly_once_queue=True,
    )
    queue = GCPPubSubQueue(config)
    mock_future = MagicMock()
    mock_future.cancel.return_value = None
    mock_future.result.side_effect = Exception("cancelled")
    queue._streaming_pull_future = mock_future
    with patch.object(asyncio, "get_event_loop") as mock_loop:
        mock_loop.return_value.run_in_executor = AsyncMock(side_effect=Exception("cancelled"))
        await queue._cancel_streaming_pull()
    mock_future.cancel.assert_called_once()
    assert queue._streaming_pull_future is None


@pytest.mark.asyncio
async def test_retry_task(gcp_queue, mock_pubsub_client):
    """Test failing a task."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Fail task
    await gcp_queue.retry_task("test-ack-id")

    # Verify modify_ack_deadline was called with 0 seconds
    mock_subscriber.modify_ack_deadline.assert_called_with(
        request={
            "subscription": gcp_queue._subscription_path,
            "ack_ids": ["test-ack-id"],
            "ack_deadline_seconds": 0,
        }
    )


@pytest.mark.asyncio
async def test_get_queue_depth(gcp_queue, mock_pubsub_client):
    """Test getting the queue depth."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # The depth of a queue that doesn't exist is unknown, so create it first
    await gcp_queue.ensure_queue_ready()

    # Mock the monitoring client and query
    with (
        patch("cloud_tasks.queue_manager.gcp.monitoring_v3.MetricServiceClient") as mock_client,
        patch("cloud_tasks.queue_manager.gcp.query.Query") as mock_query_class,
    ):
        # Create mock point with value
        mock_point = MagicMock()
        mock_point.value.int64_value = 5

        # Create mock time series with point
        mock_time_series = MagicMock()
        mock_time_series.points = [mock_point]

        # Setup the mock query
        mock_query = MagicMock()
        # Make it iterable
        mock_query.__iter__.return_value = [mock_time_series]
        # Add select_resources method that returns self
        mock_query.select_resources = MagicMock(return_value=mock_query)
        mock_query_class.return_value = mock_query

        # Setup the mock client
        mock_client.return_value = MagicMock()

        # Get queue depth
        depth = await gcp_queue.get_queue_depth()

        # Verify depth is correct (5 undelivered messages + 0 in queue)
        assert depth == 5

        # Verify monitoring client was called correctly
        mock_client.assert_called_once()
        mock_query_class.assert_called_once_with(
            mock_client.return_value,
            gcp_queue._project_id,
            "pubsub.googleapis.com/subscription/num_undelivered_messages",
            end_time=ANY,  # Use ANY to ignore the exact time
            minutes=1,
        )
        mock_query.select_resources.assert_called_once_with(
            subscription_id=gcp_queue._subscription_name
        )


@pytest.mark.asyncio
async def test_purge_queue(gcp_queue, mock_pubsub_client):
    """Test purging the queue."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Patch asyncio.sleep to an async no-op
    async def no_sleep(*args, **kwargs):
        pass

    with patch("asyncio.sleep", side_effect=no_sleep):
        # Purge queue
        await gcp_queue.purge_queue()

    # Verify delete_subscription was called
    mock_subscriber.delete_subscription.assert_called_with(
        request={"subscription": gcp_queue._subscription_path}
    )

    # Verify create_subscription was called to recreate the queue
    mock_subscriber.create_subscription.assert_called_once()
    args = mock_subscriber.create_subscription.call_args.kwargs["request"]
    assert args["name"] == gcp_queue._subscription_path
    assert args["topic"] == gcp_queue._topic_path
    assert args["message_retention_duration"]["seconds"] == 7 * 24 * 60 * 60
    assert args["ack_deadline_seconds"] == 60
    assert args["enable_exactly_once_delivery"] == gcp_queue._exactly_once


@pytest.mark.asyncio
async def test_initialization(mock_pubsub_client, gcp_config):
    """Test that queue initialization properly sets up topic and subscription paths."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Create the queue, which should set up paths but not create resources yet
    gcp_queue = GCPPubSubQueue(gcp_config)

    # Verify topic and subscription paths are set up correctly
    assert gcp_queue._topic_path == "projects/test-project/topics/test-queue-topic"
    assert (
        gcp_queue._subscription_path
        == "projects/test-project/subscriptions/test-queue-subscription"
    )

    # Topic and subscription should not be created yet
    assert not mock_publisher.create_topic.called
    assert not mock_subscriber.create_subscription.called

    # Trigger creation by sending a task
    task_id = f"test-task-{uuid.uuid4()}"
    task_data = {"value": 42}
    await gcp_queue.send_task(task_id, task_data)

    # Now verify topic creation was attempted with correct parameters
    mock_publisher.create_topic.assert_called_with(
        request={"name": "projects/test-project/topics/test-queue-topic"}
    )

    # Verify subscription creation was attempted with correct parameters, and that the
    # subscription was read back before anything was published to the topic
    mock_subscriber.get_subscription.assert_called_with(
        request={"subscription": "projects/test-project/subscriptions/test-queue-subscription"}
    )
    mock_subscriber.create_subscription.assert_called_with(
        request={
            "name": "projects/test-project/subscriptions/test-queue-subscription",
            "topic": "projects/test-project/topics/test-queue-topic",
            "message_retention_duration": {"seconds": 7 * 24 * 60 * 60},
            "enable_exactly_once_delivery": False,
            "ack_deadline_seconds": 60,
        }
    )


@pytest.mark.asyncio
async def test_delete_queue_success(gcp_queue, mock_pubsub_client):
    """Test successful deletion of both subscription and topic."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Reset the NotFound side effects since we want deletion to succeed
    mock_subscriber.delete_subscription.side_effect = None
    mock_publisher.delete_topic.side_effect = None

    # Delete the queue
    await gcp_queue.delete_queue()

    # Verify subscription was deleted
    mock_subscriber.delete_subscription.assert_called_with(
        request={"subscription": gcp_queue._subscription_path}
    )

    # Verify topic was deleted
    mock_publisher.delete_topic.assert_called_with(request={"topic": gcp_queue._topic_path})

    # Verify both components are marked as not existing
    assert not gcp_queue._subscription_exists
    assert not gcp_queue._topic_exists


@pytest.mark.asyncio
async def test_delete_queue_not_found(gcp_queue, mock_pubsub_client):
    """Test deletion when queue components don't exist."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Set up NotFound errors for both subscription and topic
    mock_subscriber.delete_subscription.side_effect = gcp_exceptions.NotFound(
        "Subscription not found"
    )
    mock_publisher.delete_topic.side_effect = gcp_exceptions.NotFound("Topic not found")

    # Delete should succeed even if components don't exist
    await gcp_queue.delete_queue()

    # Verify deletion was attempted
    mock_subscriber.delete_subscription.assert_called_with(
        request={"subscription": gcp_queue._subscription_path}
    )
    mock_publisher.delete_topic.assert_called_with(request={"topic": gcp_queue._topic_path})

    # Verify both components are marked as not existing
    assert not gcp_queue._subscription_exists
    assert not gcp_queue._topic_exists


@pytest.mark.asyncio
async def test_delete_queue_partial_failure(gcp_queue, mock_pubsub_client):
    """Test handling of errors during queue deletion."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Set up subscription deletion to succeed but topic deletion to fail
    mock_subscriber.delete_subscription.side_effect = None
    mock_publisher.delete_topic.side_effect = gcp_exceptions.PermissionDenied("Permission denied")

    # Set initial state
    gcp_queue._subscription_exists = True
    gcp_queue._topic_exists = True

    # Attempt to delete the queue
    with pytest.raises(gcp_exceptions.PermissionDenied) as exc_info:
        await gcp_queue.delete_queue()
    assert "permission" in str(exc_info.value).lower() or "denied" in str(exc_info.value).lower()

    # Verify subscription deletion was attempted
    mock_subscriber.delete_subscription.assert_called_with(
        request={"subscription": gcp_queue._subscription_path}
    )

    # Verify topic deletion was attempted
    mock_publisher.delete_topic.assert_called_with(request={"topic": gcp_queue._topic_path})

    # Verify subscription state was updated
    assert not gcp_queue._subscription_exists


@pytest.mark.asyncio
async def test_purge_queue_delete_error(gcp_queue, mock_pubsub_client):
    """Test handling of errors during queue purging."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Setup delete_subscription to raise an error
    mock_subscriber.delete_subscription.side_effect = gcp_exceptions.PermissionDenied(
        "Permission denied"
    )

    # Patch asyncio.sleep to an async no-op
    async def no_sleep(*args, **kwargs):
        pass

    with patch("asyncio.sleep", side_effect=no_sleep):
        # Attempt to purge queue
        with pytest.raises(gcp_exceptions.PermissionDenied) as exc_info:
            await gcp_queue.purge_queue()
        assert (
            "permission" in str(exc_info.value).lower() or "denied" in str(exc_info.value).lower()
        )

    # Verify deletion was attempted
    mock_subscriber.delete_subscription.assert_called_with(
        request={"subscription": gcp_queue._subscription_path}
    )

    # Verify create was not called since delete failed
    assert not mock_subscriber.create_subscription.called


@pytest.mark.asyncio
async def test_purge_queue_recreation_error(gcp_queue, mock_pubsub_client):
    """Test handling of errors during queue recreation after purge."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Setup create_subscription to raise an error
    mock_subscriber.create_subscription.side_effect = gcp_exceptions.PermissionDenied(
        "Permission denied"
    )

    # Patch asyncio.sleep to an async no-op
    async def no_sleep(*args, **kwargs):
        pass

    with patch("asyncio.sleep", side_effect=no_sleep):
        # Attempt to purge queue
        with pytest.raises(gcp_exceptions.PermissionDenied) as exc_info:
            await gcp_queue.purge_queue()
        assert (
            "permission" in str(exc_info.value).lower() or "denied" in str(exc_info.value).lower()
        )

    # Verify deletion succeeded
    mock_subscriber.delete_subscription.assert_called_with(
        request={"subscription": gcp_queue._subscription_path}
    )

    # Verify creation was attempted with correct parameters
    mock_subscriber.create_subscription.assert_called_once()
    args = mock_subscriber.create_subscription.call_args.kwargs["request"]
    assert args["name"] == gcp_queue._subscription_path
    assert args["topic"] == gcp_queue._topic_path
    assert args["message_retention_duration"]["seconds"] == 7 * 24 * 60 * 60
    assert args["ack_deadline_seconds"] == 60


@pytest.mark.asyncio
async def test_purge_queue_with_delay(gcp_queue, mock_pubsub_client):
    """Test queue purging with delay between delete and create."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Track time of operations
    delete_time = None
    create_time = None

    # Mock delete_subscription to record time
    original_delete = mock_subscriber.delete_subscription

    def delete_with_timestamp(*args, **kwargs):
        nonlocal delete_time
        delete_time = time.time()
        return original_delete(*args, **kwargs)

    mock_subscriber.delete_subscription = MagicMock(side_effect=delete_with_timestamp)

    # Mock create_subscription to record time
    original_create = mock_subscriber.create_subscription

    def create_with_timestamp(*args, **kwargs):
        nonlocal create_time
        create_time = time.time()
        return original_create(*args, **kwargs)

    mock_subscriber.create_subscription = MagicMock(side_effect=create_with_timestamp)

    # Patch asyncio.sleep to an async no-op
    async def no_sleep(*args, **kwargs):
        pass

    with patch("asyncio.sleep", side_effect=no_sleep):
        # Purge queue
        await gcp_queue.purge_queue()

    # Verify operations happened with no delay (since we patched sleep)
    assert delete_time is not None
    assert create_time is not None
    # No need to check delay since we patched sleep


@pytest.mark.asyncio
async def test_delete_queue_subscription_error_handling(gcp_queue, mock_pubsub_client):
    """Test detailed error handling during subscription deletion."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Test different error types
    error_types = [
        gcp_exceptions.ServiceUnavailable("Service unavailable"),
        gcp_exceptions.DeadlineExceeded("Deadline exceeded"),
        gcp_exceptions.Aborted("Operation aborted"),
        gcp_exceptions.InternalServerError("Internal error"),
    ]

    for error in error_types:
        # Reset mocks
        mock_subscriber.delete_subscription.reset_mock()
        mock_publisher.delete_topic.reset_mock()

        # Setup error
        mock_subscriber.delete_subscription.side_effect = error

        # Attempt to delete queue
        with pytest.raises(type(error)) as exc_info:
            await gcp_queue.delete_queue()
        assert str(error).lower() in str(exc_info.value).lower()

        # Verify deletion was attempted
        mock_subscriber.delete_subscription.assert_called_once_with(
            request={"subscription": gcp_queue._subscription_path}
        )

        # Verify topic deletion was not attempted
        assert not mock_publisher.delete_topic.called


@pytest.mark.asyncio
async def test_delete_queue_concurrent_deletion(gcp_queue, mock_pubsub_client):
    """Test handling of concurrent deletion scenarios."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Simulate subscription already deleted between check and delete
    def subscription_race_condition(*args, **kwargs):
        raise gcp_exceptions.NotFound("Subscription was deleted concurrently")

    mock_subscriber.delete_subscription.side_effect = subscription_race_condition

    # Simulate topic already deleted between check and delete
    def topic_race_condition(*args, **kwargs):
        raise gcp_exceptions.NotFound("Topic was deleted concurrently")

    mock_publisher.delete_topic.side_effect = topic_race_condition

    # Delete should succeed even with concurrent deletions
    await gcp_queue.delete_queue()

    # Verify both deletion attempts were made
    mock_subscriber.delete_subscription.assert_called_with(
        request={"subscription": gcp_queue._subscription_path}
    )
    mock_publisher.delete_topic.assert_called_with(request={"topic": gcp_queue._topic_path})

    # Verify both components are marked as not existing
    assert not gcp_queue._subscription_exists
    assert not gcp_queue._topic_exists


@pytest.mark.asyncio
async def test_initialization_missing_queue_name():
    """Test initialization with missing queue name."""
    with pytest.raises(ValueError, match="Queue name is required"):
        GCPPubSubQueue(gcp_config=MagicMock(queue_name=None))


@pytest.mark.asyncio
async def test_initialization_with_project_id_kwarg(mock_pubsub_client):
    """Test initialization with project_id provided as kwarg."""
    queue = GCPPubSubQueue(
        gcp_config=MagicMock(
            queue_name="test-queue",
            project_id="default-project",
            credentials_file=None,  # Use default credentials
            runner_service_account=None,
        ),
        project_id="override-project",
    )
    assert queue._project_id == "override-project"


@pytest.mark.asyncio
async def test_topic_read_error(
    gcp_queue: GCPPubSubQueue, mock_pubsub_client: tuple[MagicMock, MagicMock]
) -> None:
    """An error other than NotFound while reading the topic is propagated."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_publisher.get_topic.side_effect = gcp_exceptions.PermissionDenied("Permission denied")

    with pytest.raises(gcp_exceptions.PermissionDenied) as exc_info:
        await gcp_queue.delete_queue()
    assert "permission" in str(exc_info.value).lower() or "denied" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_subscription_read_error(
    gcp_queue: GCPPubSubQueue, mock_pubsub_client: tuple[MagicMock, MagicMock]
) -> None:
    """An error other than NotFound while reading the subscription is propagated."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.get_subscription.side_effect = gcp_exceptions.PermissionDenied(
        "Permission denied"
    )

    with pytest.raises(gcp_exceptions.PermissionDenied) as exc_info:
        await gcp_queue.ensure_queue_ready()
    assert "permission" in str(exc_info.value).lower() or "denied" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_topic_creation_error(gcp_queue, mock_pubsub_client):
    """Test error handling during topic creation."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_publisher.create_topic.side_effect = gcp_exceptions.PermissionDenied("Permission denied")
    gcp_queue._topic_exists = False

    with pytest.raises(gcp_exceptions.PermissionDenied) as exc_info:
        await gcp_queue.send_task("test-task", {"data": "test"})
    assert "permission" in str(exc_info.value).lower() or "denied" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_subscription_creation_error(gcp_queue, mock_pubsub_client):
    """Test error handling during subscription creation."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.create_subscription.side_effect = gcp_exceptions.PermissionDenied(
        "Permission denied"
    )
    gcp_queue._subscription_exists = False

    with pytest.raises(gcp_exceptions.PermissionDenied) as exc_info:
        await gcp_queue.receive_tasks()
    assert "permission" in str(exc_info.value).lower() or "denied" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_send_task_publish_error(gcp_queue, mock_pubsub_client):
    """Test error handling during task publishing."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    future = MagicMock()
    future.result.side_effect = gcp_exceptions.DeadlineExceeded("Deadline exceeded")
    mock_publisher.publish.return_value = future

    with pytest.raises(gcp_exceptions.DeadlineExceeded) as exc_info:
        await gcp_queue.send_task("test-task", {"data": "test"})
    assert "deadline" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_receive_tasks_pull_error(gcp_queue, mock_pubsub_client):
    """Test error handling during task receiving."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.pull.side_effect = gcp_exceptions.DeadlineExceeded("Deadline exceeded")

    with pytest.raises(gcp_exceptions.DeadlineExceeded) as exc_info:
        await gcp_queue.receive_tasks()
    assert "deadline" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_acknowledge_task_error(gcp_queue, mock_pubsub_client):
    """Test error handling during task completion."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.acknowledge.side_effect = gcp_exceptions.InvalidArgument("Invalid ack_id")

    with pytest.raises(gcp_exceptions.InvalidArgument) as exc_info:
        await gcp_queue.acknowledge_task("invalid-ack-id")
    assert "invalid" in str(exc_info.value).lower() or "ack" in str(exc_info.value).lower()


def test_get_max_visibility_timeout(gcp_queue: GCPPubSubQueue) -> None:
    """Test that the maximum visibility timeout matches GCP's published ack
    deadline limit."""
    assert gcp_queue.get_max_visibility_timeout() == GCP_MAX_ACK_DEADLINE_SECONDS


@pytest.mark.asyncio
async def test_extend_message_visibility_clips_to_maximum(
    gcp_queue: GCPPubSubQueue, mock_pubsub_client: tuple[MagicMock, MagicMock]
) -> None:
    """Test that extend_message_visibility clips timeouts above GCP's maximum."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    await gcp_queue.extend_message_visibility("test-ack-id", 10000)

    mock_subscriber.modify_ack_deadline.assert_called_once_with(
        request={
            "subscription": gcp_queue._subscription_path,
            "ack_ids": ["test-ack-id"],
            "ack_deadline_seconds": GCP_MAX_ACK_DEADLINE_SECONDS,
        }
    )


@pytest.mark.asyncio
async def test_extend_message_visibility_below_maximum(
    gcp_queue: GCPPubSubQueue, mock_pubsub_client: tuple[MagicMock, MagicMock]
) -> None:
    """Test that extend_message_visibility passes through timeouts below the maximum."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    await gcp_queue.extend_message_visibility("test-ack-id", 120)

    mock_subscriber.modify_ack_deadline.assert_called_once_with(
        request={
            "subscription": gcp_queue._subscription_path,
            "ack_ids": ["test-ack-id"],
            "ack_deadline_seconds": 120,
        }
    )


@pytest.mark.asyncio
async def test_visibility_timeout_capped_at_gcp_maximum(
    mock_pubsub_client: tuple[MagicMock, MagicMock], gcp_config: MagicMock
) -> None:
    """Test that a visibility_timeout above GCP's maximum is capped at that maximum."""
    queue = GCPPubSubQueue(gcp_config, visibility_timeout=10010)
    assert queue._visibility_timeout == GCP_MAX_ACK_DEADLINE_SECONDS


@pytest.mark.asyncio
async def test_retry_task_error(gcp_queue, mock_pubsub_client):
    """Test error handling during task failure."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.modify_ack_deadline.side_effect = gcp_exceptions.InvalidArgument(
        "Invalid ack_id"
    )

    with pytest.raises(gcp_exceptions.InvalidArgument) as exc_info:
        await gcp_queue.retry_task("invalid-ack-id")
    assert "invalid" in str(exc_info.value).lower() or "ack" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_get_queue_depth_pull_error_handling(gcp_queue, mock_pubsub_client):
    """Test error handling during queue depth check."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # The depth of a queue that doesn't exist is unknown, so create it first
    await gcp_queue.ensure_queue_ready()

    # Mock the monitoring client and query
    with (
        patch("cloud_tasks.queue_manager.gcp.monitoring_v3.MetricServiceClient") as mock_client,
        patch("cloud_tasks.queue_manager.gcp.query.Query") as mock_query_class,
    ):
        # Setup the mock query to raise ServiceUnavailable
        mock_query = MagicMock()
        mock_query.__iter__.side_effect = gcp_exceptions.ServiceUnavailable("Service unavailable")
        mock_query.select_resources = MagicMock(return_value=mock_query)
        mock_query_class.return_value = mock_query

        # Setup the mock client
        mock_client.return_value = MagicMock()

        # Test that the error is propagated
        with pytest.raises(gcp_exceptions.ServiceUnavailable) as exc_info:
            await gcp_queue.get_queue_depth()
        assert (
            "unavailable" in str(exc_info.value).lower() or "service" in str(exc_info.value).lower()
        )

        # Verify monitoring client was called correctly
        mock_client.assert_called_once()
        mock_query_class.assert_called_once_with(
            mock_client.return_value,
            gcp_queue._project_id,
            "pubsub.googleapis.com/subscription/num_undelivered_messages",
            end_time=ANY,  # Use ANY to ignore the exact time
            minutes=1,
        )
        mock_query.select_resources.assert_called_once_with(
            subscription_id=gcp_queue._subscription_name
        )


@pytest.mark.asyncio
async def test_purge_queue_delete_error_handling(gcp_queue, mock_pubsub_client):
    """Test error handling during queue purging."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.delete_subscription.side_effect = gcp_exceptions.PermissionDenied(
        "Permission denied"
    )

    with pytest.raises(gcp_exceptions.PermissionDenied) as exc_info:
        await gcp_queue.purge_queue()
    assert "permission" in str(exc_info.value).lower() or "denied" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_delete_queue_error_handling(gcp_queue, mock_pubsub_client):
    """Test error handling during queue deletion."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.delete_subscription.side_effect = gcp_exceptions.PermissionDenied(
        "Permission denied"
    )

    with pytest.raises(gcp_exceptions.PermissionDenied) as exc_info:
        await gcp_queue.delete_queue()
    assert "permission" in str(exc_info.value).lower() or "denied" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_construction_does_not_read_pubsub(
    mock_pubsub_client: tuple[MagicMock, MagicMock],
) -> None:
    """Constructing a queue must not ask Pub/Sub whether the queue already exists.

    A get_topic/get_subscription probe made moments after the queue was deleted can still
    report the deleted resources. A queue object that believed them would skip creating the
    subscription, and every task it published would then be dropped by Pub/Sub in silence
    (issue #56), so construction reads nothing and creation is attempted when the queue is
    first used.
    """
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_publisher.get_topic.side_effect = gcp_exceptions.ServerError("Internal error")
    mock_subscriber.get_subscription.side_effect = gcp_exceptions.ServerError("Internal error")

    queue = GCPPubSubQueue(
        gcp_config=MagicMock(
            queue_name="test-queue",
            project_id="test-project",
            credentials_file=None,
            runner_service_account=None,
        )
    )

    assert not mock_publisher.get_topic.called
    assert not mock_subscriber.get_subscription.called
    assert not queue._topic_exists
    assert not queue._subscription_exists


@pytest.mark.asyncio
async def test_send_task_error_handling(gcp_queue, mock_pubsub_client):
    """Test error handling during task sending."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_publisher.publish.side_effect = gcp_exceptions.ServerError("Internal error")

    with pytest.raises(gcp_exceptions.ServerError) as exc_info:
        await gcp_queue.send_task("test-task", {"data": "test"})
    assert "error" in str(exc_info.value).lower() or "internal" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_receive_tasks_error_handling(gcp_queue, mock_pubsub_client):
    """Test error handling during task receiving."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.acknowledge.side_effect = gcp_exceptions.ServerError("Internal error")

    # Create a mock message
    mock_message = MagicMock()
    mock_message.ack_id = "test-ack-id"
    mock_message.message = MagicMock()
    mock_message.message.data = b'{"task_id": "test-task-id", "data": {"key": "value"}}'

    # Create a mock response with the message
    mock_response = MagicMock()
    mock_response.received_messages = [mock_message]
    mock_subscriber.pull.return_value = mock_response

    # Set logger to debug for this test; restore original level afterward
    original_level = gcp_queue._logger.level
    try:
        gcp_queue._logger.setLevel(logging.DEBUG)
        with pytest.raises(gcp_exceptions.ServerError) as exc_info:
            await gcp_queue.receive_tasks(acknowledge=True)
        assert "error" in str(exc_info.value).lower() or "internal" in str(exc_info.value).lower()
    finally:
        gcp_queue._logger.setLevel(original_level)


@pytest.mark.asyncio
@pytest.mark.timeout(5)
async def test_initialization_with_explicit_queue_name(mock_pubsub_client, gcp_config):
    """Test initialization with explicitly provided queue name (mock_pubsub_client required)."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    # Paths used when queue_name is explicit
    mock_publisher.topic_path.return_value = "projects/test-project/topics/explicit-queue-topic"
    mock_subscriber.subscription_path.return_value = (
        "projects/test-project/subscriptions/explicit-queue-subscription"
    )
    mock_publisher.get_topic.side_effect = gcp_exceptions.NotFound("Topic not found")
    mock_subscriber.get_subscription.side_effect = gcp_exceptions.NotFound("Subscription not found")

    # Create queue with explicit queue name (uses mocked clients from fixture)
    queue = GCPPubSubQueue(
        gcp_config=gcp_config,
        queue_name="explicit-queue",  # This should be used
    )

    # Verify the explicit queue name was used
    assert queue._queue_name == "explicit-queue"
    assert queue._topic_name == "explicit-queue-topic"
    assert queue._subscription_name == "explicit-queue-subscription"


@pytest.mark.asyncio
async def test_ensure_queue_ready_creates_subscription_reported_as_deleted(
    gcp_queue: GCPPubSubQueue, mock_pubsub_client: tuple[MagicMock, MagicMock]
) -> None:
    """A queue whose deletion Pub/Sub has not caught up with is still created.

    This is the failure in issue #56: the subscription had just been deleted, Pub/Sub still
    reported it, and the run published two tasks into a topic that no subscription was attached
    to. Both were lost with no error and the workers sat idle.
    """
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Pub/Sub still reports the deleted subscription the first time it is asked about it
    stale = [make_subscription()]

    def get_subscription(request=None, **kwargs):
        if stale:
            return stale.pop()
        raise gcp_exceptions.NotFound("Subscription not found")

    mock_subscriber.get_subscription.side_effect = get_subscription

    await gcp_queue.ensure_queue_ready()

    assert mock_subscriber.create_subscription.called
    assert gcp_queue._subscription_exists


@pytest.mark.asyncio
async def test_create_topic_subscription_already_exists(gcp_queue, mock_pubsub_client, caplog):
    """Test handling of AlreadyExists exception when creating topic and subscription."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Configure topic and subscription to not exist initially
    gcp_queue._topic_exists = False
    gcp_queue._subscription_exists = False

    # Make create_topic and create_subscription raise AlreadyExists, with the subscription
    # that already exists attached to this queue's topic
    mock_publisher.create_topic.side_effect = gcp_exceptions.AlreadyExists("Topic already exists")
    mock_subscriber.create_subscription.side_effect = gcp_exceptions.AlreadyExists(
        "Subscription already exists"
    )
    mock_subscriber.get_subscription.side_effect = None
    mock_subscriber.get_subscription.return_value = make_subscription()

    # Try to send a task which will trigger topic and subscription creation
    with caplog.at_level(logging.INFO):
        await gcp_queue.send_task("test-task", {"data": "test"})

        # Verify the appropriate log messages
        assert any(
            'Topic "test-queue-topic" already exists (created by another process)' in record.message
            for record in caplog.records
        )

    # Verify both flags were set to True
    assert gcp_queue._topic_exists is True
    assert gcp_queue._subscription_exists is True


@pytest.mark.asyncio
async def test_send_message(gcp_queue, mock_pubsub_client):
    """Test sending a message to the queue."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Setup mock for publisher.publish
    future = MagicMock()
    future.result.return_value = "message-id-1234"
    mock_publisher.publish.return_value = future

    # Send message
    message_data = {"value": 42}
    await gcp_queue.send_message(message_data)

    # Verify publish was called
    mock_publisher.publish.assert_called_once()
    args, kwargs = mock_publisher.publish.call_args
    assert args[0] == gcp_queue._topic_path
    # Verify the message data was sent correctly
    assert json.loads(kwargs["data"].decode("utf-8")) == message_data


@pytest.mark.asyncio
async def test_receive_messages(gcp_queue, mock_pubsub_client):
    """Test receiving messages from the queue."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Create a mock message
    mock_message = MagicMock()
    mock_message.ack_id = "test-ack-id"
    mock_message.message = MagicMock()
    mock_message.message.data = b'{"key": "value"}'

    # Create a mock response with the message
    mock_response = MagicMock()
    mock_response.received_messages = [mock_message]
    mock_subscriber.pull.return_value = mock_response

    # Receive messages
    messages = await gcp_queue.receive_messages(max_count=2)

    # Verify pull was called
    mock_subscriber.pull.assert_called_with(
        request={
            "subscription": gcp_queue._subscription_path,
            "max_messages": 2,
        }
    )

    # Verify acknowledge was called immediately
    mock_subscriber.acknowledge.assert_called_with(
        request={
            "subscription": gcp_queue._subscription_path,
            "ack_ids": ["test-ack-id"],
        }
    )

    # Verify returned messages
    assert len(messages) == 1
    assert messages[0]["message_id"] == mock_message.message.message_id
    assert messages[0]["data"] == {"key": "value"}
    assert messages[0]["ack_id"] == "test-ack-id"


@pytest.mark.asyncio
async def test_send_message_error(gcp_queue, mock_pubsub_client):
    """Test error handling during message sending."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    future = MagicMock()
    future.result.side_effect = gcp_exceptions.DeadlineExceeded("Deadline exceeded")
    mock_publisher.publish.return_value = future

    with pytest.raises(gcp_exceptions.DeadlineExceeded) as exc_info:
        await gcp_queue.send_message({"data": "test"})
    assert "deadline" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_receive_messages_error(gcp_queue, mock_pubsub_client):
    """Test error handling during message receiving."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.pull.side_effect = gcp_exceptions.DeadlineExceeded("Deadline exceeded")

    with pytest.raises(gcp_exceptions.DeadlineExceeded) as exc_info:
        await gcp_queue.receive_messages()
    assert "deadline" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_receive_messages_acknowledge_error(gcp_queue, mock_pubsub_client):
    """Test error handling during message acknowledgment."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    # Create a mock message
    mock_message = MagicMock()
    mock_message.ack_id = "test-ack-id"
    mock_message.message = MagicMock()
    mock_message.message.data = b'{"key": "value"}'

    # Create a mock response with the message
    mock_response = MagicMock()
    mock_response.received_messages = [mock_message]
    mock_subscriber.pull.return_value = mock_response

    # Setup acknowledge to raise an error
    mock_subscriber.acknowledge.side_effect = gcp_exceptions.InvalidArgument("Invalid ack_id")

    with pytest.raises(gcp_exceptions.InvalidArgument) as exc_info:
        await gcp_queue.receive_messages()
    assert "invalid" in str(exc_info.value).lower() or "ack" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_ensure_queue_ready_retries_until_subscription_can_be_created(
    gcp_queue: GCPPubSubQueue,
    mock_pubsub_client: tuple[MagicMock, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AlreadyExists is not believed while the subscription cannot be read back.

    Pub/Sub can answer create_subscription with AlreadyExists from a replica that has not yet
    caught up with the deletion of the previous subscription of that name. Accepting that
    answer leaves the queue with no live subscription, so creation is attempted again.
    """
    mock_publisher, mock_subscriber = mock_pubsub_client
    monkeypatch.setattr(GCPPubSubQueue, "_PROPAGATION_POLL_INTERVAL", 0)

    real_create_subscription = mock_subscriber.create_subscription.side_effect
    attempts = []

    def create_subscription(request=None, **kwargs):
        attempts.append(request)
        if len(attempts) == 1:
            raise gcp_exceptions.AlreadyExists("Subscription already exists")
        return real_create_subscription(request=request, **kwargs)

    mock_subscriber.create_subscription.side_effect = create_subscription

    await gcp_queue.ensure_queue_ready()

    assert len(attempts) == 2
    assert gcp_queue._subscription_exists


@pytest.mark.asyncio
async def test_ensure_queue_ready_recreates_orphaned_subscription(
    gcp_queue: GCPPubSubQueue,
    mock_pubsub_client: tuple[MagicMock, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A subscription left attached to a deleted topic is deleted and created again."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    monkeypatch.setattr(GCPPubSubQueue, "_PROPAGATION_POLL_INTERVAL", 0)

    # The subscription that exists was orphaned when its topic was deleted
    state = {"subscription": make_subscription(topic=GCPPubSubQueue._DELETED_TOPIC)}

    def get_subscription(request=None, **kwargs):
        if state["subscription"] is None:
            raise gcp_exceptions.NotFound("Subscription not found")
        return state["subscription"]

    def create_subscription(request=None, **kwargs):
        if state["subscription"] is not None:
            raise gcp_exceptions.AlreadyExists("Subscription already exists")
        state["subscription"] = make_subscription(topic=request["topic"])
        return state["subscription"]

    def delete_subscription(request=None, **kwargs):
        state["subscription"] = None

    mock_subscriber.get_subscription.side_effect = get_subscription
    mock_subscriber.create_subscription.side_effect = create_subscription
    mock_subscriber.delete_subscription.side_effect = delete_subscription

    with caplog.at_level(logging.WARNING):
        await gcp_queue.ensure_queue_ready()

    assert mock_subscriber.delete_subscription.called
    assert gcp_queue._subscription_exists
    assert any("deleted topic" in record.message for record in caplog.records)


@pytest.mark.asyncio
async def test_receive_refuses_orphaned_subscription(
    gcp_queue: GCPPubSubQueue, mock_pubsub_client: tuple[MagicMock, MagicMock]
) -> None:
    """A consumer will not silently use a subscription whose topic has been deleted."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.create_subscription.side_effect = gcp_exceptions.AlreadyExists(
        "Subscription already exists"
    )
    mock_subscriber.get_subscription.side_effect = None
    mock_subscriber.get_subscription.return_value = make_subscription(
        topic=GCPPubSubQueue._DELETED_TOPIC
    )

    with pytest.raises(RuntimeError, match="orphaned"):
        await gcp_queue.receive_tasks()

    assert not mock_subscriber.delete_subscription.called


@pytest.mark.asyncio
async def test_subscription_attached_to_another_topic_is_refused(
    gcp_queue: GCPPubSubQueue, mock_pubsub_client: tuple[MagicMock, MagicMock]
) -> None:
    """A subscription of the right name on the wrong topic is an error, not a queue."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.create_subscription.side_effect = gcp_exceptions.AlreadyExists(
        "Subscription already exists"
    )
    mock_subscriber.get_subscription.side_effect = None
    mock_subscriber.get_subscription.return_value = make_subscription(
        topic="projects/test-project/topics/some-other-topic"
    )

    with pytest.raises(RuntimeError, match="some-other-topic"):
        await gcp_queue.ensure_queue_ready()


@pytest.mark.asyncio
async def test_ensure_queue_ready_fails_if_subscription_never_appears(
    gcp_queue: GCPPubSubQueue,
    mock_pubsub_client: tuple[MagicMock, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Enqueueing must not start when the subscription cannot be confirmed to be live."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    monkeypatch.setattr(GCPPubSubQueue, "_PROPAGATION_TIMEOUT", 0.01)
    monkeypatch.setattr(GCPPubSubQueue, "_PROPAGATION_POLL_INTERVAL", 0)

    # Creation reports success but the subscription is never readable afterwards
    mock_subscriber.create_subscription.side_effect = None
    mock_subscriber.get_subscription.side_effect = gcp_exceptions.NotFound("Subscription not found")

    with pytest.raises(RuntimeError, match="is live"):
        await gcp_queue.ensure_queue_ready()

    assert not gcp_queue._subscription_exists


@pytest.mark.asyncio
async def test_delete_subscription_waits_for_deletion_to_be_visible(
    gcp_queue: GCPPubSubQueue,
    mock_pubsub_client: tuple[MagicMock, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Deletion returns only once Pub/Sub stops reporting the subscription."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    monkeypatch.setattr(GCPPubSubQueue, "_PROPAGATION_POLL_INTERVAL", 0)

    # Pub/Sub keeps reporting the deleted subscription for two more reads
    remaining = [make_subscription(), make_subscription()]

    def get_subscription(request=None, **kwargs):
        if remaining:
            return remaining.pop()
        raise gcp_exceptions.NotFound("Subscription not found")

    mock_subscriber.get_subscription.side_effect = get_subscription
    mock_subscriber.delete_subscription.side_effect = None

    await gcp_queue.delete_queue()

    assert not remaining
    assert not gcp_queue._subscription_exists


@pytest.mark.asyncio
async def test_get_queue_depth_does_not_create_the_queue(
    gcp_queue: GCPPubSubQueue, mock_pubsub_client: tuple[MagicMock, MagicMock]
) -> None:
    """The depth of a queue that doesn't exist is unknown, and asking must not create it."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    assert await gcp_queue.get_queue_depth() is None

    assert not mock_publisher.create_topic.called
    assert not mock_subscriber.create_subscription.called


@pytest.mark.asyncio
async def test_existing_subscription_ack_deadline_is_updated(
    mock_pubsub_client: tuple[MagicMock, MagicMock], gcp_config: MagicMock
) -> None:
    """An existing subscription is brought to the requested visibility timeout."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.create_subscription.side_effect = gcp_exceptions.AlreadyExists(
        "Subscription already exists"
    )
    mock_subscriber.get_subscription.side_effect = None
    mock_subscriber.get_subscription.return_value = make_subscription(ack_deadline_seconds=60)

    queue = GCPPubSubQueue(gcp_config, visibility_timeout=300)
    await queue.ensure_queue_ready()

    mock_subscriber.update_subscription.assert_called_once_with(
        request={
            "subscription": {
                "name": "projects/test-project/subscriptions/test-queue-subscription",
                "ack_deadline_seconds": 300,
            },
            "update_mask": {"paths": ["ack_deadline_seconds"]},
        }
    )


@pytest.mark.asyncio
async def test_existing_subscription_ack_deadline_left_alone_when_unchanged(
    mock_pubsub_client: tuple[MagicMock, MagicMock], gcp_config: MagicMock
) -> None:
    """A subscription that already has the requested visibility timeout is not modified."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    mock_subscriber.create_subscription.side_effect = gcp_exceptions.AlreadyExists(
        "Subscription already exists"
    )
    mock_subscriber.get_subscription.side_effect = None
    mock_subscriber.get_subscription.return_value = make_subscription(ack_deadline_seconds=300)

    queue = GCPPubSubQueue(gcp_config, visibility_timeout=300)
    await queue.ensure_queue_ready()

    assert not mock_subscriber.update_subscription.called


@pytest.mark.asyncio
async def test_subscription_creation_recreates_a_topic_that_is_not_there(
    gcp_queue: GCPPubSubQueue,
    mock_pubsub_client: tuple[MagicMock, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A topic that turns out not to exist when the subscription is created is created again.

    create_topic can be answered with AlreadyExists by a topic of the same name whose deletion
    is still propagating, which leaves the subsequent create_subscription with no topic to
    attach to.
    """
    mock_publisher, mock_subscriber = mock_pubsub_client
    monkeypatch.setattr(GCPPubSubQueue, "_PROPAGATION_POLL_INTERVAL", 0)

    real_create_topic = mock_publisher.create_topic.side_effect
    real_create_subscription = mock_subscriber.create_subscription.side_effect
    create_topic_calls = []

    def create_topic(request=None, **kwargs):
        create_topic_calls.append(request)
        if len(create_topic_calls) == 1:
            # The topic being deleted answers for the one we are trying to create
            raise gcp_exceptions.AlreadyExists("Topic already exists")
        return real_create_topic(request=request, **kwargs)

    def create_subscription(request=None, **kwargs):
        # Pub/Sub will not attach a subscription to a topic that isn't there; get_topic raises
        # NotFound while the topic is missing
        mock_publisher.get_topic(request={"topic": request["topic"]})
        return real_create_subscription(request=request, **kwargs)

    mock_publisher.create_topic.side_effect = create_topic
    mock_subscriber.create_subscription.side_effect = create_subscription

    await gcp_queue.ensure_queue_ready()

    assert len(create_topic_calls) == 2
    assert gcp_queue._subscription_exists


@pytest.mark.asyncio
async def test_delete_queue_warns_when_deletion_is_never_visible(
    gcp_queue: GCPPubSubQueue,
    mock_pubsub_client: tuple[MagicMock, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A deletion Pub/Sub never confirms is reported instead of being waited on forever."""
    mock_publisher, mock_subscriber = mock_pubsub_client
    monkeypatch.setattr(GCPPubSubQueue, "_PROPAGATION_TIMEOUT", 0)
    monkeypatch.setattr(GCPPubSubQueue, "_PROPAGATION_POLL_INTERVAL", 0)

    # Pub/Sub goes on reporting both resources however long we wait
    mock_publisher.delete_topic.side_effect = None
    mock_subscriber.delete_subscription.side_effect = None
    mock_publisher.get_topic.side_effect = None
    mock_publisher.get_topic.return_value = MagicMock(name="test-topic")
    mock_subscriber.get_subscription.side_effect = None
    mock_subscriber.get_subscription.return_value = make_subscription()

    with caplog.at_level(logging.WARNING):
        await gcp_queue.delete_queue()

    warnings = [record for record in caplog.records if "after it was deleted" in record.message]
    assert len(warnings) == 2


@pytest.mark.asyncio
async def test_delete_queue_waits_for_a_creation_in_progress(
    gcp_queue: GCPPubSubQueue, mock_pubsub_client: tuple[MagicMock, MagicMock]
) -> None:
    """Deleting must not cut in on a creation sequence that has not finished.

    A publisher completes its readiness check under the admin lock and then publishes. A
    deletion that ran between those two steps would take away the subscription the message
    was about to be delivered to, and Pub/Sub drops such a message without an error.
    """
    mock_publisher, mock_subscriber = mock_pubsub_client

    async with gcp_queue._admin_lock:
        deletion = asyncio.create_task(gcp_queue.delete_queue())
        # Give the task every chance to get in; it must be waiting on the lock instead
        for _ in range(3):
            await asyncio.sleep(0)
        assert not deletion.done()
        assert not mock_subscriber.delete_subscription.called

    await asyncio.wait_for(deletion, timeout=5)
    assert mock_subscriber.delete_subscription.called
    assert mock_publisher.delete_topic.called


@pytest.mark.asyncio
async def test_purge_queue_holds_the_lock_across_delete_and_recreate(
    gcp_queue: GCPPubSubQueue, mock_pubsub_client: tuple[MagicMock, MagicMock]
) -> None:
    """Purging leaves no window in which the queue has no subscription to deliver to."""
    mock_publisher, mock_subscriber = mock_pubsub_client

    async with gcp_queue._admin_lock:
        purge = asyncio.create_task(gcp_queue.purge_queue())
        for _ in range(3):
            await asyncio.sleep(0)
        assert not purge.done()

    await asyncio.wait_for(purge, timeout=5)
    # The subscription is there again by the time purging returns
    assert mock_subscriber.delete_subscription.called
    assert mock_subscriber.create_subscription.called
    assert mock_subscriber.get_subscription(request={}) is not None
