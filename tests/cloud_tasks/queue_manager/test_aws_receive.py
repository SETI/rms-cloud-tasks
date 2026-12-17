"""Tests that tasks received from SQS can be acknowledged and retried by the worker."""

import json
import signal
import sys
from collections.abc import Generator
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from cloud_tasks.queue_manager.aws import AWSSQSQueue
from cloud_tasks.worker.worker import Worker

QUEUE_URL = "https://sqs.us-west-2.amazonaws.com/123456789012/test-queue"


@pytest.fixture
def sqs_client() -> Any:
    """An SQS client mock with one task waiting in the queue.

    Returns:
        MagicMock: The client that boto3.client returns.
    """
    client = MagicMock()
    client.get_queue_url.return_value = {"QueueUrl": QUEUE_URL}
    client.receive_message.return_value = {
        "Messages": [
            {
                "MessageId": "message-1",
                "ReceiptHandle": "receipt-1",
                "Body": json.dumps({"task_id": "t1", "data": {"x": 1}}),
            }
        ]
    }
    return client


@pytest.fixture
def worker() -> Generator[Worker, None, None]:
    """A worker for an AWS job, for its queue helpers.

    Constructing a worker installs its own SIGINT and SIGTERM handlers; the previous ones
    are put back afterwards, so that a later signal doesn't reach this test's worker.

    Yields:
        Worker: The worker.
    """
    old_handlers = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        with patch.object(sys, "argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
            yield Worker(lambda tid, data, w: (False, "done"))
    finally:
        for sig, handler in old_handlers.items():
            signal.signal(sig, handler)


@pytest.mark.asyncio
async def test_worker_retries_an_sqs_task_by_its_receipt_handle(
    sqs_client: Any, worker: Worker
) -> None:
    """A task given back by the worker is made visible again with its receipt handle.

    The worker reads every queue's handle as the task's ack_id.
    """
    with patch("cloud_tasks.queue_manager.aws.boto3.client", return_value=sqs_client):
        queue = AWSSQSQueue(queue_name="test-queue")
    tasks = await queue.receive_tasks(max_count=1)
    worker._task_queue = queue

    await worker._queue_retry_task_with_logging(tasks[0])

    sqs_client.change_message_visibility.assert_called_once_with(
        QueueUrl=QUEUE_URL, ReceiptHandle="receipt-1", VisibilityTimeout=0
    )


@pytest.mark.asyncio
async def test_worker_acknowledges_an_sqs_task_by_its_receipt_handle(
    sqs_client: Any, worker: Worker
) -> None:
    """A task the worker has finished is deleted from SQS with its receipt handle."""
    with patch("cloud_tasks.queue_manager.aws.boto3.client", return_value=sqs_client):
        queue = AWSSQSQueue(queue_name="test-queue")
    tasks = await queue.receive_tasks(max_count=1)
    worker._task_queue = queue

    await worker._queue_acknowledge_task_with_logging(tasks[0])

    sqs_client.delete_message.assert_called_once_with(QueueUrl=QUEUE_URL, ReceiptHandle="receipt-1")


def test_worker_fixture_puts_back_the_signal_handlers() -> None:
    """The worker fixture leaves the SIGINT and SIGTERM handlers as it found them."""
    before = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
    fixture = worker.__wrapped__()  # type: ignore[attr-defined]
    created = next(fixture)
    assert isinstance(created, Worker)
    with pytest.raises(StopIteration):
        next(fixture)
    after = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
    assert after == before
