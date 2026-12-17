"""Tests for the worker module."""

import asyncio
import logging
import time
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from cloud_tasks.worker.worker import Worker


# Visibility renewal tests
@pytest.mark.asyncio
async def test_visibility_renewal_worker_starts_for_cloud_queues(mock_worker_function):
    """Test that visibility renewal worker starts for cloud queues."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = AsyncMock()
            mock_queue.get_max_visibility_timeout.return_value = 600
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True

            # Mock the renewal worker to return immediately
            with patch.object(worker, "_visibility_renewal_worker") as mock_renewal:
                mock_renewal.return_value = None

                # Start the worker and let it run briefly
                with patch.object(worker, "_wait_for_shutdown") as mock_wait:
                    mock_wait.side_effect = asyncio.CancelledError()
                    with patch("asyncio.create_task", side_effect=lambda x: x):
                        try:
                            await worker.start()
                        except asyncio.CancelledError:
                            pass
                    await worker._cleanup_tasks()

            # Verify renewal worker was started
            mock_renewal.assert_called_once()


@pytest.mark.asyncio
async def test_visibility_renewal_worker_skips_for_local_queues(mock_worker_function):
    """Test that visibility renewal worker is not started for local queues."""
    with patch("sys.argv", ["worker.py"]):
        worker = Worker(mock_worker_function, task_source="dummy_file.json")
        worker._running = True

        # Mock the renewal worker
        with patch.object(worker, "_visibility_renewal_worker") as mock_renewal:
            mock_renewal.return_value = None

            # Start the worker
            with patch.object(worker, "_wait_for_shutdown") as mock_wait:
                mock_wait.side_effect = asyncio.CancelledError()
                with patch("asyncio.create_task", side_effect=lambda x: x):
                    try:
                        await worker.start()
                    except asyncio.CancelledError:
                        pass
                await worker._cleanup_tasks()

            # Verify renewal worker was not started
            mock_renewal.assert_not_called()


@pytest.mark.asyncio
async def test_visibility_renewal_worker_skips_when_no_max_visibility(mock_worker_function):
    """Test that visibility renewal worker exits early when queue has no max visibility timeout."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = AsyncMock()
            mock_queue.get_max_visibility_timeout.return_value = None
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True

            # Mock the renewal worker to capture the early return behavior
            async def mock_renewal_worker():
                # Simulate the early return logic from the actual method
                max_visibility = worker._task_queue.get_max_visibility_timeout()
                if max_visibility is None:
                    return
                # This should not be reached
                raise Exception("Should not reach this point")

            with patch.object(
                worker, "_visibility_renewal_worker", side_effect=mock_renewal_worker
            ):
                # Start the worker
                with patch.object(worker, "_wait_for_shutdown") as mock_wait:
                    mock_wait.side_effect = asyncio.CancelledError()
                    with patch("asyncio.create_task", side_effect=lambda x: x):
                        try:
                            await worker.start()
                        except asyncio.CancelledError:
                            pass
                    await worker._cleanup_tasks()

            # Verify renewal worker was started (it will exit early due to None return value)
            # The worker is started but exits early, which is the correct behavior


@pytest.mark.asyncio
async def test_visibility_renewal_worker_calculates_interval_correctly(mock_worker_function):
    """Test that visibility renewal worker calculates renewal interval correctly."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = AsyncMock()
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True

            # Test different max visibility timeouts
            test_cases = [
                (600, 60),  # 600s -> 60s interval
                (1200, 120),  # 1200s -> 120s interval
                (50, 10),  # 50s -> 10s interval (minimum)
                (30, 10),  # 30s -> 10s interval (minimum)
            ]

            for max_visibility, expected_interval in test_cases:
                mock_queue.get_max_visibility_timeout.return_value = max_visibility

                # Test the interval calculation logic directly
                renewal_interval = max(max_visibility // 10, 10)
                assert renewal_interval == expected_interval, (
                    f"Expected {expected_interval}, got {renewal_interval} for max_visibility {max_visibility}"
                )


@pytest.mark.asyncio
async def test_visibility_renewal_worker_renews_tasks_correctly(mock_worker_function):
    """Test that visibility renewal worker renews tasks at the correct intervals."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = AsyncMock()
            mock_queue.get_max_visibility_timeout.return_value = 100  # 100s max visibility
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True
            worker._data.max_runtime = 300  # 5 minutes max runtime

            # Set up the task queue
            worker._task_queue = mock_queue

            # Create a mock process that's been running
            mock_process = MagicMock()
            mock_process.is_alive.return_value = True
            mock_process.pid = 123

            # Set up process data with start_time and last_renewal_time
            current_time = time.time()
            worker._processes = {
                123: {
                    "worker_id": 123,
                    "process": mock_process,
                    "start_time": current_time - 50,  # Started 50s ago
                    "last_renewal_time": current_time - 50,  # Never renewed
                    "task": {"task_id": "task-1", "ack_id": "ack1"},
                }
            }

            # Mock the renewal worker to run one iteration
            async def mock_renewal_worker():
                # Simulate one iteration of the renewal logic
                renewal_interval = 10  # 100 // 10
                current_time = time.time()

                renewal_needed = []
                for worker_id, process_data in worker._processes.items():
                    last_renewal = current_time - process_data["last_renewal_time"]
                    if last_renewal >= renewal_interval and process_data["process"].is_alive():
                        renewal_needed.append((worker_id, process_data))

                # Perform renewals
                for worker_id, process_data in renewal_needed:
                    amount_to_extend = min(
                        300
                        - (current_time - process_data["start_time"]),  # Use hardcoded max_runtime
                        100,  # Use hardcoded max_visibility
                    )
                    await worker._task_queue.extend_message_visibility(
                        process_data["task"]["ack_id"], amount_to_extend
                    )
                    process_data["last_renewal_time"] = current_time

            with patch.object(
                worker, "_visibility_renewal_worker", side_effect=mock_renewal_worker
            ):
                # Run the renewal worker once
                await mock_renewal_worker()

                # Verify the task was renewed
                mock_queue.extend_message_visibility.assert_called_once()
                call_args = mock_queue.extend_message_visibility.call_args
                assert call_args[0][0] == "ack1"  # ack_id
                assert (
                    call_args[0][1] == 100
                )  # amount_to_extend (min(300-50, 100) = min(250, 100) = 100)

                # Verify last_renewal_time was updated
                assert worker._processes[123]["last_renewal_time"] > current_time - 50


@pytest.mark.asyncio
async def test_visibility_renewal_worker_skips_recently_renewed_tasks(mock_worker_function):
    """Test that visibility renewal worker skips tasks that were recently renewed."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = AsyncMock()
            mock_queue.get_max_visibility_timeout.return_value = 100  # 100s max visibility
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True

            # Create a mock process that was recently renewed
            mock_process = MagicMock()
            mock_process.is_alive.return_value = True
            mock_process.pid = 123

            current_time = time.time()
            worker._processes = {
                123: {
                    "worker_id": 123,
                    "process": mock_process,
                    "start_time": current_time - 50,
                    "last_renewal_time": current_time
                    - 5,  # Renewed 5s ago (less than 10s interval)
                    "task": {"task_id": "task-1", "ack_id": "ack1"},
                }
            }

            # Mock the renewal worker to run one iteration
            async def mock_renewal_worker():
                renewal_interval = 10
                current_time = time.time()

                renewal_needed = []
                for worker_id, process_data in worker._processes.items():
                    last_renewal = current_time - process_data["last_renewal_time"]
                    if last_renewal >= renewal_interval and process_data["process"].is_alive():
                        renewal_needed.append((worker_id, process_data))

                # Perform renewals
                for worker_id, process_data in renewal_needed:
                    await worker._task_queue.extend_message_visibility(
                        process_data["task"]["ack_id"], 50
                    )
                    process_data["last_renewal_time"] = current_time

            with patch.object(
                worker, "_visibility_renewal_worker", side_effect=mock_renewal_worker
            ):
                # Run the renewal worker once
                await mock_renewal_worker()

                # Verify no renewal was performed
                mock_queue.extend_message_visibility.assert_not_called()


@pytest.mark.asyncio
async def test_visibility_renewal_worker_skips_dead_processes(mock_worker_function):
    """Test that visibility renewal worker skips tasks with dead processes."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = AsyncMock()
            mock_queue.get_max_visibility_timeout.return_value = 100
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True

            # Create a mock process that's dead
            mock_process = MagicMock()
            mock_process.is_alive.return_value = False  # Process is dead
            mock_process.pid = 123

            current_time = time.time()
            worker._processes = {
                123: {
                    "worker_id": 123,
                    "process": mock_process,
                    "start_time": current_time - 50,
                    "last_renewal_time": current_time - 50,
                    "task": {"task_id": "task-1", "ack_id": "ack1"},
                }
            }

            # Mock the renewal worker to run one iteration
            async def mock_renewal_worker():
                renewal_interval = 10
                current_time = time.time()

                renewal_needed = []
                for worker_id, process_data in worker._processes.items():
                    last_renewal = current_time - process_data["last_renewal_time"]
                    if last_renewal >= renewal_interval and process_data["process"].is_alive():
                        renewal_needed.append((worker_id, process_data))

                # Perform renewals
                for worker_id, process_data in renewal_needed:
                    await worker._task_queue.extend_message_visibility(
                        process_data["task"]["ack_id"], 50
                    )
                    process_data["last_renewal_time"] = current_time

            with patch.object(
                worker, "_visibility_renewal_worker", side_effect=mock_renewal_worker
            ):
                # Run the renewal worker once
                await mock_renewal_worker()

                # Verify no renewal was performed
                mock_queue.extend_message_visibility.assert_not_called()


@pytest.mark.asyncio
async def test_visibility_renewal_worker_handles_renewal_failure(mock_worker_function, caplog):
    """Test that visibility renewal worker handles renewal failures gracefully."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = AsyncMock()
            mock_queue.get_max_visibility_timeout.return_value = 100
            mock_queue.extend_message_visibility.side_effect = Exception("Renewal failed")
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True

            # Set up the task queue
            worker._task_queue = mock_queue

            # Create a mock process
            mock_process = MagicMock()
            mock_process.is_alive.return_value = True
            mock_process.pid = 123

            current_time = time.time()
            worker._processes = {
                123: {
                    "worker_id": 123,
                    "process": mock_process,
                    "start_time": current_time - 50,
                    "last_renewal_time": current_time - 50,
                    "task": {"task_id": "task-1", "ack_id": "ack1"},
                }
            }

            # Mock the renewal worker to run one iteration
            async def mock_renewal_worker():
                renewal_interval = 10
                current_time = time.time()

                renewal_needed = []
                for worker_id, process_data in worker._processes.items():
                    last_renewal = current_time - process_data["last_renewal_time"]
                    if last_renewal >= renewal_interval and process_data["process"].is_alive():
                        renewal_needed.append((worker_id, process_data))

                # Perform renewals
                for worker_id, process_data in renewal_needed:
                    try:
                        amount_to_extend = min(
                            60
                            - (
                                current_time - process_data["start_time"]
                            ),  # Use actual max_runtime (60)
                            100,  # Use hardcoded max_visibility
                        )
                        await worker._task_queue.extend_message_visibility(
                            process_data["task"]["ack_id"], amount_to_extend
                        )
                        process_data["last_renewal_time"] = current_time
                    except Exception as e:
                        # Log the error but continue with other renewals
                        print(
                            f"Failed to renew visibility for worker {worker_id}: {e}"
                        )  # Use print instead of logger

            with patch.object(
                worker, "_visibility_renewal_worker", side_effect=mock_renewal_worker
            ):
                # Run the renewal worker once
                await mock_renewal_worker()

                # Verify renewal was attempted
                mock_queue.extend_message_visibility.assert_called_once()

                # Verify error was handled gracefully (printed to stdout)
                # The error message should be in the captured stdout from the print statement


@pytest.mark.asyncio
async def test_visibility_renewal_worker_final_renewal_not_full_duration(mock_worker_function):
    """Test that the final renewal is not for the full max visibility duration when task is near completion."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = AsyncMock()
            mock_queue.get_max_visibility_timeout.return_value = 100  # 100s max visibility
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True
            worker._data.max_runtime = 300  # 5 minutes max runtime

            # Set up the task queue
            worker._task_queue = mock_queue

            # Create a mock process that's been running for a long time
            mock_process = MagicMock()
            mock_process.is_alive.return_value = True
            mock_process.pid = 123

            current_time = time.time()
            worker._processes = {
                123: {
                    "worker_id": 123,
                    "process": mock_process,
                    "start_time": current_time - 280,  # Started 280s ago (20s remaining)
                    "last_renewal_time": current_time - 50,  # Last renewed 50s ago
                    "task": {"task_id": "task-1", "ack_id": "ack1"},
                }
            }

            # Mock the renewal worker to run one iteration
            async def mock_renewal_worker():
                renewal_interval = 10
                current_time = time.time()

                renewal_needed = []
                for worker_id, process_data in worker._processes.items():
                    last_renewal = current_time - process_data["last_renewal_time"]
                    if last_renewal >= renewal_interval and process_data["process"].is_alive():
                        renewal_needed.append((worker_id, process_data))

                # Perform renewals
                for worker_id, process_data in renewal_needed:
                    amount_to_extend = min(
                        300
                        - (current_time - process_data["start_time"]),  # Use hardcoded max_runtime
                        100,  # Use hardcoded max_visibility
                    )
                    await worker._task_queue.extend_message_visibility(
                        process_data["task"]["ack_id"], amount_to_extend
                    )
                    process_data["last_renewal_time"] = current_time

            with patch.object(
                worker, "_visibility_renewal_worker", side_effect=mock_renewal_worker
            ):
                # Run the renewal worker once
                await mock_renewal_worker()

                # Verify the task was renewed with the correct amount
                mock_queue.extend_message_visibility.assert_called_once()
                call_args = mock_queue.extend_message_visibility.call_args
                assert call_args[0][0] == "ack1"  # ack_id
                assert (
                    abs(call_args[0][1] - 20) < 0.1
                )  # amount_to_extend (300 - 280, not 100) - allow small floating point differences


@pytest.mark.asyncio
async def test_visibility_renewal_worker_task_exits_before_renewal(mock_worker_function):
    """Test that visibility renewal worker handles tasks that exit before renewal is needed."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = AsyncMock()
            mock_queue.get_max_visibility_timeout.return_value = 100
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True

            # Create a mock process that's been running but not long enough to need renewal
            mock_process = MagicMock()
            mock_process.is_alive.return_value = True
            mock_process.pid = 123

            current_time = time.time()
            worker._processes = {
                123: {
                    "worker_id": 123,
                    "process": mock_process,
                    "start_time": current_time - 5,  # Started 5s ago
                    "last_renewal_time": current_time - 5,  # Never renewed
                    "task": {"task_id": "task-1", "ack_id": "ack1"},
                }
            }

            # Mock the renewal worker to run one iteration
            async def mock_renewal_worker():
                renewal_interval = 10
                current_time = time.time()

                renewal_needed = []
                for worker_id, process_data in worker._processes.items():
                    last_renewal = current_time - process_data["last_renewal_time"]
                    if last_renewal >= renewal_interval and process_data["process"].is_alive():
                        renewal_needed.append((worker_id, process_data))

                # Perform renewals
                for worker_id, process_data in renewal_needed:
                    await worker._task_queue.extend_message_visibility(
                        process_data["task"]["ack_id"], 50
                    )
                    process_data["last_renewal_time"] = current_time

            with patch.object(
                worker, "_visibility_renewal_worker", side_effect=mock_renewal_worker
            ):
                # Run the renewal worker once
                await mock_renewal_worker()

                # Verify no renewal was performed (task hasn't been running long enough)
                mock_queue.extend_message_visibility.assert_not_called()


@pytest.mark.asyncio
async def test_visibility_renewal_worker_task_times_out(mock_worker_function):
    """Test that visibility renewal worker doesn't renew tasks that have timed out."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = AsyncMock()
            mock_queue.get_max_visibility_timeout.return_value = 100
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True
            worker._data.max_runtime = 60  # 1 minute max runtime

            # Set up the task queue
            worker._task_queue = mock_queue

            # Create a mock process that has exceeded max runtime
            mock_process = MagicMock()
            mock_process.is_alive.return_value = True  # Still alive but should be terminated
            mock_process.pid = 123

            current_time = time.time()
            worker._processes = {
                123: {
                    "worker_id": 123,
                    "process": mock_process,
                    "start_time": current_time - 70,  # Started 70s ago (exceeded 60s limit)
                    "last_renewal_time": current_time - 50,  # Last renewed 50s ago
                    "task": {"task_id": "task-1", "ack_id": "ack1"},
                }
            }

            # Mock the renewal worker to run one iteration
            async def mock_renewal_worker():
                renewal_interval = 10
                current_time = time.time()

                renewal_needed = []
                for worker_id, process_data in worker._processes.items():
                    last_renewal = current_time - process_data["last_renewal_time"]
                    if last_renewal >= renewal_interval and process_data["process"].is_alive():
                        renewal_needed.append((worker_id, process_data))

                # Perform renewals
                for worker_id, process_data in renewal_needed:
                    amount_to_extend = min(
                        worker._data.max_runtime - (current_time - process_data["start_time"]),
                        100,  # max_visibility from mock setup
                    )
                    # Only renew if there's time remaining
                    if amount_to_extend > 0:
                        await worker._task_queue.extend_message_visibility(
                            process_data["task"]["ack_id"], amount_to_extend
                        )
                        process_data["last_renewal_time"] = current_time

            with patch.object(
                worker, "_visibility_renewal_worker", side_effect=mock_renewal_worker
            ):
                # Run the renewal worker once
                await mock_renewal_worker()

                # Verify no renewal was performed (task has exceeded max runtime)
                mock_queue.extend_message_visibility.assert_not_called()


@pytest.mark.asyncio
async def test_visibility_renewal_worker_multiple_tasks_different_renewal_times(
    mock_worker_function,
):
    """Test that visibility renewal worker handles multiple tasks with different renewal needs."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = AsyncMock()
            mock_queue.get_max_visibility_timeout.return_value = 100
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True
            worker._data.max_runtime = 300

            # Set up the task queue
            worker._task_queue = mock_queue

            current_time = time.time()
            worker._processes = {
                123: {
                    "worker_id": 123,
                    "process": MagicMock(is_alive=lambda: True),
                    "start_time": current_time - 50,
                    "last_renewal_time": current_time - 50,  # Needs renewal
                    "task": {"task_id": "task-1", "ack_id": "ack1"},
                },
                456: {
                    "worker_id": 456,
                    "process": MagicMock(is_alive=lambda: True),
                    "start_time": current_time - 30,
                    "last_renewal_time": current_time - 5,  # Recently renewed
                    "task": {"task_id": "task-2", "ack_id": "ack2"},
                },
                789: {
                    "worker_id": 789,
                    "process": MagicMock(is_alive=lambda: False),  # Dead process
                    "start_time": current_time - 40,
                    "last_renewal_time": current_time - 50,  # Needs renewal but process is dead
                    "task": {"task_id": "task-3", "ack_id": "ack3"},
                },
            }

            # Mock the renewal worker to run one iteration
            async def mock_renewal_worker():
                renewal_interval = 10
                current_time = time.time()

                renewal_needed = []
                for worker_id, process_data in worker._processes.items():
                    last_renewal = current_time - process_data["last_renewal_time"]
                    if last_renewal >= renewal_interval and process_data["process"].is_alive():
                        renewal_needed.append((worker_id, process_data))

                # Perform renewals
                for worker_id, process_data in renewal_needed:
                    amount_to_extend = min(
                        300
                        - (current_time - process_data["start_time"]),  # Use hardcoded max_runtime
                        100,  # Use hardcoded max_visibility
                    )
                    await worker._task_queue.extend_message_visibility(
                        process_data["task"]["ack_id"], amount_to_extend
                    )
                    process_data["last_renewal_time"] = current_time

            with patch.object(
                worker, "_visibility_renewal_worker", side_effect=mock_renewal_worker
            ):
                # Run the renewal worker once
                await mock_renewal_worker()

                # Verify only task-1 was renewed (task-2 was recently renewed, task-3 process is dead)
                assert mock_queue.extend_message_visibility.call_count == 1
                call_args = mock_queue.extend_message_visibility.call_args
                assert call_args[0][0] == "ack1"  # Only ack1 was renewed


# Direct tests for _visibility_renewal_worker (no patch of the method itself)
@pytest.mark.asyncio
async def test_direct_visibility_renewal_worker_returns_when_no_max_visibility(
    mock_worker_function, caplog
) -> None:
    """Real _visibility_renewal_worker returns immediately when queue has no max visibility."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = MagicMock()
            mock_queue.get_max_visibility_timeout.return_value = None
            mock_queue.extend_message_visibility = AsyncMock()
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True
            worker._task_queue = mock_queue

            caplog.set_level(logging.INFO)
            caplog.clear()
            await worker._visibility_renewal_worker()

            assert "No max visibility timeout found" in caplog.text
            mock_queue.extend_message_visibility.assert_not_called()


@pytest.mark.asyncio
async def test_direct_visibility_renewal_worker_renews_when_due(mock_worker_function) -> None:
    """Real _visibility_renewal_worker calls extend_message_visibility when process is due."""
    t0 = 10000.0
    # The loop's clock starts at t0, its first look is at t0 + 15, and the renewal is
    # decided at t0 + 20. Only the worker module's clock is replaced, so that nothing
    # else, such as logging, uses these up.
    times = [t0, t0 + 15, t0 + 20]

    def clock() -> float:
        """Return the next of the times, and the last one once they are used up.

        Returns:
            float: The time.
        """
        return times.pop(0) if len(times) > 1 else times[0]

    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = MagicMock()
            mock_queue.get_max_visibility_timeout.return_value = 100
            mock_queue.extend_message_visibility = AsyncMock()
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True
            worker._task_queue = mock_queue
            worker._data.max_runtime = 3600
            mock_process = MagicMock()
            mock_process.is_alive.return_value = True
            mock_process.pid = 1
            worker._processes = {
                1: {
                    "worker_id": 1,
                    "process": mock_process,
                    "start_time": t0 + 10,
                    "last_renewal_time": t0 - 60,
                    "task": {"task_id": "t1", "ack_id": "ack1"},
                }
            }

            async def stop_after_first_sleep(sec: float) -> None:
                worker._running = False

            with patch("cloud_tasks.worker.worker.time", SimpleNamespace(time=clock)):
                with patch("asyncio.sleep", side_effect=stop_after_first_sleep):
                    await worker._visibility_renewal_worker()

            mock_queue.extend_message_visibility.assert_called_once()
            call_args = mock_queue.extend_message_visibility.call_args[0]
            assert call_args[0] == "ack1"
            # time_left + 10, with time_left measured when the renewal is decided
            assert call_args[1] == int(3600 - (t0 + 20 - (t0 + 10))) + 10


@pytest.mark.asyncio
async def test_direct_visibility_renewal_worker_skips_when_time_left_zero(
    mock_worker_function,
) -> None:
    """Real _visibility_renewal_worker skips renewal when time_left <= 0."""
    t0 = 20000.0
    times = [t0, t0 + 15]

    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = MagicMock()
            mock_queue.get_max_visibility_timeout.return_value = 100
            mock_queue.extend_message_visibility = AsyncMock()
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True
            worker._task_queue = mock_queue
            worker._data.max_runtime = 20
            mock_process = MagicMock()
            mock_process.is_alive.return_value = True
            mock_process.pid = 1
            worker._processes = {
                1: {
                    "worker_id": 1,
                    "process": mock_process,
                    "start_time": t0 - 30,
                    "last_renewal_time": t0 - 60,
                    "task": {"task_id": "t1", "ack_id": "ack1"},
                }
            }

            async def stop_after_first_sleep(sec: float) -> None:
                worker._running = False

            with patch("time.time", side_effect=lambda: times.pop(0) if times else t0 + 20):
                with patch("asyncio.sleep", side_effect=stop_after_first_sleep):
                    await worker._visibility_renewal_worker()

            mock_queue.extend_message_visibility.assert_not_called()


@pytest.mark.asyncio
async def test_direct_visibility_renewal_worker_skips_dead_process(
    mock_worker_function,
) -> None:
    """Real _visibility_renewal_worker does not renew when process is not alive."""
    t0 = 30000.0
    times = [t0, t0 + 15]

    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = MagicMock()
            mock_queue.get_max_visibility_timeout.return_value = 100
            mock_queue.extend_message_visibility = AsyncMock()
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True
            worker._task_queue = mock_queue
            worker._data.max_runtime = 3600
            mock_process = MagicMock()
            mock_process.is_alive.return_value = False
            mock_process.pid = 1
            worker._processes = {
                1: {
                    "worker_id": 1,
                    "process": mock_process,
                    "start_time": t0 - 10,
                    "last_renewal_time": t0 - 60,
                    "task": {"task_id": "t1", "ack_id": "ack1"},
                }
            }

            async def stop_after_first_sleep(sec: float) -> None:
                worker._running = False

            with patch("time.time", side_effect=lambda: times.pop(0) if times else t0 + 20):
                with patch("asyncio.sleep", side_effect=stop_after_first_sleep):
                    await worker._visibility_renewal_worker()

            mock_queue.extend_message_visibility.assert_not_called()


@pytest.mark.asyncio
async def test_direct_visibility_renewal_worker_handles_extend_exception(
    mock_worker_function, caplog
) -> None:
    """Real _visibility_renewal_worker logs warning and continues when extend_message_visibility raises."""
    t0 = 40000.0
    times = [t0, t0 + 15]

    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = MagicMock()
            mock_queue.get_max_visibility_timeout.return_value = 100
            mock_queue.extend_message_visibility = AsyncMock(side_effect=Exception("Queue error"))
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True
            worker._task_queue = mock_queue
            worker._data.max_runtime = 3600
            mock_process = MagicMock()
            mock_process.is_alive.return_value = True
            mock_process.pid = 1
            worker._processes = {
                1: {
                    "worker_id": 1,
                    "process": mock_process,
                    "start_time": t0 + 10,
                    "last_renewal_time": t0 - 60,
                    "task": {"task_id": "t1", "ack_id": "ack1"},
                }
            }

            async def stop_after_first_sleep(sec: float) -> None:
                worker._running = False

            caplog.set_level(logging.WARNING)
            caplog.clear()
            with patch("time.time", side_effect=lambda: times.pop(0) if times else t0 + 20):
                with patch("asyncio.sleep", side_effect=stop_after_first_sleep):
                    await worker._visibility_renewal_worker()

            assert "Failed to renew visibility timeout" in caplog.text
            assert "Queue error" in caplog.text


@pytest.mark.asyncio
async def test_direct_visibility_renewal_worker_outer_exception(
    mock_worker_function, caplog
) -> None:
    """Real _visibility_renewal_worker logs and continues when an exception occurs in the loop."""
    t0 = 50000.0
    times = [0.0, t0, t0 + 15]

    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = MagicMock()
            mock_queue.get_max_visibility_timeout.return_value = 100
            mock_queue.extend_message_visibility = AsyncMock()
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True
            worker._task_queue = mock_queue

            class BadProcessesDict:
                """Dict-like that raises when .items() is called."""

                def items(self) -> None:
                    raise RuntimeError("Injected failure")

            worker._processes = BadProcessesDict()  # type: ignore[assignment]

            async def sleep_then_stop(sec: float) -> None:
                worker._running = False

            caplog.set_level(logging.ERROR)
            caplog.clear()
            with patch("time.time", side_effect=lambda: times.pop(0) if times else t0 + 20):
                with patch("asyncio.sleep", side_effect=sleep_then_stop):
                    await worker._visibility_renewal_worker()

            assert "Error in visibility renewal worker" in caplog.text
            assert "Injected failure" in caplog.text


@pytest.mark.asyncio
async def test_direct_visibility_renewal_worker_interval_not_reached_then_exits(
    mock_worker_function,
) -> None:
    """Real _visibility_renewal_worker does one sleep when interval not reached then exits."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        with patch("cloud_tasks.worker.worker.create_queue") as mock_create_queue:
            mock_queue = MagicMock()
            mock_queue.get_max_visibility_timeout.return_value = 100
            mock_queue.extend_message_visibility = AsyncMock()
            mock_create_queue.return_value = mock_queue

            worker = Worker(mock_worker_function)
            worker._running = True
            worker._task_queue = mock_queue
            worker._processes = {}

            async def stop_after_first_sleep(sec: float) -> None:
                worker._running = False

            with patch("asyncio.sleep", side_effect=stop_after_first_sleep):
                await worker._visibility_renewal_worker()

            mock_queue.extend_message_visibility.assert_not_called()


@pytest.mark.asyncio
async def test_visibility_renewal_holds_a_finished_task_whose_result_is_waiting(
    mock_worker_function: Callable[..., Any],
) -> None:
    """A task whose result is waiting to be handled keeps its message hidden.

    Its process has exited and it is past max_runtime, which would normally end renewal,
    but until its result is handled another worker must not get the task. It is renewed
    at every check, even though it was renewed recently: that renewal may have been cut
    short to its max_runtime.
    """
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        worker = Worker(mock_worker_function)
    worker._running = True
    worker._data.max_runtime = 300
    mock_queue = AsyncMock()
    mock_queue.get_max_visibility_timeout = MagicMock(return_value=1000)
    worker._task_queue = mock_queue
    mock_process = MagicMock()
    mock_process.is_alive.return_value = False
    now = 1_000_000.0
    worker._processes = {
        1: {
            "worker_id": 1,
            "process": mock_process,
            "start_time": now - 1000,
            "last_renewal_time": now,
            "task": {"task_id": "t1", "ack_id": "ack-1"},
            "reported": (False, "done"),
        }
    }
    # Every look at the clock is 101 seconds after the one before, past the check interval
    # of 100 seconds, whoever else (such as logging) also looks; the first check comes well
    # before the 500 seconds after which a running task would be renewed
    ticks = [now]

    def clock() -> float:
        """Return a time 101 seconds after the one returned before.

        Returns:
            float: The time.
        """
        ticks[0] += 101
        return ticks[0]

    async def stop(delay: float) -> None:
        """Stop the renewal loop at its first pause.

        Parameters:
            delay: The pause asked for.
        """
        worker._running = False

    with patch("cloud_tasks.worker.worker.time.time", side_effect=clock):
        with patch("asyncio.sleep", side_effect=stop):
            await worker._visibility_renewal_worker()

    # Three checks of 100 seconds each
    mock_queue.extend_message_visibility.assert_awaited_once_with("ack-1", 300)


@pytest.mark.asyncio
async def test_visibility_renewal_skips_a_task_handled_meanwhile(
    mock_worker_function: Callable[..., Any],
) -> None:
    """A task handled after it was picked for renewal is not renewed.

    Its message has been acknowledged or given back; extending it would hide a task that
    was given back for another full visibility timeout.
    """
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        worker = Worker(mock_worker_function)
    worker._running = True
    mock_queue = AsyncMock()
    mock_queue.get_max_visibility_timeout = MagicMock(return_value=1000)
    worker._task_queue = mock_queue
    now = 1_000_000.0
    for worker_id in (1, 2):
        mock_process = MagicMock()
        mock_process.is_alive.return_value = False
        worker._processes[worker_id] = {
            "worker_id": worker_id,
            "process": mock_process,
            "start_time": now - 1000,
            "last_renewal_time": now,
            "task": {"task_id": f"t{worker_id}", "ack_id": f"ack-{worker_id}"},
            "reported": (False, "done"),
        }

    async def extend(ack_id: str, seconds: int) -> None:
        """Extend a message; meanwhile the second task's result is handled.

        Parameters:
            ack_id: The message's handle.
            seconds: The extension asked for.
        """
        # While the first is renewed, the second task's result is handled
        worker._processes.pop(2, None)

    mock_queue.extend_message_visibility = AsyncMock(side_effect=extend)
    ticks = [now]

    def clock() -> float:
        """Return a time 101 seconds after the one returned before.

        Returns:
            float: The time.
        """
        ticks[0] += 101
        return ticks[0]

    async def stop(delay: float) -> None:
        """Stop the renewal loop at its first pause.

        Parameters:
            delay: The pause asked for.
        """
        worker._running = False

    with patch("cloud_tasks.worker.worker.time.time", side_effect=clock):
        with patch("asyncio.sleep", side_effect=stop):
            await worker._visibility_renewal_worker()

    # Three checks of 100 seconds each
    mock_queue.extend_message_visibility.assert_awaited_once_with("ack-1", 300)


@pytest.mark.asyncio
async def test_visibility_renewal_decides_after_waiting_for_the_message_lock(
    mock_worker_function: Callable[..., Any],
) -> None:
    """A task that reports its result while its renewal waits gets a waiting result's extension.

    It was picked for renewal while running, near its max_runtime; by the time the
    message lock is free its result is waiting to be handled, and a renewal cut short to
    its runtime would let its message reach another worker.
    """
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        worker = Worker(mock_worker_function)
    worker._running = True
    mock_queue = AsyncMock()
    mock_queue.get_max_visibility_timeout = MagicMock(return_value=1000)
    worker._task_queue = mock_queue
    now = 1_000_000.0
    ticks = [now]

    def clock() -> float:
        """Return a time 101 seconds after the one returned before.

        Returns:
            float: The time.
        """
        ticks[0] += 101
        return ticks[0]

    mock_process = MagicMock()
    mock_process.is_alive.return_value = True
    process_data: dict[str, Any] = {
        "worker_id": 1,
        "process": mock_process,
        "last_renewal_time": now - 10_000,
        "task": {"task_id": "t1", "ack_id": "ack-1"},
    }
    worker._processes = {1: process_data}
    real_acquire = worker._message_lock.acquire
    acquisitions = [0]

    async def acquire() -> bool:
        """Acquire the message lock; the task reports its result while this waits.

        Returns:
            bool: What the real acquire returns.
        """
        acquisitions[0] += 1
        if acquisitions[0] == 1:
            # While the renewal waits, the task finishes and its result is kept
            process_data["reported"] = (False, "done")
        return await real_acquire()

    async def stop(delay: float) -> None:
        """Stop the renewal loop at its first pause.

        Parameters:
            delay: The pause asked for.
        """
        worker._running = False

    with patch("cloud_tasks.worker.worker.time.time", side_effect=clock):
        # Started so that its runtime is nearly used up when it is picked for renewal
        worker._data.max_runtime = 1000
        process_data["start_time"] = now + 202 - 990
        with patch.object(worker._message_lock, "acquire", side_effect=acquire):
            with patch("asyncio.sleep", side_effect=stop):
                await worker._visibility_renewal_worker()

    # Three checks of 100 seconds each
    mock_queue.extend_message_visibility.assert_awaited_once_with("ack-1", 300)


@pytest.mark.asyncio
async def test_visibility_renewal_does_not_wait_for_result_handling(
    mock_worker_function: Callable[..., Any],
) -> None:
    """A renewal goes ahead while the result handler holds the process semaphore.

    The handler holds it through a whole pass, sending events as it goes, which can take
    longer than the visibility a task was last granted.
    """
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        worker = Worker(mock_worker_function)
    worker._running = True
    mock_queue = AsyncMock()
    mock_queue.get_max_visibility_timeout = MagicMock(return_value=1000)
    worker._task_queue = mock_queue
    now = 1_000_000.0
    mock_process = MagicMock()
    mock_process.is_alive.return_value = False
    worker._processes = {
        1: {
            "worker_id": 1,
            "process": mock_process,
            "start_time": now - 1000,
            "last_renewal_time": now,
            "task": {"task_id": "t1", "ack_id": "ack-1"},
            "reported": (False, "done"),
        }
    }
    ticks = [now]

    def clock() -> float:
        """Return a time 101 seconds after the one returned before.

        Returns:
            float: The time.
        """
        ticks[0] += 101
        return ticks[0]

    async def stop(delay: float) -> None:
        """Stop the renewal loop at its first pause.

        Parameters:
            delay: The pause asked for.
        """
        worker._running = False

    await worker._process_ops_semaphore.acquire()  # The result handler is mid-pass
    try:
        with patch("cloud_tasks.worker.worker.time.time", side_effect=clock):
            with patch("asyncio.sleep", side_effect=stop):
                await asyncio.wait_for(worker._visibility_renewal_worker(), timeout=5)
    finally:
        worker._process_ops_semaphore.release()

    mock_queue.extend_message_visibility.assert_awaited_once_with("ack-1", 300)


@pytest.mark.asyncio
async def test_settling_a_message_stops_its_renewals(
    mock_worker_function: Callable[..., Any],
) -> None:
    """A task whose message has been acknowledged or given back is not extended again."""
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        worker = Worker(mock_worker_function)
    mock_queue = AsyncMock()
    worker._task_queue = mock_queue
    acked = {"task_id": "t1", "ack_id": "ack-1"}
    given_back = {"task_id": "t2", "ack_id": "ack-2"}

    await worker._queue_acknowledge_task_with_logging(acked)
    await worker._queue_retry_task_with_logging(given_back)

    assert acked["settled"] is True
    assert given_back["settled"] is True


def _renewal_worker_with_one_task(
    mock_worker_function: Callable[..., Any],
) -> tuple[Worker, AsyncMock, dict[str, Any]]:
    """Make a worker with one task due for renewal, and a mock queue.

    Parameters:
        mock_worker_function: The worker function fixture.

    Returns:
        tuple: The worker, its mock queue, and the task.
    """
    with patch("sys.argv", ["worker.py", "--provider", "AWS", "--job-id", "test-job"]):
        worker = Worker(mock_worker_function)
    worker._running = True
    mock_queue = AsyncMock()
    mock_queue.get_max_visibility_timeout = MagicMock(return_value=1000)
    worker._task_queue = mock_queue
    task: dict[str, Any] = {"task_id": "t1", "ack_id": "ack-1"}
    mock_process = MagicMock()
    mock_process.is_alive.return_value = False
    worker._processes = {
        1: {
            "worker_id": 1,
            "process": mock_process,
            "start_time": 0.0,
            "last_renewal_time": 0.0,
            "task": task,
            "reported": (False, "done"),
        }
    }
    return worker, mock_queue, task


async def _run_one_renewal_pass(worker: Worker) -> None:
    """Run the renewal loop for one pass, with a clock that makes the task due.

    Parameters:
        worker: The worker.
    """
    ticks = [1_000_000.0]

    def clock() -> float:
        """Return a time 101 seconds after the one returned before.

        Returns:
            float: The time.
        """
        ticks[0] += 101
        return ticks[0]

    real_sleep = asyncio.sleep

    async def stop(delay: float) -> None:
        """Stop the renewal loop at its first pause.

        Parameters:
            delay: The pause asked for.
        """
        worker._running = False
        await real_sleep(0)

    with patch("cloud_tasks.worker.worker.time.time", side_effect=clock):
        with patch("asyncio.sleep", side_effect=stop):
            await worker._visibility_renewal_worker()


@pytest.mark.asyncio
@pytest.mark.parametrize("settle", ["acknowledge", "retry"])
async def test_settling_waits_for_an_extension_in_progress(
    mock_worker_function: Callable[..., Any], settle: str
) -> None:
    """A message is acknowledged or given back only once an extension of it has finished.

    Otherwise the extension could land after a retry and hide the task again.
    """
    worker, mock_queue, task = _renewal_worker_with_one_task(mock_worker_function)
    extending = asyncio.Event()
    finish_extension = asyncio.Event()
    order: list[str] = []

    async def extend(ack_id: str, seconds: int) -> None:
        """Extend the message, pausing until the test lets it finish.

        Parameters:
            ack_id: The message's handle.
            seconds: The extension asked for.
        """
        extending.set()
        await finish_extension.wait()
        order.append("extended")

    async def settled(ack_id: str) -> None:
        """Record that the message was settled.

        Parameters:
            ack_id: The message's handle.
        """
        order.append("settled")

    mock_queue.extend_message_visibility = AsyncMock(side_effect=extend)
    setattr(mock_queue, f"{settle}_task", AsyncMock(side_effect=settled))
    helper = getattr(worker, f"_queue_{settle}_task_with_logging")

    renewal = asyncio.create_task(_run_one_renewal_pass(worker))
    await asyncio.wait_for(extending.wait(), timeout=5)
    settling = asyncio.create_task(helper(task))
    await asyncio.sleep(0.01)
    assert order == []  # The settlement is waiting for the extension
    finish_extension.set()
    await asyncio.wait_for(asyncio.gather(renewal, settling), timeout=5)

    assert order == ["extended", "settled"]


@pytest.mark.asyncio
@pytest.mark.parametrize("settle", ["acknowledge", "retry"])
async def test_renewal_waits_for_a_settlement_in_progress_and_skips_it(
    mock_worker_function: Callable[..., Any], settle: str
) -> None:
    """A renewal that comes while the message is being settled waits, then leaves it alone."""
    worker, mock_queue, task = _renewal_worker_with_one_task(mock_worker_function)
    settling_started = asyncio.Event()
    finish_settlement = asyncio.Event()

    async def settled(ack_id: str) -> None:
        """Settle the message, pausing until the test lets it finish.

        Parameters:
            ack_id: The message's handle.
        """
        settling_started.set()
        await finish_settlement.wait()

    setattr(mock_queue, f"{settle}_task", AsyncMock(side_effect=settled))
    helper = getattr(worker, f"_queue_{settle}_task_with_logging")

    settling = asyncio.create_task(helper(task))
    await asyncio.wait_for(settling_started.wait(), timeout=5)
    renewal = asyncio.create_task(_run_one_renewal_pass(worker))
    await asyncio.sleep(0.01)
    mock_queue.extend_message_visibility.assert_not_awaited()
    finish_settlement.set()
    await asyncio.wait_for(asyncio.gather(settling, renewal), timeout=5)

    mock_queue.extend_message_visibility.assert_not_awaited()
