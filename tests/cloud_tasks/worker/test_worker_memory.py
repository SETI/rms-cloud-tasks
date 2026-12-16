"""Tests for the per-task memory limit support."""

import asyncio
import logging
import os
import signal
import sys
import time
from collections.abc import Callable
from typing import Any
from unittest.mock import ANY, MagicMock, patch

import pytest

from cloud_tasks.worker import worker as worker_module
from cloud_tasks.worker.worker import Worker, WorkerData

#: Signature of the callable a Worker is constructed with, as built by the
#: mock_worker_function fixture: (task_id, task_data, worker_data) -> (retry, result).
WorkerFunction = Callable[[str, dict[str, Any], WorkerData], tuple[bool, str]]


def test_max_memory_default_no_limit(
    mock_worker_function: WorkerFunction, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The maximum memory per task defaults to None (no limit)."""
    monkeypatch.setenv("RMS_CLOUD_TASKS_PROVIDER", "GCP")
    monkeypatch.setenv("RMS_CLOUD_TASKS_JOB_ID", "test-job")
    monkeypatch.setattr(sys, "argv", ["worker.py"])
    worker = Worker(mock_worker_function)
    assert worker._data.max_memory_allowed_per_task is None


def test_max_memory_from_env(
    mock_worker_function: WorkerFunction, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The maximum memory per task can be set via the environment variable."""
    monkeypatch.setenv("RMS_CLOUD_TASKS_PROVIDER", "GCP")
    monkeypatch.setenv("RMS_CLOUD_TASKS_JOB_ID", "test-job")
    monkeypatch.setenv("RMS_CLOUD_TASKS_MAX_MEMORY_ALLOWED_PER_TASK", "2.5")
    monkeypatch.setattr(sys, "argv", ["worker.py"])
    worker = Worker(mock_worker_function)
    assert worker._data.max_memory_allowed_per_task == 2.5


def test_max_memory_from_args(
    mock_worker_function: WorkerFunction, monkeypatch: pytest.MonkeyPatch
) -> None:
    """--max-memory-allowed-per-task overrides the environment variable."""
    monkeypatch.setenv("RMS_CLOUD_TASKS_PROVIDER", "GCP")
    monkeypatch.setenv("RMS_CLOUD_TASKS_JOB_ID", "test-job")
    monkeypatch.setenv("RMS_CLOUD_TASKS_MAX_MEMORY_ALLOWED_PER_TASK", "2.5")
    monkeypatch.setattr(sys, "argv", ["worker.py", "--max-memory-allowed-per-task", "4"])
    worker = Worker(mock_worker_function)
    assert worker._data.max_memory_allowed_per_task == 4.0


def _worker_data_mock(max_memory_gb: float | None) -> MagicMock:
    """Build a mock WorkerData with the given memory limit."""
    worker_data = MagicMock()
    worker_data.max_memory_allowed_per_task = max_memory_gb
    worker_data.log_file = None
    worker_data.received_shutdown_request = False
    worker_data.received_termination_notice = False
    return worker_data


def test_worker_process_main_sets_memory_limit(mock_worker_function: WorkerFunction) -> None:
    """_worker_process_main applies the memory limit via resource.setrlimit."""
    result_queue = MagicMock()
    worker_data = _worker_data_mock(2.0)
    mock_resource = MagicMock()

    with (
        patch("cloud_tasks.worker.worker.resource", mock_resource),
        patch("sys.exit"),
    ):
        Worker._worker_process_main(
            1, mock_worker_function, worker_data, "test-task", {"key": "value"}, result_queue
        )

    expected_bytes = int(2.0 * 1024**3)
    mock_resource.setrlimit.assert_called_once_with(
        mock_resource.RLIMIT_AS, (expected_bytes, expected_bytes)
    )
    result_queue.put.assert_called_once_with((1, False, "success"))


def test_worker_process_main_no_memory_limit(mock_worker_function: WorkerFunction) -> None:
    """_worker_process_main does not touch rlimits when no limit is configured."""
    result_queue = MagicMock()
    worker_data = _worker_data_mock(None)
    mock_resource = MagicMock()

    with (
        patch("cloud_tasks.worker.worker.resource", mock_resource),
        patch("sys.exit"),
    ):
        Worker._worker_process_main(
            1, mock_worker_function, worker_data, "test-task", {"key": "value"}, result_queue
        )

    mock_resource.setrlimit.assert_not_called()
    result_queue.put.assert_called_once_with((1, False, "success"))


def test_worker_process_main_memory_limit_without_resource_module(
    mock_worker_function: WorkerFunction, caplog: pytest.LogCaptureFixture
) -> None:
    """A configured memory limit is skipped with a warning when resource is unavailable."""
    result_queue = MagicMock()
    worker_data = _worker_data_mock(2.0)

    with (
        patch("cloud_tasks.worker.worker.resource", None),
        patch("sys.exit"),
        caplog.at_level(logging.WARNING),
    ):
        Worker._worker_process_main(
            1, mock_worker_function, worker_data, "test-task", {"key": "value"}, result_queue
        )

    # The caller must be told the limit they asked for is not in effect
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any(
        "'resource' module is not available" in m and "no limit will be applied" in m
        for m in warnings
    ), warnings
    # The task still runs normally
    result_queue.put.assert_called_once_with((1, False, "success"))


def test_worker_process_main_setrlimit_failure(
    mock_worker_function: WorkerFunction, caplog: pytest.LogCaptureFixture
) -> None:
    """A setrlimit failure is logged as a warning and the task still runs."""
    result_queue = MagicMock()
    worker_data = _worker_data_mock(2.0)
    mock_resource = MagicMock()
    mock_resource.setrlimit.side_effect = ValueError("cannot raise hard limit")

    with (
        patch("cloud_tasks.worker.worker.resource", mock_resource),
        patch("sys.exit"),
        caplog.at_level(logging.WARNING),
    ):
        Worker._worker_process_main(
            1, mock_worker_function, worker_data, "test-task", {"key": "value"}, result_queue
        )

    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any(
        "Failed to set memory limit" in m and "cannot raise hard limit" in m for m in warnings
    ), warnings
    result_queue.put.assert_called_once_with((1, False, "success"))


def test_worker_process_main_memory_error(mock_worker_function: WorkerFunction) -> None:
    """A MemoryError from the task is reported as a memory_error result."""

    def oom_worker_function(
        task_id: str, task_data: dict[str, Any], worker_data: WorkerData
    ) -> tuple[bool, str]:
        """Worker function that exhausts the memory limit.

        Parameters:
            task_id: The ID of the task being run.
            task_data: The task's payload.
            worker_data: The worker's configuration.

        Raises:
            MemoryError: Always, standing in for an allocation past RLIMIT_AS.
        """
        raise MemoryError("out of memory")

    result_queue = MagicMock()
    worker_data = _worker_data_mock(2.0)
    mock_resource = MagicMock()

    with (
        patch("cloud_tasks.worker.worker.resource", mock_resource),
        patch("sys.exit"),
    ):
        Worker._worker_process_main(
            1, oom_worker_function, worker_data, "test-task", {"key": "value"}, result_queue
        )

    result_queue.put.assert_called_once_with((1, "memory_error", ANY))
    assert "MemoryError" in result_queue.put.call_args.args[0][2]


@pytest.mark.asyncio
@pytest.mark.parametrize("retry_on_exception", [True, False])
async def test_handle_results_memory_error_never_retried(
    worker: Any, mock_queue: Any, retry_on_exception: bool
) -> None:
    """A memory_error result is acknowledged and never retried, even with retry-on-exception."""
    mock_proc = MagicMock()
    mock_proc.is_alive.return_value = True
    mock_proc.pid = 1234

    worker._task_queue = mock_queue
    worker._running = True
    worker._data.retry_on_exception = retry_on_exception
    worker._data.max_memory_allowed_per_task = 2.0
    worker._event_logger_queue = None
    worker._event_logger_fp = None

    worker_id = 1
    task = {"task_id": "task1", "ack_id": "ack1"}
    worker._processes = {
        worker_id: {
            "process": mock_proc,
            "task": task,
            "start_time": time.time(),
        }
    }
    worker._result_queue.put((worker_id, "memory_error", "MemoryError traceback"))

    async def stop_when_done() -> None:
        """Wait for the task to be processed, then stop the worker."""
        start_time = time.time()
        while time.time() - start_time < 2.0:
            if worker._num_tasks_not_retried == 1 or worker._num_tasks_retried == 1:
                break
            await asyncio.sleep(0.01)
        worker._running = False

    handler_task = asyncio.create_task(worker._handle_results())
    stop_task = asyncio.create_task(stop_when_done())
    await asyncio.wait_for(asyncio.gather(handler_task, stop_task), timeout=3.0)

    assert worker._num_tasks_not_retried == 1
    assert worker._num_tasks_retried == 0
    assert worker._num_tasks_memory_exceeded == 1
    mock_queue.acknowledge_task.assert_called_once_with("ack1")
    mock_queue.retry_task.assert_not_called()


@pytest.mark.asyncio
async def test_handle_results_memory_error_logs_nonretriable_exception_event(
    worker: Any, mock_queue: Any
) -> None:
    """A memory_error result is logged as a task_exception event with retry False."""
    from unittest.mock import AsyncMock

    mock_proc = MagicMock()
    mock_proc.is_alive.return_value = True
    mock_proc.pid = 1234

    worker._task_queue = mock_queue
    worker._running = True
    worker._data.retry_on_exception = True
    worker._data.max_memory_allowed_per_task = 2.0

    worker_id = 1
    task = {"task_id": "task1", "ack_id": "ack1"}
    worker._processes = {
        worker_id: {
            "process": mock_proc,
            "task": task,
            "start_time": time.time(),
        }
    }
    worker._result_queue.put((worker_id, "memory_error", "MemoryError traceback"))

    with patch.object(worker, "_log_task_exception", new_callable=AsyncMock) as mock_log:

        async def stop_when_done() -> None:
            """Wait for the task to be processed, then stop the worker."""
            start_time = time.time()
            while time.time() - start_time < 2.0:
                if worker._num_tasks_not_retried == 1:
                    break
                await asyncio.sleep(0.01)
            worker._running = False

        handler_task = asyncio.create_task(worker._handle_results())
        stop_task = asyncio.create_task(stop_when_done())
        await asyncio.wait_for(asyncio.gather(handler_task, stop_task), timeout=3.0)

    mock_log.assert_awaited_once_with(
        "task1",
        retry=False,
        elapsed_time=ANY,
        exception="MemoryError traceback",
        peak_memory_gb=None,
    )


@pytest.mark.parametrize("bad_value", ["-1", "0", "nan", "inf"])
@pytest.mark.parametrize("source", ["args", "env"])
def test_max_memory_rejects_invalid_values(
    mock_worker_function: WorkerFunction,
    monkeypatch: pytest.MonkeyPatch,
    bad_value: str,
    source: str,
) -> None:
    """A non-positive or non-finite memory limit is rejected during worker startup.

    A worker configured from the command line or the environment doesn't go through the
    manager's RunConfig validation, so both sources are checked here. Left unchecked, a
    non-finite value raises while being converted to bytes in every task process, and a
    negative one is rejected by setrlimit and leaves the task running with no limit at
    all despite one having been requested.

    Parameters:
        mock_worker_function: Fixture; the callable the Worker is constructed with.
        monkeypatch: Pytest fixture used to set the environment and sys.argv.
        bad_value: The rejected value, as it would be typed or exported.
        source: Whether the value arrives as a command-line option or an env var.
    """
    monkeypatch.setenv("RMS_CLOUD_TASKS_PROVIDER", "GCP")
    monkeypatch.setenv("RMS_CLOUD_TASKS_JOB_ID", "test-job")
    if source == "args":
        monkeypatch.setattr(sys, "argv", ["worker.py", "--max-memory-allowed-per-task", bad_value])
    else:
        monkeypatch.setenv("RMS_CLOUD_TASKS_MAX_MEMORY_ALLOWED_PER_TASK", bad_value)
        monkeypatch.setattr(sys, "argv", ["worker.py"])

    with patch("cloud_tasks.worker.worker.sys.exit", side_effect=SystemExit(1)) as mock_exit:
        with pytest.raises(SystemExit):
            Worker(mock_worker_function)

    mock_exit.assert_called_once_with(1)


def test_max_memory_accepts_small_positive_value(
    mock_worker_function: WorkerFunction, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A small but positive memory limit is accepted."""
    monkeypatch.setenv("RMS_CLOUD_TASKS_PROVIDER", "GCP")
    monkeypatch.setenv("RMS_CLOUD_TASKS_JOB_ID", "test-job")
    monkeypatch.setattr(sys, "argv", ["worker.py", "--max-memory-allowed-per-task", "0.25"])
    worker = Worker(mock_worker_function)
    assert worker._data.max_memory_allowed_per_task == 0.25


_ALLOCATE_200_MB = "block = b'x' * (200 * 1024 * 1024)\n"


def _reap(process: Any) -> None:
    """Kill a test's child process if it is still running, reap it and close it.

    A child left running would otherwise hold up interpreter shutdown, since
    multiprocessing joins its non-daemon children at exit with no timeout.

    Parameters:
        process: The multiprocessing process to clean up.
    """
    if process.is_alive():
        process.kill()
    process.join(timeout=10)
    process.close()


@pytest.mark.skipif(not hasattr(os, "wait4"), reason="peak memory needs os.wait4")
def test_task_process_reports_its_own_peak_memory() -> None:
    """A task process that finishes reports the memory it used, not the worker's."""
    p = worker_module._TASK_PROCESS_CLASS(target=exec, args=(_ALLOCATE_200_MB,))
    p.start()
    try:
        p.join(timeout=60)

        assert p.exitcode == 0
        peak = worker_module._peak_memory_gb(p)
        assert peak is not None
        # 200 MB of data plus the interpreter, but not gigabytes
        assert 200 / 1024 <= peak < 1.0
    finally:
        _reap(p)


@pytest.mark.skipif(not hasattr(os, "wait4"), reason="peak memory needs os.wait4")
def test_task_process_killed_for_memory_still_reports_its_peak() -> None:
    """A task killed by SIGKILL, as the OOM killer does, still has a known peak.

    Such a task writes no output of its own, so the worker's measurement is the only
    record of how much memory it was using.
    """
    code = _ALLOCATE_200_MB + "import os, signal\nos.kill(os.getpid(), signal.SIGKILL)\n"
    p = worker_module._TASK_PROCESS_CLASS(target=exec, args=(code,))
    p.start()
    try:
        p.join(timeout=60)

        assert p.exitcode == -signal.SIGKILL
        peak = worker_module._peak_memory_gb(p)
        assert peak is not None
        assert peak >= 200 / 1024
    finally:
        _reap(p)


def test_peak_memory_is_unknown_before_the_process_is_reaped() -> None:
    """No figure is reported for a process that has not been reaped."""
    process = MagicMock()
    process._popen.rusage = None
    assert worker_module._peak_memory_gb(process) is None
    assert worker_module._peak_memory_gb(object()) is None


@pytest.mark.parametrize(
    ("platform", "max_rss", "expected"), [("linux", 1024**2, 1.0), ("darwin", 512 * 1024**2, 0.5)]
)
def test_peak_memory_units(
    monkeypatch: pytest.MonkeyPatch, platform: str, max_rss: int, expected: float
) -> None:
    """ru_maxrss is kilobytes on Linux and bytes on macOS; both are reported in GB."""
    monkeypatch.setattr(worker_module.sys, "platform", platform)
    process = MagicMock()
    process._popen.rusage.ru_maxrss = max_rss
    assert worker_module._peak_memory_gb(process) == expected


@pytest.mark.asyncio
async def test_handle_results_reports_peak_memory_of_a_task_that_died(
    worker: Any, mock_queue: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A task that exits without a result has its peak memory in the task_exited event."""
    from unittest.mock import AsyncMock

    monkeypatch.setattr(worker_module.sys, "platform", "linux")
    mock_proc = MagicMock()
    mock_proc.is_alive.return_value = False
    mock_proc.exitcode = -9
    mock_proc.pid = 1234
    mock_proc._popen.rusage.ru_maxrss = 3 * 1024**2  # kilobytes

    worker._task_queue = mock_queue
    worker._running = True
    worker._data.retry_on_exit = False
    worker._processes = {
        1: {
            "process": mock_proc,
            "task": {"task_id": "task1", "ack_id": "ack1"},
            "start_time": time.time(),
        }
    }

    with patch.object(worker, "_log_task_exited", new_callable=AsyncMock) as mock_log:

        async def stop_when_done() -> None:
            """Wait for the exit to be handled, then stop the worker."""
            start_time = time.time()
            while time.time() - start_time < 2.0 and worker._num_tasks_exited == 0:
                await asyncio.sleep(0.01)
            worker._running = False

        await asyncio.wait_for(
            asyncio.gather(
                asyncio.create_task(worker._handle_results()),
                asyncio.create_task(stop_when_done()),
            ),
            timeout=3.0,
        )

    mock_log.assert_awaited_once_with(
        "task1", retry=False, elapsed_time=ANY, exit_code=-9, peak_memory_gb=3.0
    )


# Forks a subprocess that sleeps for 30 seconds holding the task's copy of its sentinel
# pipe, writes that subprocess's PID to PIDFILE, and exits
_FORK_A_SLEEPER = (
    "import os, time\n"
    "pid = os.fork()\n"
    "if pid == 0:\n"
    "    time.sleep(30)\n"
    "    os._exit(0)\n"
    "with open(PIDFILE, 'w') as f:\n"
    "    f.write(str(pid))\n"
)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
@pytest.mark.skipif(not hasattr(os, "wait4"), reason="peak memory needs os.wait4")
@pytest.mark.asyncio
async def test_wait_for_exit_reaps_a_task_whose_subprocess_outlives_it(tmp_path: Any) -> None:
    """A task is reaped when it exits, even if a subprocess it started is still running.

    The subprocess holds the task's sentinel pipe open, which would keep Process.join from
    seeing the exit.
    """
    pidfile = tmp_path / "subprocess.pid"
    p = worker_module._TASK_PROCESS_CLASS(
        target=exec, args=(_FORK_A_SLEEPER, {"PIDFILE": str(pidfile)})
    )
    p.start()
    try:
        assert await worker_module._wait_for_exit(p, 20)
        assert p.exitcode == 0
        assert worker_module._peak_memory_gb(p) is not None
    finally:
        if pidfile.exists():
            os.kill(int(pidfile.read_text()), signal.SIGKILL)
        _reap(p)


@pytest.mark.asyncio
async def test_wait_for_exit_gives_up_on_a_running_process() -> None:
    """A process that is still running after the timeout is reported as not exited."""
    process = MagicMock()
    process.exitcode = None
    start = time.monotonic()
    assert not await worker_module._wait_for_exit(process, 0.2)
    assert time.monotonic() - start >= 0.2
