"""
Worker module for processing tasks from queues.

This module runs on worker instances and processes tasks from the queue.
It uses multiprocessing to achieve true parallelism across multiple CPU cores.
"""

import argparse
import asyncio
import json
import logging
import math
import multiprocessing
import os
import signal
import socket
import sys
import time
import traceback
import uuid
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path
from typing import IO, Any, cast

import json_stream
import requests
import yaml
from filecache import FCPath

try:
    import resource
except ImportError:  # pragma: no cover - the resource module is unavailable on Windows
    resource = None  # type: ignore[assignment]

from ..common.logging_config import (
    LOG_LEVEL_NAMES,
    add_log_file,
    configure_logging,
    remove_log_file,
    set_console_log_level,
)
from ..common.time_utils import utc_now_iso
from ..queue_manager import QueueManager, create_queue

MP_CTX = multiprocessing.get_context("spawn")

#: The event log file used when --event-log-file and its environment variable are not set
_DEFAULT_EVENT_LOG_FILE = "events.log"


def _same_file(path1: str, path2: str) -> bool:
    """Whether two paths name the same file, through symbolic or hard links too.

    Parameters:
        path1: A file path, which need not exist.
        path2: Another file path, which need not exist.

    Returns:
        True if both resolve to the same path, or both exist and are the same file.
    """
    if os.path.realpath(path1) == os.path.realpath(path2):
        return True
    try:
        return os.path.samefile(path1, path2)
    except OSError:
        # At least one doesn't exist yet, and they resolve to different paths
        return False


def _event_log_file_name(parsed_args: argparse.Namespace) -> str:
    """Return the event log file named by --event-log-file, the environment, or default.

    Parameters:
        parsed_args: The parsed command line arguments.

    Returns:
        The event log file's name, as given.
    """
    return (
        parsed_args.event_log_file
        or os.getenv("RMS_CLOUD_TASKS_EVENT_LOG_FILE")
        or _DEFAULT_EVENT_LOG_FILE
    )


if hasattr(os, "wait4"):
    from multiprocessing import popen_spawn_posix
    from multiprocessing.context import SpawnProcess

    class _RusagePopen(popen_spawn_posix.Popen):
        """Spawn a task process and reap it with wait4, keeping its resource usage.

        This is multiprocessing's own Popen.poll with os.waitpid replaced by os.wait4,
        which also returns the child's resource usage. The kernel keeps the child's peak
        resident set size whatever ends it, so this measures a task killed for using too
        much memory in the same way as one that finished.
        """

        rusage: Any = None

        def poll(self, flag: int = os.WNOHANG) -> int | None:
            if self.returncode is None:
                try:
                    pid, sts, rusage = os.wait4(self.pid, flag)
                except OSError:
                    # Child process not yet created
                    return None
                if pid == self.pid:
                    self.rusage = rusage
                    self.returncode = os.waitstatus_to_exitcode(sts)
            return self.returncode

    class _TaskProcess(SpawnProcess):
        """A spawned process whose resource usage is recorded when it is reaped."""

        @staticmethod
        def _Popen(process_obj: Any) -> Any:  # noqa: N802
            return _RusagePopen(process_obj)

    _TASK_PROCESS_CLASS: Any = _TaskProcess
else:  # pragma: no cover
    # Windows has no wait4, so peak memory is not measured there
    _TASK_PROCESS_CLASS = MP_CTX.Process


def _peak_memory_gb(process: Any) -> float | None:
    """Return the peak memory of a reaped task process, in GB.

    This is the largest resident set size of the task process, or of any of its own
    child processes that it waited for. It is an upper bound on the task's own use: on
    Linux the kernel also counts what the worker process was using when it started the
    task process, before that process began running Python.

    Parameters:
        process: The task's multiprocessing process.

    Returns:
        The peak resident set size in GB (1024**3 bytes), rounded to the nearest MB, or
        None if the process has not been reaped yet or the platform does not report it.
    """
    rusage = getattr(getattr(process, "_popen", None), "rusage", None)
    max_rss = getattr(rusage, "ru_maxrss", None)
    if not isinstance(max_rss, int):
        return None
    # ru_maxrss is in kilobytes on Linux and in bytes on macOS
    peak_bytes = max_rss if sys.platform == "darwin" else max_rss * 1024
    return round(peak_bytes / 1024**3, 3)


#: How often, in seconds, a task process is checked while waiting for it to exit
_EXIT_POLL_INTERVAL = 0.05


async def _wait_for_exit(process: Any, timeout: float) -> bool:
    """Wait for a task process to exit and reap it, without blocking the event loop.

    The process's exit status is checked every _EXIT_POLL_INTERVAL seconds, which reaps
    the process, recording its peak memory, as soon as it has exited. Process.join
    instead blocks the event loop, and it waits for the process's sentinel pipe to
    close; a subprocess the task started can hold that pipe open after the task has
    exited, and join then returns without reaping it.

    Parameters:
        process: The task's multiprocessing process.
        timeout: The longest to wait, in seconds.

    Returns:
        True if the process has exited, False if it is still running after `timeout`.
    """
    deadline = time.monotonic() + timeout
    while process.exitcode is None:
        if time.monotonic() >= deadline:
            return False
        await asyncio.sleep(_EXIT_POLL_INTERVAL)
    return True


# Type aliases for multiprocessing objects
# We use Any because MyPy doesn't handle multiprocessing types well
MP_Queue = Any  # multiprocessing.Queue
MP_Event = Any  # multiprocessing.Event
MP_Value = Any  # multiprocessing.Value

configure_logging(level=logging.INFO)

logger = logging.getLogger(__name__)


def _parse_args(
    parser: argparse.ArgumentParser | None,
    args: Sequence[str] | None,
) -> argparse.Namespace:
    """Parse command line arguments."""

    if parser is None:
        parser = argparse.ArgumentParser(description="Worker for processing tasks from a queue")

    parser.add_argument(
        "--provider",
        help="Cloud provider (AWS or GCP); used to test for instance "
        "termination notices and to know which cloud-based queueing service to use "
        "[overrides $RMS_CLOUD_TASKS_PROVIDER]",
    )
    parser.add_argument(
        "--project-id",
        help="Project ID (required for GCP) [overrides $RMS_CLOUD_TASKS_PROJECT_ID]",
    )
    parser.add_argument(
        "--task-file",
        help="The name of a local JSON or YAML file containing tasks to process; if not "
        "specified, the worker will pull tasks from the cloud provider queue. "
        "The filename can also be a cloud storage path like ``gs://bucket/file``, "
        "``s3://bucket/file``, or ``https://path/to/file``. If not specified, the worker "
        "will pull tasks from the cloud provider queue.",
    )
    parser.add_argument(
        "--job-id",
        help="Job ID; used to identify the cloud-based task queue name "
        "[overrides $RMS_CLOUD_TASKS_JOB_ID]",
    )
    parser.add_argument(
        "--queue-name",
        help="Cloud-based task queue name; if not specified will be derived from the job ID "
        "[overrides $RMS_CLOUD_TASKS_QUEUE_NAME]",
    )
    parser.add_argument(
        "--exactly-once-queue",
        action="store_true",
        default=None,
        help="If specified, task and event queue messages are guaranteed to be delivered exactly "
        "once to any recipient [overrides $RMS_CLOUD_TASKS_EXACTLY_ONCE_QUEUE]",
    )
    parser.add_argument(
        "--no-exactly-once-queue",
        action="store_false",
        dest="exactly_once_queue",
        help="If specified, task and event queue messages are delivered at least once, but could "
        "be delivered multiple times [overrides $RMS_CLOUD_TASKS_EXACTLY_ONCE_QUEUE]",
    )
    parser.add_argument(
        "--event-log-file",
        help='File to write events to if --event-log-to-file is specified (defaults to "events.log") '
        "[overrides $RMS_CLOUD_TASKS_EVENT_LOG_FILE]",
    )
    parser.add_argument(
        "--event-log-to-file",
        action="store_true",
        default=None,
        help="If specified, events will be written to the file specified by --event-log-file "
        "or $RMS_CLOUD_TASKS_EVENT_LOG_FILE (default if --task-file is specified) "
        "[overrides $RMS_CLOUD_TASKS_EVENT_LOG_TO_FILE]",
    )
    parser.add_argument(
        "--no-event-log-to-file",
        action="store_false",
        dest="event_log_to_file",
        help="If specified, events will not be written to a file "
        "[overrides $RMS_CLOUD_TASKS_EVENT_LOG_TO_FILE]",
    )
    parser.add_argument(
        "--event-log-to-queue",
        action="store_true",
        default=None,
        help="If specified, events will be written to a cloud-based queue (default if "
        "--task-file is not specified) [overrides $RMS_CLOUD_TASKS_EVENT_LOG_TO_QUEUE]",
    )
    parser.add_argument(
        "--no-event-log-to-queue",
        action="store_false",
        dest="event_log_to_queue",
        help="If specified, events will not be written to a cloud-based queue "
        "[overrides $RMS_CLOUD_TASKS_EVENT_LOG_TO_QUEUE]",
    )
    parser.add_argument(
        "--keepalive-interval",
        type=float,
        help="Interval in seconds between keep-alive events sent to the cloud-based event "
        "queue so the task manager knows this instance is still alive; 0 disables "
        "keep-alive events [overrides $RMS_CLOUD_TASKS_KEEPALIVE_INTERVAL] "
        "(default 60 seconds)",
    )
    parser.add_argument(
        "--instance-type",
        help="Instance type; optional information for the worker processes "
        "[overrides $RMS_CLOUD_TASKS_INSTANCE_TYPE]",
    )
    parser.add_argument(
        "--num-cpus",
        type=int,
        help="Number of vCPUs on this computer; optional information for the worker processes "
        "[overrides $RMS_CLOUD_TASKS_INSTANCE_NUM_VCPUS]",
    )
    parser.add_argument(
        "--memory",
        type=float,
        help="Memory in GB on this computer; optional information for the worker processes "
        "[overrides $RMS_CLOUD_TASKS_INSTANCE_MEM_GB]",
    )
    parser.add_argument(
        "--local-ssd",
        type=float,
        help="Local SSD in GB on this computer; optional information for the worker processes "
        "[overrides $RMS_CLOUD_TASKS_INSTANCE_SSD_GB]",
    )
    parser.add_argument(
        "--boot-disk",
        type=float,
        help="Boot disk size in GB on this computer; optional information for the worker processes "
        "[overrides $RMS_CLOUD_TASKS_INSTANCE_BOOT_DISK_GB]",
    )
    parser.add_argument(
        "--is-spot",
        action="store_true",
        default=None,
        help="If supported by the provider, specify that this is a spot instance and subject "
        "to unexpected termination [overrides $RMS_CLOUD_TASKS_INSTANCE_IS_SPOT]",
    )
    parser.add_argument(
        "--no-is-spot",
        action="store_false",
        dest="is_spot",
        help="If supported by the provider, specify that this is not a spot instance "
        "and is not subject to unexpected termination (default) "
        "[overrides $RMS_CLOUD_TASKS_INSTANCE_IS_SPOT]",
    )
    parser.add_argument(
        "--price",
        type=float,
        help="Price in USD/hour on this computer; optional information for the worker processes "
        "[overrides $RMS_CLOUD_TASKS_INSTANCE_PRICE]",
    )
    parser.add_argument(
        "--num-simultaneous-tasks",
        type=int,
        help="Number of concurrent tasks to process (defaults to number of vCPUs, or 1 if not "
        "specified) [overrides $RMS_CLOUD_TASKS_NUM_TASKS_PER_INSTANCE]",
    )
    parser.add_argument(
        "--max-runtime",
        type=int,
        help="Maximum allowed runtime in seconds; used to determine queue visibility "
        "timeout and to kill tasks that are running too long [overrides "
        "$RMS_CLOUD_TASKS_MAX_RUNTIME] (default 3600 seconds)",
    )
    parser.add_argument(
        "--max-memory-allowed-per-task",
        type=float,
        help="Maximum memory in GB each task process is allowed to use, enforced by the "
        "OS as an address-space limit on the process; a task that exceeds it fails with "
        "a MemoryError and is not retried "
        "[overrides $RMS_CLOUD_TASKS_MAX_MEMORY_ALLOWED_PER_TASK] (default no limit)",
    )
    parser.add_argument(
        "--shutdown-grace-period",
        type=int,
        help="How long to wait in seconds for processes to gracefully finish after shutdown (SIGINT, "
        "SIGTERM, or Ctrl-C) is requested before killing them [overrides "
        "$RMS_CLOUD_TASKS_SHUTDOWN_GRACE_PERIOD] (default 30 seconds)",
    )
    parser.add_argument(
        "--tasks-to-skip",
        type=int,
        help="Number of tasks to skip before processing any from the queue [overrides $RMS_CLOUD_TASKS_TO_SKIP]",
    )
    parser.add_argument(
        "--max-num-tasks",
        type=int,
        help="Maximum number of tasks to process [overrides $RMS_CLOUD_TASKS_MAX_NUM_TASKS]",
    )
    parser.add_argument(
        "--retry-on-exit",
        action="store_true",
        default=None,
        help="If specified, retry tasks on premature exit [overrides $RMS_CLOUD_TASKS_RETRY_ON_EXIT]",
    )
    parser.add_argument(
        "--no-retry-on-exit",
        action="store_false",
        dest="retry_on_exit",
        help="If specified, do not retry tasks on premature exit (default) [overrides $RMS_CLOUD_TASKS_RETRY_ON_EXIT]",
    )
    parser.add_argument(
        "--retry-on-exception",
        action="store_true",
        default=None,
        help="If specified, retry tasks on unhandled exception [overrides $RMS_CLOUD_TASKS_RETRY_ON_EXCEPTION]",
    )
    parser.add_argument(
        "--no-retry-on-exception",
        action="store_false",
        dest="retry_on_exception",
        help="If specified, do not retry tasks on unhandled exception (default) [overrides $RMS_CLOUD_TASKS_RETRY_ON_EXCEPTION]",
    )
    parser.add_argument(
        "--retry-on-timeout",
        action="store_true",
        default=None,
        help="If specified, tasks will be retried if they exceed the maximum runtime specified "
        "by --max-runtime [overrides $RMS_CLOUD_TASKS_RETRY_ON_TIMEOUT]",
    )
    parser.add_argument(
        "--no-retry-on-timeout",
        action="store_false",
        dest="retry_on_timeout",
        help="If specified, tasks will not be retried if they exceed the maximum runtime specified "
        "by --max-runtime (default) [overrides $RMS_CLOUD_TASKS_RETRY_ON_TIMEOUT]",
    )
    parser.add_argument(
        "--simulate-spot-termination-after",
        type=float,
        help="Number of seconds after worker start to simulate a spot termination notice "
        "[overrides $RMS_CLOUD_TASKS_SIMULATE_SPOT_TERMINATION_AFTER]",
    )
    parser.add_argument(
        "--simulate-spot-termination-delay",
        type=float,
        help="Number of seconds after a simulated spot termination notice to forcibly kill "
        "all running tasks "
        "[overrides $RMS_CLOUD_TASKS_SIMULATE_SPOT_TERMINATION_DELAY]",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Set the log level to DEBUG",
    )
    parser.add_argument(
        "--worker-log-file",
        help="Also write log output, including that of the task processes, to this file, "
        "appending if it exists [overrides $RMS_CLOUD_TASKS_WORKER_LOG_FILE]",
    )
    parser.add_argument(
        "--worker-log-file-level",
        type=str.upper,
        choices=LOG_LEVEL_NAMES,
        help="Logging level for --worker-log-file, independent of --verbose "
        "[overrides $RMS_CLOUD_TASKS_WORKER_LOG_FILE_LEVEL] (default DEBUG)",
    )

    return parser.parse_args(args)


class LocalTaskQueue:
    """A local task queue that reads tasks from a JSON file or a factory function."""

    def __init__(self, task_source: FCPath | Callable[[], Iterable[dict[str, Any]]]):
        """Initialize the local task queue.

        Args:
            task_source: FCPath to JSON file containing tasks, or a function that returns an
                iterator of tasks.
        """
        if isinstance(task_source, FCPath):
            self._tasks_iter = iter(self._yield_tasks_from_file(task_source))
        elif callable(task_source):
            self._tasks_iter = iter(task_source())
        else:
            raise TypeError(
                f"task_source must be FCPath or callable, got {type(task_source).__name__}"
            )

    def _yield_tasks_from_file(self, task_file: FCPath) -> Iterable[dict[str, Any]]:
        """
        Yield tasks from a JSON or YAML file as an iterator.

        This function uses streaming to read tasks files so that very large files can be
        processed without using a lot of memory or running slowly.

        Parameters:
            task_file: Path to the tasks file

        Yields:
            Task dictionaries (expected to have "task_id" and "data" keys)

        Raises:
            ValueError: If the file cannot be read
        """
        if task_file.suffix not in (".json", ".yaml", ".yml"):
            raise ValueError(
                f"Unsupported file format for tasks: {task_file}; must be .json, .yml, or .yaml"
            )
        with task_file.open(mode="r") as fp:
            if task_file.suffix == ".json":
                for task in json_stream.load(fp):
                    yield json_stream.to_standard_types(task)  # Convert to a dict
            else:
                # See https://stackoverflow.com/questions/429162/how-to-process-a-yaml-stream-in-python
                y = fp.readline()
                cont = True
                while cont:
                    ln = fp.readline()
                    if len(ln) == 0:
                        cont = False
                    if not ln.startswith("-") and len(ln) != 0:
                        y = y + ln
                    else:
                        yield yaml.load(y, Loader=yaml.Loader)[0]
                        y = ln

    async def receive_tasks(self, max_count: int) -> list[dict[str, Any]]:
        """Get a batch of tasks from the queue.

        Args:
            max_count: Maximum number of tasks to receive.

        Returns:
            List of tasks.
        """
        tasks: list[dict[str, Any]] = []
        for _ in range(max_count):
            try:
                task = next(self._tasks_iter)
            except StopIteration:
                return tasks
            task["ack_id"] = str(uuid.uuid4())
            tasks.append(task)
        return tasks

    async def acknowledge_task(self, ack_id: str) -> None:
        """Mark a task as completed.

        Args:
            ack_id: The acknowledgement ID of the task.
        """
        # For local queue, we don't need to do anything
        pass

    async def retry_task(self, ack_id: str) -> None:
        """Mark a task as failed.

        Args:
            ack_id: The acknowledgement ID of the task.
        """
        # For local queue, we don't need to do anything
        pass

    async def extend_message_visibility(self, ack_id: str, timeout: int | None = None) -> None:
        """Extend the visibility timeout for a message.

        Args:
            ack_id: The acknowledgement ID of the task.
            timeout: New visibility timeout in seconds (ignored for local queues).
        """
        # For local queue, we don't need to do anything
        pass


class WorkerData:
    """Class containing properties that can be safely inherited by child processes."""

    def __init__(self) -> None:
        """
        Initialize WorkerData; all attributes are set to None or defaults.
        """
        #: argparse.Namespace containing the command line arguments, including any additional
        #: arguments specified by the user
        self.args: argparse.Namespace | None = None
        self.provider: str | None = None  #: The cloud provider to use (AWS or GCP)
        self.project_id: str | None = None  #: The project ID to use (only for GCP)
        self.job_id: str | None = None  #: The job ID to use
        self.queue_name: str | None = None  #: The queue name to use
        self.exactly_once_queue: bool = False  #: Whether to use an exactly-once queue
        self.event_log_to_queue: bool = False  #: Whether to log events to a cloud-based queue
        #: The name of the cloud-based queue to log events to
        self.event_log_queue_name: str | None = None
        self.event_log_to_file: bool = False  #: Whether to log events to a file
        self.event_log_file: str | None = None  #: The name of the file to log events to
        self.log_file: str | None = None  #: The file to also write log output to
        self.log_file_level: int = logging.DEBUG  #: The logging level for log_file
        #: The interval in seconds between keep-alive events (0 disables them)
        self.keepalive_interval: float = 60.0
        self.instance_type: str | None = None  #: The instance type this task is running on
        self.num_cpus: int | None = None  #: The number of vCPUs on this computer
        self.memory_gb: float | None = None  #: The amount of memory on this computer
        self.local_ssd_gb: float | None = None  #: The amount of local SSD on this computer
        self.boot_disk_gb: float | None = None  #: The amount of boot disk on this computer
        self.is_spot: bool = False  #: Whether the instance is a spot instance
        self.price_per_hour: float | None = None  #: The price per hour for the instance
        self.num_simultaneous_tasks: int = 1  #: The number of simultaneous tasks to process
        self.max_runtime: int = 3600  #: The maximum runtime for a task in seconds (1 hour)
        #: The maximum memory in GB each task process may use (None means no limit)
        self.max_memory_allowed_per_task: float | None = None
        #: The time in seconds to wait for tasks to complete during shutdown
        self.shutdown_grace_period: int = 30
        self.retry_on_exit: bool = False  #: Whether to retry tasks on premature exit
        self.retry_on_exception: bool = False  #: Whether to retry tasks on unhandled exception
        self.retry_on_timeout: bool = False  #: Whether to retry tasks on timeout
        #: The number of seconds after worker start to simulate a spot termination notice
        self.simulate_spot_termination_after: float | None = None
        #: The number of seconds after a simulated spot termination notice to forcibly kill all running tasks
        self.simulate_spot_termination_delay: float | None = None
        self.shutdown_event: MP_Event | None = None  # Will be set to MP_Event
        self.termination_event: MP_Event | None = None  # Will be set to MP_Event

    @property
    def received_termination_notice(self) -> bool:
        """Whether the worker has received a termination notice. This is for a spot instance or
        system maintenance."""
        return self.termination_event is not None and self.termination_event.is_set()

    @property
    def received_shutdown_request(self) -> bool:
        """Whether the worker has received a shutdown request. This is for the user hitting
        Ctrl-C at the terminal or otherwise receiving a SIGINT or SIGTERM signal."""
        return self.shutdown_event is not None and self.shutdown_event.is_set()


class Worker:
    """Worker class for processing tasks from queues using multiprocessing."""

    def __init__(
        self,
        user_worker_function: Callable[[str, dict[str, Any], WorkerData], tuple[bool, str]],
        *,
        task_source: (str | Path | FCPath | Callable[[], Iterable[dict[str, Any]]] | None) = None,
        args: Sequence[str] | None = None,
        argparser: argparse.ArgumentParser | None = None,
    ):
        """
        Initialize the worker.

        Args:
            user_worker_function: The function to execute for each task. It will be called
                with the task_id, task_data dictionary, and Worker object as arguments.
            task_source: Optional task source. Can be a filename, a pathlib.Path, a
                filecache.FCPath, or a function that returns an iterator of tasks. If specified,
                this will override the command line and environment variable task sources.
            args: Optional list of command line arguments (sys.argv[1:]).
            argparser: Optional argument parser to use. If provided, the command line
                arguments used by Worker will be added before arguments are parsed.
                The resulting argparse.Namespace can be retrieved from the WorkerData
                structure.
        """
        self._user_worker_function = user_worker_function

        # Parse command line arguments if provided
        parsed_args = _parse_args(argparser, args)

        if parsed_args.verbose:
            set_console_log_level(logging.DEBUG)

        # Create the inheritable properties object first
        self._data = WorkerData()
        self._data.args = parsed_args

        # Open the log file before logging the configuration, so that the file has it too.
        # start() closes it when it returns.
        self._log_file_handler: logging.Handler | None = None
        self._open_log_file(parsed_args)

        logger.info("Configuration:")
        logger.info(f"  Log file: {self._data.log_file}")
        if self._data.log_file is not None:
            logger.info(f"  Log file level: {logging.getLevelName(self._data.log_file_level)}")

        # Set up multiprocessing events
        self._data.shutdown_event = cast(MP_Event, MP_CTX.Event())
        self._data.termination_event = cast(MP_Event, MP_CTX.Event())

        # Check if we're using a local tasks file
        self._task_source: str | Path | FCPath | Callable[[], Iterable[dict[str, Any]]] | None = (
            None
        )
        if task_source is not None:
            # Override both the command line and the environment variable
            if callable(task_source):
                self._task_source = task_source
            else:
                self._task_source = FCPath(task_source)
        else:
            self._task_source = parsed_args.task_file
            if self._task_source is None:
                self._task_source = os.getenv("RMS_CLOUD_TASKS_TASK_FILE")
            if self._task_source is not None and not callable(self._task_source):
                self._task_source = FCPath(self._task_source)
        if self._task_source:
            if callable(self._task_source):
                logger.info("  Using task factory function")
            else:
                logger.info(f'  Using local tasks file: "{self._task_source}"')
        self._task_source_is_empty = False

        # Get number of tasks to skip from args or environment variable
        self._tasks_to_skip = parsed_args.tasks_to_skip
        if self._tasks_to_skip is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_TO_SKIP")
            self._tasks_to_skip = int(env_val) if env_val is not None else None
        elif isinstance(self._tasks_to_skip, str):
            self._tasks_to_skip = int(self._tasks_to_skip)
        logger.info(f"  Tasks to skip: {self._tasks_to_skip}")

        # Get maximum number of tasks to process from args or environment variable
        self._max_num_tasks = parsed_args.max_num_tasks
        if self._max_num_tasks is None:
            self._max_num_tasks = os.getenv("RMS_CLOUD_TASKS_MAX_NUM_TASKS")
        if self._max_num_tasks is not None:
            self._max_num_tasks = int(self._max_num_tasks)
        logger.info(f"  Maximum number of tasks: {self._max_num_tasks}")
        self._task_skip_count = self._tasks_to_skip
        self._tasks_remaining = self._max_num_tasks

        # Get provider from args or environment variable
        self._data.provider = parsed_args.provider or os.getenv("RMS_CLOUD_TASKS_PROVIDER")
        if self._data.provider is None:
            if not self._task_source:
                logger.error(
                    "Provider not specified via --provider or RMS_CLOUD_TASKS_PROVIDER "
                    "and no tasks file specified via --task-file"
                )
                sys.exit(1)
            if parsed_args.event_log_to_queue:
                logger.error(
                    "--event-log-to-queue requires either --provider or RMS_CLOUD_TASKS_PROVIDER"
                )
                sys.exit(1)
        if self._data.provider is not None:
            self._data.provider = self._data.provider.upper()
        logger.info(f"  Provider: {self._data.provider}")

        # Get project ID from args or environment variable (optional - only for GCP)
        self._data.project_id = parsed_args.project_id or os.getenv("RMS_CLOUD_TASKS_PROJECT_ID")
        logger.info(f"  Project ID: {self._data.project_id}")

        # Get job ID from args or environment variable
        self._data.job_id = parsed_args.job_id or os.getenv("RMS_CLOUD_TASKS_JOB_ID")
        logger.info(f"  Job ID: {self._data.job_id}")

        # Get queue name from args or environment variable
        self._data.queue_name = parsed_args.queue_name or os.getenv("RMS_CLOUD_TASKS_QUEUE_NAME")
        if self._data.queue_name is None:
            self._data.queue_name = self._data.job_id
        logger.info(f"  Queue name: {self._data.queue_name}")

        if self._data.queue_name is None and not self._task_source:
            logger.error(
                "Queue name not specified via --queue-name or RMS_CLOUD_TASKS_QUEUE_NAME "
                "or --job-id or RMS_CLOUD_TASKS_JOB_ID and no tasks file specified via --task-file"
            )
            sys.exit(1)

        # Get exactly-once queue flag from args or environment variable
        self._data.exactly_once_queue = parsed_args.exactly_once_queue
        if self._data.exactly_once_queue is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_EXACTLY_ONCE_QUEUE")
            if env_val is None:
                self._data.exactly_once_queue = False
            else:
                self._data.exactly_once_queue = env_val.lower() in ("true", "1")
        logger.info(f"  Exactly-once queue: {self._data.exactly_once_queue}")

        # Get event log to file from args or environment variable
        self._data.event_log_to_file = parsed_args.event_log_to_file
        if self._data.event_log_to_file is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_EVENT_LOG_TO_FILE")
            if env_val is not None:
                self._data.event_log_to_file = env_val.lower() in ("true", "1")
            else:
                self._data.event_log_to_file = self._task_source is not None
        logger.info(f"  Event log to file: {self._data.event_log_to_file}")

        # Get event log file from args or environment variable
        self._data.event_log_file = _event_log_file_name(parsed_args)
        logger.info(f"  Event log file: {self._data.event_log_file}")

        self._data.event_log_to_queue = parsed_args.event_log_to_queue
        if self._data.event_log_to_queue is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_EVENT_LOG_TO_QUEUE")
            if env_val is not None:
                self._data.event_log_to_queue = env_val.lower() in ("true", "1")
            else:
                self._data.event_log_to_queue = self._task_source is None
        logger.info(f"  Event log to queue: {self._data.event_log_to_queue}")

        self._data.event_log_queue_name = None
        if self._data.event_log_to_queue:
            if self._data.queue_name:
                self._data.event_log_queue_name = f"{self._data.queue_name}-events"
                logger.info(f"  Event log queue name: {self._data.event_log_queue_name}")
            else:
                logger.error("--event-log-to-queue requires either --job-id or --queue-name")
                sys.exit(1)

        # Get keep-alive interval from args or environment variable
        raw_keepalive = parsed_args.keepalive_interval
        if raw_keepalive is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_KEEPALIVE_INTERVAL")
            raw_keepalive = float(env_val) if env_val is not None else None
        if raw_keepalive is not None:
            self._data.keepalive_interval = float(raw_keepalive)
        logger.info(f"  Keep-alive interval: {self._data.keepalive_interval} seconds")

        # Get instance type from args or environment variable
        self._data.instance_type = parsed_args.instance_type or os.getenv(
            "RMS_CLOUD_TASKS_INSTANCE_TYPE"
        )
        logger.info(f"  Instance type: {self._data.instance_type}")

        # Get number of vCPUs from args or environment variable
        self._data.num_cpus = parsed_args.num_cpus
        if self._data.num_cpus is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_INSTANCE_NUM_VCPUS")
            self._data.num_cpus = int(env_val) if env_val is not None else None
        else:
            self._data.num_cpus = int(self._data.num_cpus)
        logger.info(f"  Num CPUs: {self._data.num_cpus}")

        # Get memory from args or environment variable
        self._data.memory_gb = float(parsed_args.memory) if parsed_args.memory is not None else None
        if self._data.memory_gb is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_INSTANCE_MEM_GB")
            self._data.memory_gb = float(env_val) if env_val is not None else None
        logger.info(f"  Memory: {self._data.memory_gb} GB")

        # Get local SSD from args or environment variable
        self._data.local_ssd_gb = (
            float(parsed_args.local_ssd) if parsed_args.local_ssd is not None else None
        )
        if self._data.local_ssd_gb is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_INSTANCE_SSD_GB")
            self._data.local_ssd_gb = float(env_val) if env_val is not None else None
        logger.info(f"  Local SSD: {self._data.local_ssd_gb} GB")

        # Get boot disk size from args or environment variable
        self._data.boot_disk_gb = (
            float(parsed_args.boot_disk) if parsed_args.boot_disk is not None else None
        )
        if self._data.boot_disk_gb is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_INSTANCE_BOOT_DISK_GB")
            self._data.boot_disk_gb = float(env_val) if env_val is not None else None
        logger.info(f"  Boot disk size: {self._data.boot_disk_gb} GB")

        # Get spot instance flag from args or environment variable
        self._data.is_spot = parsed_args.is_spot
        if self._data.is_spot is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_INSTANCE_IS_SPOT")
            if env_val is not None:
                self._data.is_spot = env_val.lower() in ("true", "1")
        logger.info(f"  Spot instance: {self._data.is_spot}")

        # Get price per hour from args or environment variable
        self._data.price_per_hour = (
            float(parsed_args.price) if parsed_args.price is not None else None
        )
        if self._data.price_per_hour is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_INSTANCE_PRICE")
            self._data.price_per_hour = float(env_val) if env_val is not None else None
        logger.info(f"  Price per hour: {self._data.price_per_hour}")

        # Determine number of tasks per worker
        raw_tasks = parsed_args.num_simultaneous_tasks
        if raw_tasks is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_NUM_TASKS_PER_INSTANCE")
            raw_tasks = int(env_val) if env_val is not None else None
        if raw_tasks is not None:
            self._data.num_simultaneous_tasks = (
                int(raw_tasks) if isinstance(raw_tasks, str) else raw_tasks
            )
            logger.info(f"  Num simultaneous tasks: {self._data.num_simultaneous_tasks}")
        else:
            if self._data.num_cpus is not None:
                self._data.num_simultaneous_tasks = self._data.num_cpus
            else:
                self._data.num_simultaneous_tasks = 1
            logger.info(f"  Num simultaneous tasks (default): {self._data.num_simultaneous_tasks}")

        # Get maximum runtime from args or environment variable
        raw_runtime = parsed_args.max_runtime
        if raw_runtime is None:
            raw_runtime = os.getenv("RMS_CLOUD_TASKS_MAX_RUNTIME")
        if raw_runtime is None:
            self._data.max_runtime = 3600  # Default to 1 hour
        else:
            self._data.max_runtime = int(raw_runtime)
        logger.info(f"  Maximum runtime: {self._data.max_runtime} seconds")

        # Get maximum memory allowed per task from args or environment variable
        raw_max_memory = parsed_args.max_memory_allowed_per_task
        if raw_max_memory is None:
            env_val = os.getenv("RMS_CLOUD_TASKS_MAX_MEMORY_ALLOWED_PER_TASK")
            raw_max_memory = float(env_val) if env_val is not None else None
        self._data.max_memory_allowed_per_task = (
            float(raw_max_memory) if raw_max_memory is not None else None
        )
        if self._data.max_memory_allowed_per_task is not None:
            # A worker configured directly from the command line or the environment
            # bypasses the manager's RunConfig validation, so check the value here. A
            # non-finite value would raise while being converted to bytes in each task
            # process, and a negative one would be rejected by setrlimit and silently
            # leave the task running with no limit at all.
            if (
                not math.isfinite(self._data.max_memory_allowed_per_task)
                or self._data.max_memory_allowed_per_task <= 0
            ):
                logger.error(
                    "Maximum memory per task must be a positive number of GB, not "
                    f"{self._data.max_memory_allowed_per_task}"
                )
                sys.exit(1)
            logger.info(f"  Maximum memory per task: {self._data.max_memory_allowed_per_task} GB")
        else:
            logger.info("  Maximum memory per task: No limit")

        # Get shutdown grace period from args or environment variable
        self._data.shutdown_grace_period = (
            parsed_args.shutdown_grace_period
            if parsed_args.shutdown_grace_period is not None
            else int(os.getenv("RMS_CLOUD_TASKS_SHUTDOWN_GRACE_PERIOD", 30))
        )
        logger.info(f"  Shutdown grace period: {self._data.shutdown_grace_period} seconds")

        # Get retry on exit from args or environment variable
        self._data.retry_on_exit = parsed_args.retry_on_exit
        if self._data.retry_on_exit is None:
            retry_str = os.getenv("RMS_CLOUD_TASKS_RETRY_ON_EXIT")
            if retry_str is not None:
                self._data.retry_on_exit = retry_str.lower() in ("true", "1")
        logger.info(f"  Retry on exit: {self._data.retry_on_exit}")

        # Get retry on exception from args or environment variable
        self._data.retry_on_exception = parsed_args.retry_on_exception
        if self._data.retry_on_exception is None:
            retry_str = os.getenv("RMS_CLOUD_TASKS_RETRY_ON_EXCEPTION")
            if retry_str is not None:
                self._data.retry_on_exception = retry_str.lower() in ("true", "1")
        logger.info(f"  Retry on exception: {self._data.retry_on_exception}")

        # Get retry on timeout from args or environment variable
        self._data.retry_on_timeout = parsed_args.retry_on_timeout
        if self._data.retry_on_timeout is None:
            retry_str = os.getenv("RMS_CLOUD_TASKS_RETRY_ON_TIMEOUT")
            if retry_str is not None:
                self._data.retry_on_timeout = retry_str.lower() in ("true", "1")
        logger.info(f"  Retry on timeout: {self._data.retry_on_timeout}")

        # Get simulate spot termination after from args or environment variable
        self._data.simulate_spot_termination_after = parsed_args.simulate_spot_termination_after
        if self._data.simulate_spot_termination_after is None:
            after_str = os.getenv("RMS_CLOUD_TASKS_SIMULATE_SPOT_TERMINATION_AFTER")
            if after_str is not None:
                self._data.simulate_spot_termination_after = float(after_str)
        if self._data.simulate_spot_termination_after is not None:
            logger.info(
                f"  Simulating spot termination after {self._data.simulate_spot_termination_after} seconds"
            )

            # Get simulate spot termination delay from args or environment variable
            self._data.simulate_spot_termination_delay = parsed_args.simulate_spot_termination_delay
            if self._data.simulate_spot_termination_delay is None:
                delay_str = os.getenv("RMS_CLOUD_TASKS_SIMULATE_SPOT_TERMINATION_DELAY")
                if delay_str is not None:
                    self._data.simulate_spot_termination_delay = float(delay_str)
            if self._data.simulate_spot_termination_delay is not None:
                logger.info(
                    "    Simulating spot termination delay of "
                    f"{self._data.simulate_spot_termination_delay} seconds"
                )
            else:
                logger.warning(
                    "  Simulating spot termination after but no delay specified; "
                    "tasks will never be killed"
                )

        # State tracking
        self._running = False
        self._task_queue: Any = None

        # Track processes
        self._next_worker_id: int = 0
        self._processes: dict[int, dict[str, Any]] = {}  # Maps worker # to process and task
        self._num_tasks_not_retried: int = 0
        self._num_tasks_retried: int = 0
        self._num_tasks_timed_out: int = 0
        self._num_tasks_exited: int = 0
        self._num_tasks_exception: int = 0
        self._num_tasks_memory_exceeded: int = 0

        # Task queue for inter-process communication
        self._result_queue: MP_Queue = cast(MP_Queue, MP_CTX.Queue())

        # Semaphores for synchronizing process operations
        self._process_ops_semaphore = asyncio.Semaphore(1)  # For process creation/monitoring
        self._task_queue_semaphore = asyncio.Semaphore(1)  # For task queue operations
        # Held while a task's message is settled (acknowledged or given back) or has its
        # visibility extended, and only for that one call, so that an extension never
        # follows a settlement. It is never held while events are sent, unlike the
        # process semaphore, so renewals don't wait for those.
        self._message_lock = asyncio.Lock()

        # Register signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

        self._hostname = socket.gethostname()
        self._instance_identity: str | None = None
        self._event_logger_fp: IO[Any] | None = None
        self._event_logger_queue: QueueManager | None = None

    @property
    def _is_spot(self) -> bool:
        """Whether the worker is running on a spot instance."""
        return self._data.is_spot or self._data.simulate_spot_termination_after is not None

    def _retry_interrupted_tasks(self) -> None:
        """Put back on the queue any task whose process exits from now on.

        Once the worker is shutting down, or the instance is about to be reclaimed, a
        task process that exits without a result was interrupted rather than failed:
        the same signal can reach it as reached the worker, or the instance can go.
        Its task must run again elsewhere, whatever --retry-on-exit says about tasks
        that exit on their own.

        Tasks from a local task file or factory are left alone: they can't be put back,
        and an event saying they will be retried would be false.
        """
        if self._task_source:
            return
        if not self._data.retry_on_exit:
            logger.info("Tasks interrupted from now on will be retried, not acknowledged")
            self._data.retry_on_exit = True

    def _signal_handler(self, signum: int, frame: Any) -> None:
        """Handle termination signals."""
        signal_name = signal.Signals(signum).name
        logger.warning(f"Received signal {signal_name}, initiating graceful shutdown")
        if self._data.shutdown_event is not None:
            self._data.shutdown_event.set()
        self._retry_interrupted_tasks()
        signal.signal(signal.SIGINT, signal.SIG_DFL)  # So a second time will kill the process
        signal.signal(signal.SIGTERM, signal.SIG_DFL)

    async def _queue_acknowledge_task_with_logging(self, task: dict[str, Any]) -> None:
        """Complete a task with logging of errors."""
        try:
            async with self._message_lock:
                async with self._task_queue_semaphore:
                    await self._task_queue.acknowledge_task(task["ack_id"])
                task["settled"] = True
        except Exception as e:
            logger.error(f"Error completing task {task['task_id']}: {e}", exc_info=True)
            await self._log_non_fatal_exception(traceback.format_exc())

    async def _queue_retry_task_with_logging(self, task: dict[str, Any]) -> None:
        """Fail a task with logging of errors."""
        try:
            async with self._message_lock:
                async with self._task_queue_semaphore:
                    await self._task_queue.retry_task(task["ack_id"])
                task["settled"] = True
        except Exception as e:
            logger.error(f"Error failing task {task['task_id']}: {e}", exc_info=True)
            await self._log_non_fatal_exception(traceback.format_exc())

    _EVENT_TYPE_TASK_COMPLETED = "task_completed"
    _EVENT_TYPE_TASK_EXCEPTION = "task_exception"
    _EVENT_TYPE_TASK_TIMED_OUT = "task_timed_out"
    _EVENT_TYPE_TASK_EXITED = "task_exited"
    _EVENT_TYPE_NON_FATAL_EXCEPTION = "non_fatal_exception"
    _EVENT_TYPE_FATAL_EXCEPTION = "fatal_exception"
    _EVENT_TYPE_SPOT_TERMINATION = "spot_termination"
    _EVENT_TYPE_KEEP_ALIVE = "keep_alive"

    async def _log_event(self, event: dict[str, Any], *, queue_only: bool = False) -> None:
        """Log an event to the event log.

        Args:
            event: The event to log; must contain an "event_type" key.
            queue_only: If True, only send the event to the cloud-based event queue,
                never to the local event log file.
        """
        # Reorder so these fields are first in the diction to make the display nicer
        new_event = {
            "timestamp": utc_now_iso(),
            "hostname": self._hostname,
            "event_type": event["event_type"],
            **event,
        }
        if self._event_logger_fp and not queue_only:
            self._event_logger_fp.write(json.dumps(new_event) + "\n")
            self._event_logger_fp.flush()
        if self._event_logger_queue:
            await self._event_logger_queue.send_message(new_event)

    async def _log_task_completed(
        self,
        task_id: str,
        *,
        retry: bool,
        elapsed_time: float,
        result: Any,
        peak_memory_gb: float | None = None,
    ) -> None:
        """Log a task completed event."""
        await self._log_event(
            {
                "event_type": self._EVENT_TYPE_TASK_COMPLETED,
                "task_id": task_id,
                "retry": retry,
                "elapsed_time": elapsed_time,
                "peak_memory_gb": peak_memory_gb,
                "result": result,
            }
        )

    async def _log_task_exception(
        self,
        task_id: str,
        *,
        retry: bool,
        elapsed_time: float,
        exception: str,
        peak_memory_gb: float | None = None,
    ) -> None:
        """Log a task exception event."""
        await self._log_event(
            {
                "event_type": self._EVENT_TYPE_TASK_EXCEPTION,
                "task_id": task_id,
                "retry": retry,
                "elapsed_time": elapsed_time,
                "peak_memory_gb": peak_memory_gb,
                "exception": exception,
            }
        )

    async def _log_task_timed_out(
        self, task_id: str, *, retry: bool, runtime: float, peak_memory_gb: float | None = None
    ) -> None:
        """Log a task timed out event."""
        await self._log_event(
            {
                "event_type": self._EVENT_TYPE_TASK_TIMED_OUT,
                "task_id": task_id,
                "retry": retry,
                "elapsed_time": runtime,
                "peak_memory_gb": peak_memory_gb,
            }
        )

    async def _log_task_exited(
        self,
        task_id: str,
        *,
        retry: bool,
        elapsed_time: float,
        exit_code: int,
        peak_memory_gb: float | None = None,
    ) -> None:
        """Log a task exited event."""
        await self._log_event(
            {
                "event_type": self._EVENT_TYPE_TASK_EXITED,
                "task_id": task_id,
                "retry": retry,
                "elapsed_time": elapsed_time,
                "peak_memory_gb": peak_memory_gb,
                "exit_code": exit_code,
            }
        )

    async def _log_non_fatal_exception(self, exception: str) -> None:
        """Log a non-fatal exception event."""
        await self._log_event(
            {
                "event_type": self._EVENT_TYPE_NON_FATAL_EXCEPTION,
                "exception": exception,
            }
        )

    async def _log_fatal_exception(self, exception: str) -> None:
        """Log a fatal exception event."""
        await self._log_event(
            {
                "event_type": self._EVENT_TYPE_FATAL_EXCEPTION,
                "exception": exception,
            }
        )

    async def _log_spot_termination(self) -> None:
        """Log a spot termination event.

        The instance ID is included so the orchestrator can tell which instance is going
        away and start a replacement for it; the hostname is not always the name the
        provider knows the instance by.
        """
        instance_id = await asyncio.to_thread(self._get_instance_identity)
        await self._log_event(
            {
                "event_type": self._EVENT_TYPE_SPOT_TERMINATION,
                "instance_id": instance_id,
            }
        )

    async def _log_keep_alive(self) -> None:
        """Log a keep-alive event to the cloud-based event queue only."""
        # The metadata server lookup uses synchronous HTTP calls, so run it in a
        # thread to avoid blocking the event loop
        instance_id = await asyncio.to_thread(self._get_instance_identity)
        await self._log_event(
            {
                "event_type": self._EVENT_TYPE_KEEP_ALIVE,
                "instance_id": instance_id,
            },
            queue_only=True,
        )

    @staticmethod
    def _aws_metadata_headers() -> dict[str, str]:
        """Return the headers an AWS instance metadata request needs.

        Instances that require IMDSv2 (the default for current AMIs) answer a request
        without a session token with 401, so a token is requested first. If that fails,
        no headers are returned and the request falls back to IMDSv1.

        Returns:
            dict[str, str]: The token header, or an empty dict.
        """
        try:
            token_response = requests.put(
                "http://169.254.169.254/latest/api/token",
                headers={"X-aws-ec2-metadata-token-ttl-seconds": "21600"},
                timeout=2,
            )
            if token_response.status_code == 200:
                return {"X-aws-ec2-metadata-token": token_response.text}
            logger.debug(
                f"The metadata server refused a session token (HTTP "
                f"{token_response.status_code}); falling back to IMDSv1"
            )
        except Exception:
            # An instance that requires IMDSv2 will then answer 401, so say why
            logger.debug(
                "Could not get a metadata session token; falling back to IMDSv1",
                exc_info=True,
            )
        return {}

    def _get_instance_identity(self) -> str:
        """Get the instance ID as known to the cloud provider.

        Queries the provider's metadata server so the returned value matches the
        instance ID reported by the instance managers (GCP/Azure: instance name;
        AWS: instance ID like "i-0abc..."). Falls back to the hostname if the
        metadata server is unavailable (e.g. when not running on a cloud instance).
        Only a metadata-server result is cached; the hostname fallback is re-tried
        on the next call in case the failure was transient.

        Returns:
            The instance ID, or the hostname if the metadata server can't be reached.
        """
        if self._instance_identity is not None:
            return self._instance_identity

        identity: str | None = None
        try:
            if self._data.provider == "AWS":
                response = requests.get(
                    "http://169.254.169.254/latest/meta-data/instance-id",
                    headers=self._aws_metadata_headers(),
                    timeout=2,
                )
                if response.status_code == 200:
                    identity = response.text.strip()

            elif self._data.provider == "GCP":
                response = requests.get(
                    "http://metadata.google.internal/computeMetadata/v1/instance/name",
                    headers={"Metadata-Flavor": "Google"},
                    timeout=2,
                )
                if response.status_code == 200:
                    identity = response.text.strip()

            elif self._data.provider == "AZURE":
                response = requests.get(
                    "http://169.254.169.254/metadata/instance/compute/name",
                    params={"api-version": "2021-02-01", "format": "text"},
                    headers={"Metadata": "true"},
                    timeout=2,
                )
                if response.status_code == 200:
                    identity = response.text.strip()
        except Exception as e:
            logger.debug(f"Error querying the metadata server for the instance ID: {e}")

        if identity:
            self._instance_identity = identity
            logger.info(f"Instance identity for keep-alive events: {identity}")
            return identity

        # Don't cache the fallback: if the metadata server failure was transient, a
        # permanently cached hostname would make the task manager believe this instance
        # never started (on AWS the hostname doesn't match the instance ID) and
        # terminate it even though it is healthy. Keep-alives are infrequent, so
        # re-trying the lookup on each one is cheap.
        logger.debug("Could not determine instance ID from metadata server; using hostname")
        return self._hostname

    async def _keepalive_worker(self) -> None:
        """Background worker that periodically sends keep-alive events.

        The events are sent to the cloud-based event queue only (never to a local
        event log file) so the task manager can detect instances that failed to
        start or have crashed.
        """
        interval = self._data.keepalive_interval
        logger.info(f"Starting keep-alive worker with {interval}s interval")

        last_sent: float | None = None

        while self._running:
            current_time = time.time()
            if last_sent is None or current_time - last_sent >= interval:
                try:
                    await self._log_keep_alive()
                except Exception as e:
                    logger.warning(f"Failed to send keep-alive event: {e}")
                    # We'll try again on the next interval
                last_sent = current_time
            await asyncio.sleep(1)

    async def start(self) -> None:
        """Start the worker and process tasks until it is shut down.

        The log file given by --worker-log-file, if any, is closed when this returns, so
        that logging by whatever runs afterwards in this process doesn't go to it.
        """
        try:
            await self._start()
        finally:
            if self._log_file_handler is not None:
                remove_log_file(self._log_file_handler)
                self._log_file_handler = None

    async def _start(self) -> None:
        """Start the worker and process tasks until it is shut down."""
        self._task_list = []

        if self._data.event_log_to_file and self._data.event_log_file is not None:
            logger.debug(f'Starting event logger for file "{self._data.event_log_file}"')
            try:
                self._event_logger_fp = open(self._data.event_log_file, "a")
            except Exception as e:
                logger.error(f"Error opening event log file: {e}", exc_info=True)
                sys.exit(1)

        if self._data.event_log_to_queue:
            logger.debug(f'Starting event logger for queue "{self._data.event_log_queue_name}"')
            try:
                self._event_logger_queue = await create_queue(
                    provider=self._data.provider,
                    queue_name=self._data.event_log_queue_name,
                    project_id=self._data.project_id,
                    exactly_once=self._data.exactly_once_queue,
                )
            except Exception as e:
                logger.error(f"Error initializing event log queue: {e}", exc_info=True)
                sys.exit(1)

        if self._task_source:
            if isinstance(self._task_source, FCPath):
                logger.debug(f'Starting task scheduler for local tasks file "{self._task_source}"')
            else:
                logger.debug("Starting task scheduler for factory task queue")

            try:
                # self._task_source is truthy here; it can only be str | Path | FCPath | Callable.
                # We convert str|Path to FCPath and leave FCPath or Callable unchanged.
                src = self._task_source
                local_src: FCPath | Callable[[], Iterable[dict[str, Any]]] = (
                    src if (isinstance(src, FCPath) or callable(src)) else FCPath(src)
                )
                self._task_queue = LocalTaskQueue(local_src)
            except Exception as e:
                logger.error(f"Error initializing local task queue: {e}", exc_info=True)
                await self._log_fatal_exception(traceback.format_exc())
                sys.exit(1)
        else:
            logger.debug(
                f"Starting task scheduler for {(self._data.provider or '').upper()} queue "
                f'"{self._data.queue_name}"'
            )
            try:
                # The queue, including its visibility timeout, is created and configured
                # by "cloud_tasks run" before any worker starts; a worker only ever attaches
                # to it. Creating it here would be useless anyway, since a Pub/Sub
                # subscription receives no message published before it existed.
                self._task_queue = await create_queue(
                    provider=self._data.provider,
                    queue_name=self._data.queue_name,
                    project_id=self._data.project_id,
                    exactly_once=self._data.exactly_once_queue,
                )
            except Exception as e:
                logger.error(f"Error initializing task queue: {e}", exc_info=True)
                await self._log_fatal_exception(traceback.format_exc())
                sys.exit(1)

        self._start_time = time.time()
        self._running = True

        # Start the result handler in the main process
        self._task_list.append(asyncio.create_task(self._handle_results()))

        # Start the task feeder to get tasks from the queue
        self._task_list.append(asyncio.create_task(self._feed_tasks_to_workers()))

        # Start the process runtime monitor
        self._task_list.append(asyncio.create_task(self._monitor_process_runtimes()))

        # Start the termination check loop
        if self._is_spot:
            self._task_list.append(asyncio.create_task(self._check_termination_loop()))

        # Start the visibility renewal worker for cloud queues only
        if not self._task_source:
            self._task_list.append(asyncio.create_task(self._visibility_renewal_worker()))

        # Start the keep-alive worker for cloud-based event queues only
        if self._event_logger_queue is not None and self._data.keepalive_interval > 0:
            self._task_list.append(asyncio.create_task(self._keepalive_worker()))

        # Process tasks until shutdown
        await self._wait_for_shutdown()
        await self._cleanup_tasks()

        total = self._num_tasks_not_retried + self._num_tasks_retried
        logger.info(
            f"Task scheduler shutdown complete. Not retried: {self._num_tasks_not_retried}, "
            f"Retried: {self._num_tasks_retried}, Timed out: {self._num_tasks_timed_out}, "
            f"Exited: {self._num_tasks_exited}, "
            f"Memory exceeded: {self._num_tasks_memory_exceeded}, Total: {total}"
        )
        # We don't log an event here because this only happens when the user hits Ctrl-C

    async def _cleanup_tasks(self) -> None:
        """Cleanup all tasks."""
        self._running = False
        for task in self._task_list:
            # Needed because of mocks used during testing
            try:
                await task
            except Exception:  # pragma: no cover
                pass
        self._task_list = []

    async def _handle_results(self) -> None:
        """Handle results from worker processes."""
        while self._running:
            try:
                # We primarily look for processes that have exited. Once we find one,
                # we check the result queue to find the results from that process. If the
                # results aren't there, then the process exited prematurely.
                # Update the number of active processes in case one of them has exited
                # prematurely
                async with self._process_ops_semaphore:
                    # Whether to retry an exited task is decided when its exit is seen. A
                    # shutdown signal or termination notice that arrives while the events
                    # below are sent describes the tasks running then, not one that had
                    # already exited on its own. The decision is kept with the process, so
                    # that if sending its event fails and the exit is handled again on a
                    # later pass, it is not decided again under a notice that came since.
                    exited_processes = {}
                    for worker_id, process_data in self._processes.items():
                        p = process_data["process"]
                        if not p.is_alive():
                            logger.debug(f"Worker #{worker_id} (PID {p.pid}) has exited")
                            retry = process_data.setdefault(
                                "retry_on_exit", self._data.retry_on_exit
                            )
                            exited_processes[worker_id] = (process_data, retry)

                    # Now go through the result queue. Each result is kept with its process
                    # until it has been handled, so that if sending its event fails, a later
                    # pass handles the result again rather than taking the process for one
                    # that exited without reporting anything.
                    while not self._result_queue.empty():
                        worker_id, retry, result = self._result_queue.get_nowait()

                        if worker_id not in self._processes:  # pragma: no cover
                            # Race condition with max_runtime most likely
                            logger.debug(
                                f"Worker #{worker_id} reported results but process had previously "
                                "exited; this is probably due to a race condition with "
                                "max_runtime and should be ignored"
                            )
                            continue

                        self._processes[worker_id]["reported"] = (retry, result)

                    reported = [
                        (worker_id, process_data)
                        for worker_id, process_data in self._processes.items()
                        if "reported" in process_data
                    ]
                    # Each is handled on its own, so that one whose event can't be sent
                    # doesn't hold up the others; it is kept, and handled again next pass
                    for worker_id, process_data in reported:
                        # Whatever happens, it reported a result and did not exit without one
                        exited = exited_processes.pop(worker_id, None) is not None
                        try:
                            await self._handle_reported_result(worker_id, process_data, exited)
                        except Exception as e:
                            await self._log_result_handling_error(e)

                    # Check for processes that exited prematurely; we didn't get result messages
                    # from these
                    for worker_id, (process_data, retry) in exited_processes.items():
                        try:
                            await self._handle_exited_process(worker_id, process_data, retry)
                        except Exception as e:
                            await self._log_result_handling_error(e)

                # Sleep briefly to avoid CPU hogging
                await asyncio.sleep(0.1)

            except Exception as e:
                await self._log_result_handling_error(e)
                await asyncio.sleep(1)  # Wait a bit longer on error

    async def _log_result_handling_error(self, error: Exception) -> None:
        """Log an error handling a task's result or exit, and send a non_fatal_exception event.

        Must be called from the except clause that caught the error.

        Parameters:
            error: The error.
        """
        logger.error(f"Error handling results: {error}", exc_info=True)
        try:
            await self._log_non_fatal_exception(traceback.format_exc())
        except Exception as log_error:
            # Sending it can fail for the same reason as the event that failed. Keep
            # handling results regardless: a result kept after its event failed is handled
            # again on the next pass.
            logger.exception(f"Could not send a non_fatal_exception event: {log_error}")

    async def _handle_reported_result(
        self, worker_id: int, process_data: dict[str, Any], exited: bool
    ) -> None:
        """Report a task's result, settle its message, and stop tracking its process.

        If this raises, as when the event can't be sent, the result stays with the process
        and is handled again on the next pass.

        Parameters:
            worker_id: The task's worker number.
            process_data: The task's entry in _processes, holding its "reported" result.
            exited: Whether its process had been seen to exit.
        """
        retry, result = process_data["reported"]
        # Counted once, though a result whose event could not be sent is handled again;
        # every count is made before the event is sent, which can fail
        count = not process_data.get("counted")
        process_data["counted"] = True
        p = process_data["process"]
        task = process_data["task"]

        if not exited:
            # We caught this process between the time it sent a result and the
            # time it exited. It's possible it's wedged, or that we were
            # just lucky. Either way, we'll kill it off just to be safe.
            p.kill()
            # Reap it, so that its peak memory is known for the event below
            await _wait_for_exit(p, 1)

        elapsed_time = time.time() - process_data["start_time"]
        peak_memory_gb = _peak_memory_gb(p)
        if retry == "exception":
            if count:
                self._num_tasks_exception += 1
                if self._data.retry_on_exception:
                    self._num_tasks_retried += 1
                else:
                    self._num_tasks_not_retried += 1
            logger.warning(
                f"Worker #{worker_id} reported task {task['task_id']} raised "
                f"an unhandled exception in {elapsed_time:.1f} seconds, "
                f"{'retrying' if self._data.retry_on_exception else 'not retrying'}: "
                f"{result}"
            )
            await self._log_task_exception(
                task["task_id"],
                retry=self._data.retry_on_exception,
                elapsed_time=elapsed_time,
                exception=result,
                peak_memory_gb=peak_memory_gb,
            )
            if self._data.retry_on_exception:
                await self._queue_retry_task_with_logging(task)
            else:
                await self._queue_acknowledge_task_with_logging(task)
        elif retry == "memory_error":
            if count:
                self._num_tasks_memory_exceeded += 1
            if count:
                self._num_tasks_not_retried += 1
            logger.warning(
                f"Worker #{worker_id} reported task {task['task_id']} exceeded "
                "the memory limit"
                f"{f' of {self._data.max_memory_allowed_per_task} GB' if self._data.max_memory_allowed_per_task is not None else ''} "
                f"in {elapsed_time:.1f} seconds; not retrying"
            )
            await self._log_task_exception(
                task["task_id"],
                retry=False,
                elapsed_time=elapsed_time,
                exception=result,
                peak_memory_gb=peak_memory_gb,
            )
            await self._queue_acknowledge_task_with_logging(task)
        elif retry:
            if count:
                self._num_tasks_retried += 1
            logger.info(
                f"Worker #{worker_id} reported task {task['task_id']} completed "
                f"in {elapsed_time:.1f} seconds but will be retried; result: "
                f"{result}"
            )
            await self._log_task_completed(
                task["task_id"],
                retry=True,
                elapsed_time=elapsed_time,
                result=result,
                peak_memory_gb=peak_memory_gb,
            )
            await self._queue_retry_task_with_logging(task)
        else:
            if count:
                self._num_tasks_not_retried += 1
            logger.info(
                f"Worker #{worker_id} reported task {task['task_id']} completed "
                f"in {elapsed_time:.1f} seconds with no retry; result: {result}"
            )
            await self._log_task_completed(
                task["task_id"],
                retry=False,
                elapsed_time=elapsed_time,
                result=result,
                peak_memory_gb=peak_memory_gb,
            )
            await self._queue_acknowledge_task_with_logging(task)
        del self._processes[worker_id]

    async def _handle_exited_process(
        self, worker_id: int, process_data: dict[str, Any], retry: bool
    ) -> None:
        """Report a task whose process exited without a result, and settle its message.

        If this raises, as when the event can't be sent, the process is still tracked and
        its exit is handled again on the next pass.

        Parameters:
            worker_id: The task's worker number.
            process_data: The task's entry in _processes.
            retry: Whether to retry the task, as decided when its exit was first seen.
        """
        # Counted once, though an exit whose event could not be sent is handled again
        count = not process_data.get("counted")
        process_data["counted"] = True
        # Every count is made before the event is sent, which can fail
        if count:
            self._num_tasks_exited += 1
            if retry:
                self._num_tasks_retried += 1
            else:
                self._num_tasks_not_retried += 1
        try:
            exit_code = process_data["process"].exitcode
        except Exception:  # pragma: no cover
            exit_code = None
        task = process_data["task"]
        elapsed_time = time.time() - process_data["start_time"]
        peak_memory_gb = _peak_memory_gb(process_data["process"])
        peak_text = f" at a peak of {peak_memory_gb:.3f} GB" if peak_memory_gb is not None else ""
        logger.warning(
            f"Worker #{worker_id} (PID {process_data['process'].pid}) processing "
            f'task "{task["task_id"]}" exited prematurely in {elapsed_time:.1f} '
            f"seconds{peak_text} with exit code {exit_code}; "
            f"{'retrying' if retry else 'not retrying'}"
        )
        await self._log_task_exited(
            task["task_id"],
            retry=retry,
            elapsed_time=elapsed_time,
            exit_code=exit_code,
            peak_memory_gb=peak_memory_gb,
        )

        # The queue does what the event said. A termination notice or
        # shutdown signal can set retry_on_exit while the event is being
        # sent, and a task the event called finished must not be requeued.
        if retry:
            await self._queue_retry_task_with_logging(task)
        else:
            # If we're not retrying on exit, mark it as complete
            await self._queue_acknowledge_task_with_logging(task)

        del self._processes[worker_id]

    async def _wait_for_shutdown(self, interval: float = 0.5) -> None:
        """Wait for the shutdown event and then clean up."""
        # Wait until shutdown is requested
        while self._running and not self._data.received_shutdown_request:
            if self._task_source_is_empty:
                if len(self._processes) == 0:
                    logger.info("Local task source is empty and all processes complete; exiting")
                    self._running = False
                    return
                logger.info(
                    f"Local task source is empty; waiting for {len(self._processes)} processes to "
                    "complete"
                )
                await asyncio.sleep(interval)
                continue

            if len(self._processes) == 0 and self._data.received_termination_notice:
                logger.info("Termination event set and all processes complete; exiting")
                self._running = False
                return
            await asyncio.sleep(interval)

        logger.info("Shutdown requested, stopping worker processes")
        if self._data.shutdown_event is not None:
            self._data.shutdown_event.set()

        # Allow processes some time to finish current tasks
        shutdown_start = time.time()
        while (
            len(self._processes) > 0
            and time.time() - shutdown_start < self._data.shutdown_grace_period
        ):
            remaining_time = self._data.shutdown_grace_period - (time.time() - shutdown_start)
            logger.info(
                f"Waiting for {len(self._processes)} active tasks to complete; "
                f"{remaining_time:.0f} seconds remaining"
            )
            await asyncio.sleep(1)

        # Terminate any remaining processes
        async with self._process_ops_semaphore:
            for worker_id, process_data in self._processes.items():
                p = process_data["process"]
                if p.is_alive():
                    logger.info(f"Terminating process worker #{worker_id} (PID {p.pid})")
                    p.terminate()

            # Wait for processes to exit
            for worker_id, process_data in self._processes.items():
                p = process_data["process"]
                p.join(timeout=5)
                if p.is_alive():
                    logger.warning(
                        f"Process worker #{worker_id} (PID {p.pid}) did not exit, killing"
                    )
                    p.kill()

            self._processes = {}
            self._running = False

    async def _check_termination_loop(self) -> None:
        """Periodically check if the instance is scheduled for termination."""
        while self._running and not self._data.received_shutdown_request:
            try:
                termination_notice = await self._check_termination_notice()
                if termination_notice and not self._data.received_termination_notice:
                    logger.warning("Instance termination notice received")
                    if self._data.termination_event is not None:
                        self._data.termination_event.set()
                    self._retry_interrupted_tasks()
                    await self._log_spot_termination()
                    # When the termination actually occurs, we don't need to do anything;
                    # this instance will simply stop running. If the workers were in the
                    # middle of doing something, they will be aborted at a random point.
                    # They had better be checking termination_event periodically or before
                    # they do something important.
                    break

            except Exception as e:
                logger.error(f"Error checking for termination: {e}", exc_info=True)
                await self._log_non_fatal_exception(traceback.format_exc())
            # Check every 5 seconds for real instance, .1 second for simulated
            if self._data.simulate_spot_termination_after is not None:
                await asyncio.sleep(0.1)
            else:
                await asyncio.sleep(5)

        if self._running and self._data.simulate_spot_termination_delay is not None:
            # If we're simulating a spot termination, wait for the delay and then kill all
            # running processes
            await asyncio.sleep(self._data.simulate_spot_termination_delay)
            if self._running:
                logger.info("Simulated spot termination delay complete, killing all processes")
                async with self._process_ops_semaphore:
                    for worker_id, process_data in self._processes.items():
                        p = process_data["process"]
                        if p.is_alive():
                            logger.info(f"Terminating process worker #{worker_id} (PID {p.pid})")
                            p.terminate()

                    # Wait for processes to exit
                    for worker_id, process_data in self._processes.items():
                        p = process_data["process"]
                        p.join(timeout=5)
                        if p.is_alive():
                            logger.warning(
                                f"Process worker #{worker_id} (PID {p.pid}) did not exit, killing"
                            )
                            p.kill()

                    self._processes = {}
                    self._running = False

    async def _check_termination_notice(self) -> bool:
        """
        Check if the instance is scheduled for termination.

        This varies by cloud provider:
        - AWS: Check the instance metadata service
        - GCP: Check the metadata server
        - Azure: Check for scheduled events

        Returns:
            True if the instance is scheduled for termination, False otherwise
        """
        # Check for simulated termination first
        if self._data.simulate_spot_termination_after is not None:
            elapsed_time = time.time() - self._start_time
            if elapsed_time >= self._data.simulate_spot_termination_after:
                logger.info(
                    f"Simulating spot termination notice received after {elapsed_time:.1f} seconds"
                )
                return True
            return False

        # The metadata request blocks for up to its timeout, and this runs every few
        # seconds on the event loop that also feeds tasks and renews their leases.
        return await asyncio.to_thread(self._query_termination_notice)

    def _query_termination_notice(self) -> bool:
        """Ask the provider's metadata server whether this instance is being reclaimed.

        Returns:
            True if the instance is scheduled for termination, False otherwise or if
            the metadata server could not be reached.
        """
        try:
            if self._data.provider == "AWS":
                # AWS spot termination check. This returns 404 until an interruption is
                # scheduled, and 401 without a token on an instance that requires IMDSv2.
                response = requests.get(
                    "http://169.254.169.254/latest/meta-data/spot/instance-action",
                    headers=self._aws_metadata_headers(),
                    timeout=2,
                )
                return response.status_code == 200

            elif self._data.provider == "GCP":
                # GCP preemption check
                response = requests.get(
                    "http://metadata.google.internal/computeMetadata/v1/instance/preempted",
                    headers={"Metadata-Flavor": "Google"},
                    timeout=2,
                )
                return response.text.strip().lower() == "true"

            elif self._data.provider == "AZURE":
                # TODO Azure doesn't have a direct API yet
                return False

        except Exception:  # pragma: no cover
            pass

        # Can't happen
        return False  # pragma: no cover

    async def _feed_tasks_to_workers(self) -> None:
        """Fetch tasks from the cloud queue and feed them to worker processes."""
        while self._running:
            try:
                if self._data.received_shutdown_request or self._data.received_termination_notice:
                    # If we're shutting down for any reason, don't start any new tasks
                    await asyncio.sleep(1)
                    continue

                # Only fetch new tasks if we have capacity
                max_concurrent = self._data.num_simultaneous_tasks
                if len(self._processes) >= max_concurrent:
                    # Wait for workers to process tasks
                    await asyncio.sleep(0.1)
                    continue

                # Receive tasks
                async with self._task_queue_semaphore:
                    tasks = await self._task_queue.receive_tasks(
                        max_count=max(0, min(5, max_concurrent - len(self._processes)))
                    )

                if tasks:
                    for task in tasks:
                        async with self._process_ops_semaphore:
                            # Checked holding the semaphore, which may have been waited for:
                            # a notice or signal that came while these were being received,
                            # or while this waited, means they are given back for a worker
                            # that is staying, rather than started here or held until they
                            # time out
                            give_back = (
                                self._data.received_shutdown_request
                                or self._data.received_termination_notice
                            )
                            if not give_back:
                                if self._task_skip_count is not None and self._task_skip_count > 0:
                                    self._task_skip_count -= 1
                                    logger.debug(f"Skipping task {task['task_id']}")
                                    continue
                                if self._tasks_remaining is not None:
                                    if self._tasks_remaining <= 0:
                                        break
                                    self._tasks_remaining -= 1
                                    logger.info("Remaining tasks: %d", self._tasks_remaining)

                                # Start a new process for this task
                                worker_id = self._next_worker_id
                                self._next_worker_id += 1
                                p = _TASK_PROCESS_CLASS(
                                    target=self._worker_process_main,
                                    args=(
                                        worker_id,
                                        self._user_worker_function,
                                        self._data,
                                        task["task_id"],  # Can't pass in task because it may
                                        task["data"],  # have non-serializable fields
                                        self._result_queue,
                                    ),
                                )
                                p.daemon = True  # Guarantees exit when main process dies
                                p.start()
                                self._processes[worker_id] = {
                                    "worker_id": worker_id,
                                    "process": p,
                                    "start_time": time.time(),
                                    "last_renewal_time": time.time(),
                                    "task": task,
                                }
                                logger.info(
                                    f"Started single-task worker #{worker_id} (PID {p.pid})"
                                )
                                logger.debug(
                                    f"Queued task {task['task_id']}, active tasks: "
                                    f"{len(self._processes)}"
                                )
                        if give_back:
                            if self._task_source is not None:
                                # A task read from a local task file or factory can't be
                                # put back
                                logger.info(
                                    f"Leaving task {task['task_id']} unstarted, since the "
                                    "worker is shutting down"
                                )
                            else:
                                # Outside the semaphore: returning it is a call to the queue
                                logger.info(
                                    f"Returning task {task['task_id']} to the queue unstarted, "
                                    "since the worker is shutting down"
                                )
                                await self._queue_retry_task_with_logging(task)
                else:
                    # If no tasks and using a local task file or function, we're done
                    if self._task_source is not None:
                        self._task_source_is_empty = True
                    # If no tasks, sleep to avoid hammering the queue
                    await asyncio.sleep(1)

            except Exception as e:
                logger.error(f"Error feeding tasks to workers: {e}", exc_info=True)
                await self._log_non_fatal_exception(traceback.format_exc())
                await asyncio.sleep(1)  # Wait a bit longer on error

    async def _monitor_process_runtimes(self) -> None:
        """Monitor process runtimes and kill processes that exceed max_runtime."""
        while self._running:
            current_time = time.time()

            # Check each process's runtime
            processes_to_delete = []
            async with self._process_ops_semaphore:
                for worker_id, process_data in self._processes.items():
                    if "reported" in process_data:
                        # The task finished and reported its result, which is waiting to
                        # be handled again after its event could not be sent
                        continue
                    start_time = process_data["start_time"]
                    p = process_data["process"]
                    task = process_data["task"]
                    runtime = current_time - start_time
                    if runtime <= self._data.max_runtime:
                        continue

                    self._num_tasks_timed_out += 1
                    logger.warning(
                        f"Worker #{worker_id} (PID {p.pid}), task "
                        f"{process_data['task']['task_id']} exceeded max runtime of "
                        f"{self._data.max_runtime} seconds (actual runtime {runtime:.1f} seconds); "
                        "terminating"
                    )
                    # Kill the process that exceeded runtime
                    try:
                        p.terminate()
                        await _wait_for_exit(p, 1)
                        if p.is_alive():
                            logger.warning(
                                f"Worker #{worker_id} (PID {p.pid}) did not terminate, killing"
                            )
                            p.kill()
                            await _wait_for_exit(p, 1)
                    except Exception as e:
                        logger.error(
                            f"Error terminating process worker #{worker_id} (PID {p.pid}): {e}"
                        )
                        await self._log_non_fatal_exception(traceback.format_exc())

                    # Logged after the process is gone, so that its peak memory is known.
                    # The retry flag must match what happens to the message below, or
                    # the task database marks the task terminally timed out while the
                    # message goes back on the queue for another attempt
                    try:
                        await self._log_task_timed_out(
                            task["task_id"],
                            retry=self._data.retry_on_timeout,
                            runtime=runtime,
                            peak_memory_gb=_peak_memory_gb(p),
                        )
                    except Exception as e:
                        # The process is already gone. A failure to report it must not
                        # stop this monitor for every later task; the result handler
                        # would then see the killed process as one that exited by itself.
                        # The task is still retried or acknowledged as configured, even
                        # though the job then has no outcome for it (#72).
                        logger.error(
                            f"Error logging the timeout of task {task['task_id']}: {e}",
                            exc_info=True,
                        )

                    # Mark task as failed in the queue
                    try:
                        if self._data.retry_on_timeout:
                            self._num_tasks_retried += 1
                            logger.info(
                                f"Worker #{worker_id}: Task {task['task_id']} will be retried"
                            )
                            try:
                                await self._queue_retry_task_with_logging(task)
                            except Exception as e:
                                logger.error(
                                    f"Error failing task {task['task_id']} after exception: {e}",
                                    exc_info=True,
                                )
                                await self._log_non_fatal_exception(traceback.format_exc())
                        else:
                            self._num_tasks_not_retried += 1
                            logger.info(
                                f"Worker #{worker_id}: Task {task['task_id']} will not be retried"
                            )
                            try:
                                await self._queue_acknowledge_task_with_logging(task)
                            except Exception as e:
                                logger.error(
                                    f"Error completing task {task['task_id']} after exception: {e}",
                                    exc_info=True,
                                )
                                await self._log_non_fatal_exception(traceback.format_exc())
                    except Exception as e:
                        logger.error(f"Error marking task {task['task_id']} as completed: {e}")
                        await self._log_non_fatal_exception(traceback.format_exc())

                    # Remove from tracking
                    processes_to_delete.append(worker_id)

                for worker_id in processes_to_delete:
                    del self._processes[worker_id]

            await asyncio.sleep(1)  # Check every second

    async def _visibility_renewal_worker(self) -> None:
        """Background worker that renews visibility timeouts for long-running tasks."""
        # Calculate renewal interval based on max visibility timeout
        max_visibility = self._task_queue.get_max_visibility_timeout()
        if max_visibility is None:
            logger.info("No max visibility timeout found, skipping visibility renewal worker")
            return

        renewal_check_interval = max(max_visibility // 10, 10)

        when_to_renew = max_visibility // 2  # Renew half way through the visibility timeout

        logger.info(f"Starting visibility renewal worker with {renewal_check_interval}s interval")

        last_renewal_time = time.time()

        while self._running:
            try:
                # Only perform renewals every renewal_interval seconds, but check more often
                # so that we can notice when _running is set to False.
                current_time = time.time()
                if current_time - last_renewal_time >= renewal_check_interval:
                    renewal_needed = []

                    # Chosen without the process semaphore, which the result handler holds
                    # through a whole pass, sending events as it goes, and renewals must not
                    # wait for that. Nothing here awaits, so nothing changes the processes
                    # meanwhile; each one is rechecked before it is renewed.
                    for worker_id, process_data in list(self._processes.items()):
                        time_since_last_renewal = current_time - process_data["last_renewal_time"]

                        # Renew if the task has finished with a result that is waiting to be
                        # handled, at every check: what was granted last may have been cut
                        # short to its max_runtime, and its message must not be handed out
                        # meanwhile. Otherwise renew if we haven't renewed recently and the
                        # task is still running.
                        if "reported" in process_data or (
                            time_since_last_renewal >= when_to_renew
                            and process_data["process"].is_alive()
                        ):
                            renewal_needed.append((worker_id, process_data))

                    # Renew visibility timeouts
                    for worker_id, process_data in renewal_needed:
                        # A task whose result is waiting to be handled is renewed at every
                        # check, for three checks' worth: asking for the most the queue
                        # allows can fail, as SQS refuses an extension that would end more
                        # than 12 hours after the message was received
                        extension = min(max_visibility, 3 * renewal_check_interval)
                        try:
                            async with self._message_lock:
                                # Rechecked, and decided, holding the message lock: before
                                # this got it the task may have been handled, and its message
                                # acknowledged or given back, which an extension must not
                                # follow, or have finished with a result that is now waiting
                                # to be handled
                                if self._processes.get(
                                    worker_id
                                ) is not process_data or process_data["task"].get("settled"):
                                    continue
                                # A task whose result is waiting to be handled, after its
                                # event could not be sent, is held until it is, so that no
                                # other worker runs it meanwhile
                                if "reported" not in process_data:
                                    time_left = int(
                                        self._data.max_runtime
                                        - (time.time() - process_data["start_time"])
                                    )
                                    if time_left <= 0:
                                        # Task has exceeded max runtime, don't renew
                                        continue
                                    extension = time_left + 10
                                # extend_message_visibility will automatically clip
                                # to the maximum value allowed
                                await self._task_queue.extend_message_visibility(
                                    process_data["task"]["ack_id"], extension
                                )
                            process_data["last_renewal_time"] = current_time
                            logger.debug(
                                f"Renewed visibility timeout for worker #{worker_id} "
                                f"task {process_data['task']['task_id']} for {extension}s"
                            )
                        except Exception as e:
                            logger.warning(
                                f"Failed to renew visibility timeout for worker #{worker_id} "
                                f"task {process_data['task']['task_id']} for {extension}s: {e}"
                            )
                            # Continue with other renewals - we'll have more opportunities
                            # to try this one again

                    # Reset last_renewal_time after performing renewals
                    last_renewal_time = current_time

                await asyncio.sleep(1)

            except Exception as e:
                logger.error(f"Error in visibility renewal worker: {e}", exc_info=True)
                await asyncio.sleep(1)

    def _open_log_file(self, parsed_args: argparse.Namespace) -> None:
        """Start writing log output to the file given by --worker-log-file or the environment.

        The path is made absolute so that the task processes, which open the same file,
        find it even if the task changes directory. Exits with status 1 if the level is
        not a known level name, the file is the event log file, or the file cannot be
        opened.

        Parameters:
            parsed_args: The parsed command line arguments.
        """
        log_file = parsed_args.worker_log_file or os.getenv("RMS_CLOUD_TASKS_WORKER_LOG_FILE")
        if not log_file:
            return
        level_name = parsed_args.worker_log_file_level or os.getenv(
            "RMS_CLOUD_TASKS_WORKER_LOG_FILE_LEVEL", "DEBUG"
        )
        level_name = level_name.upper()
        if level_name not in LOG_LEVEL_NAMES:
            logger.error(
                f"Invalid log file level {level_name!r}; use one of {', '.join(LOG_LEVEL_NAMES)}"
            )
            sys.exit(1)
        log_file = os.path.abspath(log_file)
        # Log lines among the event log's JSON records would make it unreadable. The
        # event log may not be written to a file at all, but a log file that is the same
        # file is surely a mistake either way.
        if _same_file(log_file, _event_log_file_name(parsed_args)):
            logger.error(
                f"The log file {log_file} is also the event log file; choose another file "
                "for --worker-log-file or --event-log-file"
            )
            sys.exit(1)
        level = logging.getLevelNamesMapping()[level_name]
        try:
            self._log_file_handler = add_log_file(log_file, level)
        except OSError as e:
            logger.error(f"Cannot open log file {log_file}: {e}")
            sys.exit(1)
        self._data.log_file = log_file
        self._data.log_file_level = level

    @staticmethod
    def _worker_process_main(
        worker_id: int,
        user_worker_function: Callable[[str, dict[str, Any], WorkerData], tuple[bool, str]],
        worker_data: WorkerData,
        task_id: str,
        task_data: dict[str, Any],
        result_queue: MP_Queue,
    ) -> None:
        """Main function for worker processes."""
        # We inherited signal catching from the parent process, but we don't want that
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)

        # Set up logging for this process
        logging.basicConfig(
            level=logging.INFO,
            format=f"%(asctime)s - Process-{worker_id} - %(levelname)s - %(message)s",
        )
        logger = logging.getLogger(f"worker-{worker_id}")

        # A spawned process starts with only the console handler, so the task's output
        # reaches the log file only if this process opens the file too. Each record is
        # appended in a single write, so the processes' lines do not split each other.
        if worker_data.log_file is not None:
            try:
                add_log_file(worker_data.log_file, worker_data.log_file_level)
            except OSError as e:
                logger.warning(
                    f"Worker #{worker_id}: Cannot open log file {worker_data.log_file}: {e}"
                )

        # Apply the memory limit, if any, before running the task so the OS enforces it;
        # allocations beyond the limit fail and raise MemoryError
        max_memory_gb = worker_data.max_memory_allowed_per_task
        if max_memory_gb is not None:
            if resource is None:
                logger.warning(
                    f"Worker #{worker_id}: A memory limit was requested but the 'resource' "
                    "module is not available on this platform; no limit will be applied"
                )
            else:
                max_memory_bytes = int(max_memory_gb * 1024**3)
                try:
                    resource.setrlimit(resource.RLIMIT_AS, (max_memory_bytes, max_memory_bytes))
                    logger.info(f"Worker #{worker_id}: Memory limited to {max_memory_gb} GB")
                except (ValueError, OSError) as e:
                    logger.warning(f"Worker #{worker_id}: Failed to set memory limit: {e}")

        # Initialize task execution environment
        try:
            logger.info(f"Worker #{worker_id}: Started, processing task {task_id}")
            start_time = time.time()

            # Process the task
            try:
                # Execute task in isolated environment
                retry, result = Worker._execute_task_isolated(
                    task_id,
                    task_data,
                    worker_data,
                    user_worker_function,
                )
                processing_time = time.time() - start_time

                logger.info(
                    f"Worker #{worker_id}: Completed task {task_id} in "
                    f"{processing_time:.2f} seconds, retry {retry}"
                )

                # Send result back to main process
                result_queue.put((worker_id, retry, result))

            except MemoryError:
                logger.error(
                    f"Worker #{worker_id}: Task {task_id} exceeded the memory limit"
                    f"{f' of {max_memory_gb} GB' if max_memory_gb is not None else ''}"
                )
                # Send failure back to main process; memory limit violations are never
                # retried
                result_queue.put((worker_id, "memory_error", str(traceback.format_exc())))

            except Exception as e:
                logger.error(
                    f"Worker #{worker_id}: Unhandled exception executing task {task_id}: {e}",
                    exc_info=True,
                )
                # Send failure back to main process
                result_queue.put((worker_id, "exception", str(traceback.format_exc())))

        except Exception as e:
            logger.error(f"Worker #{worker_id}: Unhandled exception - {e}", exc_info=True)

        logger.info(f"Worker #{worker_id}: Exiting")
        sys.exit(0)

    @staticmethod
    def _execute_task_isolated(
        task_id: str,
        task_data: dict[str, Any],
        worker_data: WorkerData,
        user_worker_function: Callable[[str, dict[str, Any], WorkerData], tuple[bool, str]],
    ) -> tuple[bool, str]:
        """
        Execute a task in isolation.

        This static method executes a task without dependencies on the main Worker class,
        allowing it to run in a separate process.

        Args:
            task_id: Unique ID for the task
            task_data: Task data to process
            worker_data: WorkerData object containing properties that can be safely inherited
            user_worker_function: The function to execute for each task

        Returns:
            Tuple of (retry, result)
        """
        return user_worker_function(task_id, task_data, worker_data)
