"""Tests for the worker's --worker-log-file and --worker-log-file-level options."""

import logging
import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest

from cloud_tasks.common.logging_config import configure_logging
from cloud_tasks.worker.worker import Worker, WorkerData

WorkerFunction = Callable[[str, dict[str, Any], WorkerData], tuple[bool, str]]

_BASE_ARGV = ["worker.py", "--provider", "AWS", "--job-id", "test-job"]


def _log_files(root: logging.Logger) -> list[tuple[str, int]]:
    """Return (path, level) of each log file cloud_tasks attached to the root logger.

    Matching on the handler name leaves out the file handler pytest's own logging
    plugin attaches.
    """
    return [
        (cast(logging.FileHandler, h).baseFilename, h.level)
        for h in root.handlers
        if h.get_name() == "rms_cloud_tasks_file"
    ]


@pytest.mark.parametrize(
    ("argv", "env", "expected_level"),
    [
        (["--worker-log-file", "worker.log"], {}, logging.DEBUG),
        (
            ["--worker-log-file", "worker.log", "--worker-log-file-level", "warning"],
            {},
            logging.WARNING,
        ),
        (
            [],
            {
                "RMS_CLOUD_TASKS_WORKER_LOG_FILE": "worker.log",
                "RMS_CLOUD_TASKS_WORKER_LOG_FILE_LEVEL": "info",
            },
            logging.INFO,
        ),
        (
            ["--worker-log-file", "worker.log", "--worker-log-file-level", "ERROR"],
            {
                "RMS_CLOUD_TASKS_WORKER_LOG_FILE": "other.log",
                "RMS_CLOUD_TASKS_WORKER_LOG_FILE_LEVEL": "INFO",
            },
            logging.ERROR,
        ),
    ],
    ids=["arg-default-level", "arg-level", "env", "args-override-env"],
)
def test_worker_writes_its_log_to_the_file(
    mock_worker_function: WorkerFunction,
    restore_root_logging: logging.Logger,
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
    env: dict[str, str],
    expected_level: int,
) -> None:
    """The file comes from the argument or the environment and gets its own level."""
    configure_logging(level=logging.INFO)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(sys, "argv", _BASE_ARGV + argv)

    worker = Worker(mock_worker_function)

    expected_path = os.path.abspath("worker.log")
    assert worker._data.log_file == expected_path
    assert worker._data.log_file_level == expected_level
    assert _log_files(restore_root_logging) == [(expected_path, expected_level)]
    text = Path(expected_path).read_text()
    # The configuration is logged at INFO, so it reaches only files at INFO or below
    assert ("Configuration:" in text) == (expected_level <= logging.INFO)
    assert not Path("other.log").exists()


def test_worker_without_a_log_file(
    mock_worker_function: WorkerFunction,
    restore_root_logging: logging.Logger,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With neither the argument nor the environment variable, no file is opened."""
    monkeypatch.setattr(sys, "argv", _BASE_ARGV)

    worker = Worker(mock_worker_function)

    assert worker._data.log_file is None
    assert _log_files(restore_root_logging) == []


@pytest.mark.parametrize(
    ("argv", "env", "message"),
    [
        (
            [],
            {
                "RMS_CLOUD_TASKS_WORKER_LOG_FILE": "worker.log",
                "RMS_CLOUD_TASKS_WORKER_LOG_FILE_LEVEL": "LOUD",
            },
            "Invalid log file level 'LOUD'",
        ),
        (["--worker-log-file", "missing-dir/worker.log"], {}, "Cannot open log file"),
        (["--worker-log-file", "events.log"], {}, "is also the event log file"),
        (
            ["--worker-log-file", "run.jsonl"],
            {"RMS_CLOUD_TASKS_EVENT_LOG_FILE": "run.jsonl"},
            "is also the event log file",
        ),
    ],
    ids=["bad-level", "unopenable-file", "default-event-log", "named-event-log"],
)
def test_worker_exits_on_a_bad_log_file_setting(
    mock_worker_function: WorkerFunction,
    restore_root_logging: logging.Logger,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    argv: list[str],
    env: dict[str, str],
    message: str,
) -> None:
    """A bad level, an unopenable file, or the event log file exits with 1.

    Log lines written to the event log file would make it unreadable as JSON lines, so
    that file is not opened at all.
    """
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(sys, "argv", _BASE_ARGV + argv)

    with pytest.raises(SystemExit) as exc_info:
        Worker(mock_worker_function)

    assert exc_info.value.code == 1
    assert message in caplog.text
    assert _log_files(restore_root_logging) == []
    assert not Path("events.log").exists()
    assert not Path("run.jsonl").exists()


@pytest.mark.parametrize("link", [os.symlink, os.link], ids=["symbolic", "hard"])
def test_worker_exits_on_a_link_to_the_event_log(
    mock_worker_function: WorkerFunction,
    restore_root_logging: logging.Logger,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    link: Callable[[str, str], None],
) -> None:
    """A log file that is a link to the event log file is the event log file too."""
    Path("events.log").write_text('{"event_type": "earlier"}\n')
    link("events.log", "worker.log")
    monkeypatch.setattr(sys, "argv", [*_BASE_ARGV, "--worker-log-file", "worker.log"])

    with pytest.raises(SystemExit) as exc_info:
        Worker(mock_worker_function)

    assert exc_info.value.code == 1
    assert "is also the event log file" in caplog.text
    assert Path("events.log").read_text() == '{"event_type": "earlier"}\n'


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", [None, SystemExit(1)], ids=["returns", "exits"])
async def test_worker_closes_its_log_file_when_it_finishes(
    mock_worker_function: WorkerFunction,
    restore_root_logging: logging.Logger,
    monkeypatch: pytest.MonkeyPatch,
    ending: BaseException | None,
) -> None:
    """The log file is detached when start() ends, so later logging doesn't go to it."""
    monkeypatch.setattr(sys, "argv", [*_BASE_ARGV, "--worker-log-file", "worker.log"])
    worker = Worker(mock_worker_function)
    assert len(_log_files(restore_root_logging)) == 1
    monkeypatch.setattr(worker, "_start", AsyncMock(side_effect=ending))

    if ending is None:
        await worker.start()
    else:
        with pytest.raises(SystemExit):
            await worker.start()

    assert _log_files(restore_root_logging) == []
    logging.getLogger("after_the_worker").warning("unrelated message")
    assert "unrelated message" not in Path("worker.log").read_text()


def _logging_worker_function(
    task_id: str, task_data: dict[str, Any], worker: WorkerData
) -> tuple[bool, str]:
    """Log one DEBUG line from the task, then succeed."""
    logging.getLogger("user_task").debug("task %s says hello", task_id)
    return False, "success"


def _process_worker_data(log_file: str | None) -> MagicMock:
    """Build the WorkerData a task process receives, with the given log file."""
    worker_data = MagicMock()
    worker_data.max_memory_allowed_per_task = None
    worker_data.received_shutdown_request = False
    worker_data.received_termination_notice = False
    worker_data.log_file = log_file
    worker_data.log_file_level = logging.DEBUG
    return worker_data


def test_task_process_writes_to_the_log_file(
    tmp_path: Path, restore_root_logging: logging.Logger, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A task process opens the log file itself, so the task's own output reaches it."""
    # A spawned process starts with only the console handler at INFO
    configure_logging(level=logging.INFO)
    monkeypatch.setattr(sys, "exit", MagicMock())
    log_file = tmp_path / "worker.log"
    log_file.write_text("from the main process\n")
    result_queue = MagicMock()

    Worker._worker_process_main(
        3,
        _logging_worker_function,
        _process_worker_data(str(log_file)),
        "task-7",
        {},
        result_queue,
    )

    lines = log_file.read_text().splitlines()
    assert lines[0] == "from the main process"
    assert any(line.endswith("DEBUG - task task-7 says hello") for line in lines)
    assert any("Worker #3: Completed task task-7" in line for line in lines)
    result_queue.put.assert_called_once_with((3, False, "success"))


def test_task_process_runs_the_task_when_the_log_file_cannot_be_opened(
    tmp_path: Path,
    restore_root_logging: logging.Logger,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A task process that cannot open the log file warns and still runs the task."""
    configure_logging(level=logging.INFO)
    monkeypatch.setattr(sys, "exit", MagicMock())
    result_queue = MagicMock()
    log_file = tmp_path / "missing-dir" / "worker.log"

    Worker._worker_process_main(
        3,
        _logging_worker_function,
        _process_worker_data(str(log_file)),
        "task-7",
        {},
        result_queue,
    )

    # configure_logging replaces caplog's handler, so read the console output instead
    assert f"WARNING - Worker #3: Cannot open log file {log_file}" in capsys.readouterr().err
    result_queue.put.assert_called_once_with((3, False, "success"))
