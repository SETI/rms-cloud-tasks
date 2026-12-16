"""
Tests for cloud_tasks.common.logging_config: MicrosecondFormatter and configure_logging.
"""

import io
import logging
import os
import re
from collections.abc import Generator
from pathlib import Path
from typing import TypedDict
from unittest.mock import patch

import pytest

from cloud_tasks.common import logging_config
from cloud_tasks.common.logging_config import (
    MicrosecondFormatter,
    add_log_file,
    configure_logging,
    remove_log_file,
    set_console_log_level,
    wrap_log_text,
)


class LoggingState(TypedDict):
    """Saved state for root and library loggers."""

    root_level: int
    root_handlers: list[logging.Handler]
    lib_levels: dict[str, int]


# Library loggers that configure_logging mutates; used to save/restore in tests.
_LOGGING_LIBRARIES = [
    "asyncio",
    "urllib3",
    "boto",
    "boto3",
    "boto3.resources",
    "botocore",
    "google",
    "google.auth",
    "google.cloud",
    "google.cloud.pubsub",
    "azure",
    "azure.servicebus",
]


def _save_logging_state() -> LoggingState:
    """Save root logger and library logger state for later restore.

    Preserves root logger level, root handlers (and their formatter/level), and
    logger-specific levels for _LOGGING_LIBRARIES.

    Returns:
        LoggingState with keys: root_level (int), root_handlers (list of
        logging.Handler), lib_levels (mapping from _LOGGING_LIBRARIES names to int).
    """
    root = logging.getLogger()
    return LoggingState(
        root_level=root.level,
        root_handlers=list(root.handlers),
        lib_levels={lib: logging.getLogger(lib).level for lib in _LOGGING_LIBRARIES},
    )


def _restore_logging_state(state: LoggingState) -> None:
    """Restore root and library logger state from a previous _save_logging_state().

    Restores root level, root handlers, and per-library levels for
    _LOGGING_LIBRARIES. Used by preserve_logging_state and _save_logging_state.

    Parameters:
        state: LoggingState with keys "root_level" (int), "root_handlers" (list of
            logging.Handler), "lib_levels" (dict mapping _LOGGING_LIBRARIES names
            to int).

    Returns:
        None.

    Raises:
        KeyError: If a required key is missing from state.
    """
    root = logging.getLogger()
    root.setLevel(state["root_level"])
    for handler in list(root.handlers):
        root.removeHandler(handler)
    for handler in state["root_handlers"]:
        root.addHandler(handler)
    for lib, level in state["lib_levels"].items():
        logging.getLogger(lib).setLevel(level)


def test_microsecond_formatter() -> None:
    """Test that MicrosecondFormatter correctly formats timestamps with millisecond precision."""
    # Create a formatter with the microsecond format
    formatter = MicrosecondFormatter(
        fmt="%(asctime)s - %(name)s - %(levelname)s - %(message)s", datefmt="%Y-%m-%d %H:%M:%S.%f"
    )

    # Create a log record with a known timestamp
    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg="Test message",
        args=(),
        exc_info=None,
    )

    # Format the record
    formatted = formatter.format(record)

    # Check that the timestamp has millisecond precision (3 digits after the dot)
    timestamp_pattern = r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}"
    assert re.search(timestamp_pattern, formatted), f"Timestamp format incorrect: {formatted}"


@pytest.fixture
def preserve_logging_state() -> Generator[None, None, None]:
    """Save root logging state before the test and restore it after.

    Yields:
        None. While the test runs, logging state is unchanged; after the test,
        _restore_logging_state restores the root logger level and handlers (and
        handler formatter/level), and logger-specific levels for _LOGGING_LIBRARIES.
        Propagation flags are not explicitly saved; handlers are replaced on restore.
    Notes:
        Function-scoped so each test gets a clean restore. Uses _save_logging_state
        and _restore_logging_state to preserve and restore the saved state.
    """
    state = _save_logging_state()
    console_level_without_handler = logging_config._console_level_without_handler
    yield
    _restore_logging_state(state)
    logging_config._console_level_without_handler = console_level_without_handler


def test_configure_logging(preserve_logging_state: None) -> None:
    """Test that configure_logging properly sets up the logging system."""
    # Configure logging first to get the formatter
    root_logger = configure_logging(level=logging.INFO)
    original_formatter = root_logger.handlers[0].formatter

    # Now set up our capture handler with the same formatter
    string_io = io.StringIO()
    handler = logging.StreamHandler(string_io)
    handler.setFormatter(original_formatter)

    # Replace the default handler with our capture handler
    root_logger.handlers = [handler]

    # Test that library loggers are set to CRITICAL
    for lib in _LOGGING_LIBRARIES:
        lib_logger = logging.getLogger(lib)
        assert lib_logger.level == logging.CRITICAL, f"{lib} logger not set to CRITICAL"

    # Test that root logger is set to INFO
    assert root_logger.level == logging.INFO, "Root logger not set to INFO"

    # Test that the formatter is correctly set (Python 3.2+ uses _style._fmt)
    formatter = handler.formatter
    assert isinstance(formatter, MicrosecondFormatter), "Handler not using MicrosecondFormatter"
    fmt_val = getattr(formatter, "_fmt", getattr(formatter._style, "_fmt", None))
    assert fmt_val == "%(asctime)s %(levelname)s - %(message)s"
    assert formatter.datefmt == "%Y-%m-%d %H:%M:%S.%f"

    # Test logging a message
    test_logger = logging.getLogger("test_logger")
    test_logger.info("Test message")
    log_output = string_io.getvalue()

    # Verify the log format
    timestamp_pattern = r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}"
    message_pattern = f"{timestamp_pattern} INFO - Test message\n"
    assert re.match(message_pattern, log_output), f"Log output format incorrect: {log_output}"

    # Test that library messages at INFO level are not logged
    lib_logger = logging.getLogger("boto3")
    lib_logger.info("This should not appear")
    log_output = string_io.getvalue()
    assert "This should not appear" not in log_output

    # Test that library messages at CRITICAL level are logged
    lib_logger.critical("This should appear")
    log_output = string_io.getvalue()
    assert "This should appear" in log_output


def test_configure_logging_custom_levels(preserve_logging_state: None) -> None:
    """Test configure_logging with custom log levels."""
    # Configure with DEBUG for main loggers and WARNING for libraries
    root_logger = configure_logging(level=logging.DEBUG, libraries_level=logging.WARNING)

    # Test root logger level
    assert root_logger.level == logging.DEBUG

    # Test library logger levels
    lib_logger = logging.getLogger("boto3")
    assert lib_logger.level == logging.WARNING


def test_wrap_log_text_wraps_prose() -> None:
    """Long paragraphs become lines short enough to log one at a time."""
    text = "word " * 60
    lines = wrap_log_text(text.strip(), width=40)
    assert len(lines) > 1
    assert all(len(line) <= 40 for line in lines)
    assert " ".join(lines).split() == text.split()


def test_wrap_log_text_indents_continuations() -> None:
    """Continuation lines are indented so they read as continuations."""
    lines = wrap_log_text("word " * 20, width=30, indent="  ")
    assert not lines[0].startswith(" ")
    assert all(line.startswith("  ") for line in lines[1:])


def test_wrap_log_text_leaves_laid_out_lines_alone() -> None:
    """A line that is already laid out, like a table row, is passed through untouched."""
    row = "    roles/compute.instanceAdmin.v1  create, list and terminate instances, and more"
    lines = wrap_log_text(f"a paragraph\n{row}", width=40)
    assert row in lines


def test_wrap_log_text_keeps_blank_paragraphs() -> None:
    """An empty paragraph stays a line, so deliberate spacing survives."""
    assert wrap_log_text("one\n\ntwo", width=40) == ["one", "", "two"]


def _console_handler() -> logging.Handler:
    """Return the console handler configure_logging installed."""
    (handler,) = [
        h for h in logging.getLogger().handlers if h.get_name() == "rms_cloud_tasks_console"
    ]
    return handler


def test_log_file_and_console_have_separate_levels(
    preserve_logging_state: None, tmp_path: Path
) -> None:
    """The log file gets DEBUG records the WARNING-level console does not show."""
    configure_logging(level=logging.WARNING)
    console_stream = io.StringIO()
    console = _console_handler()
    assert isinstance(console, logging.StreamHandler)
    console.setStream(console_stream)
    log_path = tmp_path / "run.log"

    handler = add_log_file(log_path, logging.DEBUG)
    test_logger = logging.getLogger("test_log_file")
    test_logger.debug("debug detail")
    test_logger.warning("a warning")
    handler.flush()

    file_text = log_path.read_text(encoding="utf-8")
    assert re.search(r"\d{2}:\d{2}:\d{2}\.\d{3} DEBUG - debug detail\n", file_text)
    assert "WARNING - a warning" in file_text
    assert "debug detail" not in console_stream.getvalue()
    assert "a warning" in console_stream.getvalue()


def test_log_file_can_be_less_verbose_than_the_console(
    preserve_logging_state: None, tmp_path: Path
) -> None:
    """A file at ERROR keeps out the INFO records the console shows."""
    configure_logging(level=logging.INFO)
    console_stream = io.StringIO()
    console = _console_handler()
    assert isinstance(console, logging.StreamHandler)
    console.setStream(console_stream)
    log_path = tmp_path / "errors.log"

    handler = add_log_file(log_path, logging.ERROR)
    test_logger = logging.getLogger("test_log_file")
    test_logger.info("progress")
    test_logger.error("failure")
    handler.flush()

    file_text = log_path.read_text(encoding="utf-8")
    assert "progress" not in file_text
    assert "ERROR - failure" in file_text
    assert "progress" in console_stream.getvalue()


def test_log_file_appends_and_replaces_the_previous_file(
    preserve_logging_state: None, tmp_path: Path
) -> None:
    """An existing log file is appended to, and a second call switches files."""
    configure_logging(level=logging.WARNING)
    first = tmp_path / "first.log"
    first.write_text("earlier run\n", encoding="utf-8")
    second = tmp_path / "second.log"
    test_logger = logging.getLogger("test_log_file")

    add_log_file(first, logging.INFO)
    test_logger.info("to first")
    add_log_file(second, logging.INFO)
    test_logger.info("to second")
    for handler in logging.getLogger().handlers:
        handler.flush()

    first_text = first.read_text(encoding="utf-8")
    assert first_text.startswith("earlier run\n")
    assert "to first" in first_text
    assert "to second" not in first_text
    assert "to second" in second.read_text(encoding="utf-8")
    file_handlers = [h for h in logging.getLogger().handlers if isinstance(h, logging.FileHandler)]
    assert len(file_handlers) == 1


def test_set_console_log_level_keeps_the_file_level(
    preserve_logging_state: None, tmp_path: Path
) -> None:
    """Raising the console level later does not stop DEBUG reaching the file."""
    configure_logging(level=logging.DEBUG)
    handler = add_log_file(tmp_path / "run.log", logging.DEBUG)

    set_console_log_level(logging.WARNING)

    assert _console_handler().level == logging.WARNING
    assert handler.level == logging.DEBUG
    assert logging.getLogger().level == logging.DEBUG


def test_set_console_log_level_without_a_file_sets_the_root_level(
    preserve_logging_state: None,
) -> None:
    """With only the console, the root logger follows the console level."""
    configure_logging(level=logging.WARNING)

    set_console_log_level(logging.INFO)

    assert logging.getLogger().level == logging.INFO
    assert _console_handler().level == logging.INFO


def test_set_console_log_level_without_our_console_handler(
    preserve_logging_state: None,
) -> None:
    """If configure_logging's handler was replaced, the root level is set directly."""
    root = configure_logging(level=logging.WARNING)
    root.handlers = [logging.StreamHandler(io.StringIO())]

    set_console_log_level(logging.DEBUG)

    assert root.level == logging.DEBUG


def test_set_console_log_level_without_our_console_handler_keeps_the_file(
    preserve_logging_state: None, tmp_path: Path
) -> None:
    """With the console handler replaced, a quieter console still lets DEBUG reach the file."""
    root = configure_logging(level=logging.WARNING)
    file_handler = add_log_file(tmp_path / "run.log", logging.DEBUG)
    root.handlers = [logging.StreamHandler(io.StringIO()), file_handler]

    set_console_log_level(logging.ERROR)

    assert root.level == logging.DEBUG


def test_notset_handler_level_passes_everything(preserve_logging_state: None) -> None:
    """A console set to NOTSET accepts every record, so the root must pass them all."""
    root = configure_logging(level=logging.WARNING)

    set_console_log_level(logging.NOTSET)

    assert root.level == logging.NOTSET
    assert root.isEnabledFor(logging.DEBUG)


def test_remove_log_file_detaches_and_closes_it(
    preserve_logging_state: None, tmp_path: Path
) -> None:
    """Removing the file restores the console's level on the root and closes the file."""
    root = configure_logging(level=logging.WARNING)
    handler = add_log_file(tmp_path / "run.log", logging.DEBUG)
    assert root.level == logging.DEBUG

    remove_log_file(handler)
    remove_log_file(handler)  # a second call does nothing

    assert handler not in root.handlers
    assert root.level == logging.WARNING
    assert isinstance(handler, logging.FileHandler)
    assert handler.stream is None


@pytest.mark.parametrize(
    ("file_level", "root_with_file"),
    [(logging.DEBUG, logging.DEBUG), (logging.ERROR, logging.INFO)],
    ids=["verbose-file", "quiet-file"],
)
def test_replaced_console_keeps_its_level_as_log_files_come_and_go(
    preserve_logging_state: None, tmp_path: Path, file_level: int, root_with_file: int
) -> None:
    """The console level asked for after the handler was replaced outlasts a log file.

    A quieter file no longer hides the console's INFO records, and removing a file puts
    the root back at the console level rather than leaving it at the file's.
    """
    root = configure_logging(level=logging.WARNING)
    root.handlers = [logging.StreamHandler(io.StringIO())]
    set_console_log_level(logging.INFO)

    handler = add_log_file(tmp_path / "run.log", file_level)
    assert root.level == root_with_file

    remove_log_file(handler)
    assert root.level == logging.INFO


def test_configure_logging_forgets_the_replaced_console_level(
    preserve_logging_state: None, tmp_path: Path
) -> None:
    """Once configure_logging installs its console handler again, that handler's level rules."""
    root = configure_logging(level=logging.WARNING)
    root.handlers = [logging.StreamHandler(io.StringIO())]
    set_console_log_level(logging.DEBUG)

    configure_logging(level=logging.WARNING)
    remove_log_file(add_log_file(tmp_path / "run.log", logging.ERROR))

    assert root.level == logging.WARNING


def test_log_file_writes_each_record_in_one_write(
    preserve_logging_state: None, tmp_path: Path
) -> None:
    """A record longer than any write buffer reaches the file in a single write.

    Task processes append to the same file, and a record written in pieces could have
    another process's line land in the middle of it.
    """
    configure_logging(level=logging.WARNING)
    log_path = tmp_path / "run.log"
    handler = add_log_file(log_path, logging.DEBUG)
    long_message = "x" * 100_000
    real_write = os.write
    writes: list[int] = []

    def counting_write(fd: int, data: bytes) -> int:
        writes.append(len(data))
        return real_write(fd, data)

    with patch("cloud_tasks.common.logging_config.os.write", side_effect=counting_write):
        logging.getLogger("test_log_file").debug(long_message)
    remove_log_file(handler)

    assert len(writes) == 1
    assert log_path.read_text(encoding="utf-8").endswith(f"DEBUG - {long_message}\n")


def test_log_file_reports_a_short_write(preserve_logging_state: None, tmp_path: Path) -> None:
    """A record only partly written, as on a full disk, is reported as a logging error."""
    configure_logging(level=logging.WARNING)
    handler = add_log_file(tmp_path / "run.log", logging.DEBUG)

    with (
        patch("cloud_tasks.common.logging_config.os.write", return_value=3),
        patch.object(handler, "handleError") as handle_error,
    ):
        logging.getLogger("test_log_file").debug("a record longer than three bytes")
    remove_log_file(handler)

    handle_error.assert_called_once()
    assert handle_error.call_args.args[0].getMessage() == "a record longer than three bytes"
