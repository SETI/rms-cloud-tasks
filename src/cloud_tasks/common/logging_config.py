"""
Custom logging configuration with proper microsecond support.
"""

import datetime
import logging
import os
import textwrap

try:
    from typing import override
except ImportError:  # pragma: no cover
    from typing_extensions import override


class MicrosecondFormatter(logging.Formatter):
    """
    A custom formatter that correctly handles microseconds in log timestamps.
    The standard logging.Formatter doesn't properly support %f in datefmt.
    """

    @override
    def formatTime(  # noqa: N802
        self, record: logging.LogRecord, datefmt: str | None = None
    ) -> str:
        """
        Format the record's timestamp; supports microseconds in datefmt.

        When datefmt is None, the default format "%Y-%m-%d %H:%M:%S" is used
        (no fractional seconds). When datefmt contains ".%f", the formatted
        microseconds are truncated to the first 3 digits (millisecond precision),
        and any characters in the format string after ".%f" are ignored/discarded
        in the output.

        Parameters:
            record: The log record (logging.LogRecord) whose timestamp to format.
            datefmt: Optional strftime-style format string. If None, defaults to
                "%Y-%m-%d %H:%M:%S". If it contains ".%f", output uses millisecond
                precision and suffix characters after ".%f" are not included.

        Returns:
            str: The formatted timestamp. Example: datefmt None yields
            "2025-02-01 12:34:56"; datefmt "%Y-%m-%d %H:%M:%S.%f" yields
            "2025-02-01 12:34:56.123"; datefmt "%Y-%m-%d %H:%M:%S.%fZ" yields
            "2025-02-01 12:34:56.123" (suffix "Z" discarded).
        """
        ct = datetime.datetime.fromtimestamp(record.created)
        if datefmt is None:
            datefmt = "%Y-%m-%d %H:%M:%S"
        s = ct.strftime(datefmt)
        # Always truncate to 3 digits (millisecond precision) even when datefmt is provided
        if ".%f" in datefmt:
            # Find the position of microseconds in the formatted string
            parts = datefmt.split(".%f")
            if len(parts) > 1:
                # Get the length of the part before .%f
                prefix_len = len(ct.strftime(parts[0]))
                # Truncate the string to include only the first 3 digits of microseconds
                s = s[: prefix_len + 4]  # +4 accounts for the dot and 3 digits
        return s


#: Format of every log line, on the console and in a log file.
LOG_FORMAT = "%(asctime)s %(levelname)s - %(message)s"
#: Timestamp format; MicrosecondFormatter shortens ".%f" to milliseconds.
LOG_DATE_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
#: Level names accepted for a log file's level, most verbose first.
LOG_LEVEL_NAMES = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")

# Names of the handlers this module installs on the root logger, so that they can be
# found again to change their levels or replace them.
_CONSOLE_HANDLER_NAME = "rms_cloud_tasks_console"
_FILE_HANDLER_NAME = "rms_cloud_tasks_file"

# The console level set_console_log_level was last asked for when configure_logging's
# console handler had been replaced, so that the root logger keeps passing what the
# console wants however log files come and go; None if it hasn't been asked
_console_level_without_handler: int | None = None


class _AppendingFileHandler(logging.FileHandler):
    """A file handler that appends each record to the file in a single write.

    The worker and its task processes all append to the same log file. A buffered write
    of a long record, such as one with a traceback, can reach the file in pieces, and
    another process's line can land between them. A single write to a file opened for
    appending keeps the record whole on POSIX systems; Windows makes no such promise
    for writes from different processes.
    """

    def emit(self, record: logging.LogRecord) -> None:
        try:
            data = (self.format(record) + self.terminator).encode(
                self.encoding or "utf-8", errors="backslashreplace"
            )
            if self.stream is None:
                self.stream = self._open()
            written = os.write(self.stream.fileno(), data)
            if written < len(data):
                # A full disk, for example; writing the rest separately would let
                # another process's line in, so the record is reported as failed
                raise OSError(f"Only {written} of {len(data)} bytes were written")
        except Exception:
            self.handleError(record)


def _find_handler(name: str) -> logging.Handler | None:
    """Return the root logger's handler with the given name, or None."""
    for handler in logging.getLogger().handlers:
        if handler.get_name() == name:
            return handler
    return None


def _update_root_level() -> None:
    """Set the root logger to the most verbose level any of our handlers wants.

    Each handler filters to its own level, but a record the root logger drops never
    reaches any handler, so the root must pass everything the most verbose one needs.
    A handler at NOTSET accepts every record, so it counts as the most verbose level.
    If configure_logging's console handler has been replaced, the console level last
    given to set_console_log_level stands in for it.
    """
    levels = []
    console_handler = _find_handler(_CONSOLE_HANDLER_NAME)
    if console_handler is not None:
        levels.append(console_handler.level)
    elif _console_level_without_handler is not None:
        levels.append(_console_level_without_handler)
    file_handler = _find_handler(_FILE_HANDLER_NAME)
    if file_handler is not None:
        levels.append(file_handler.level)
    if levels:
        logging.getLogger().setLevel(min(levels))


def configure_logging(
    level: int = logging.INFO,
    libraries_level: int = logging.CRITICAL,
) -> logging.Logger:
    """
    Configure logging with proper microsecond support.

    Logging goes to the console. Use add_log_file() to also write it to a file, and
    set_console_log_level() to change what the console shows.

    Parameters:
        level: Logging level for the console (default: INFO).
        libraries_level: Logging level for libraries (default: CRITICAL).

    Returns:
        The root logger.
    """

    logging.getLogger("asyncio").setLevel(libraries_level)
    logging.getLogger("urllib3").setLevel(libraries_level)

    # AWS
    logging.getLogger("boto").setLevel(libraries_level)
    logging.getLogger("boto3").setLevel(libraries_level)
    logging.getLogger("boto3.resources").setLevel(libraries_level)
    logging.getLogger("botocore").setLevel(libraries_level)

    # GCP
    logging.getLogger("google").setLevel(libraries_level)
    logging.getLogger("google.auth").setLevel(libraries_level)
    logging.getLogger("google.cloud").setLevel(libraries_level)
    logging.getLogger("google.cloud.pubsub").setLevel(libraries_level)

    # Azure
    logging.getLogger("azure").setLevel(libraries_level)
    logging.getLogger("azure.servicebus").setLevel(libraries_level)

    formatter = MicrosecondFormatter(fmt=LOG_FORMAT, datefmt=LOG_DATE_FORMAT)

    # The console handler added below governs the console again
    global _console_level_without_handler
    _console_level_without_handler = None

    # Configure the root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(level)

    # Clear existing handlers to avoid duplicates if called multiple times
    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)
        if handler.get_name() == _FILE_HANDLER_NAME:
            handler.close()

    # Add a console handler with the custom formatter
    console_handler = logging.StreamHandler()
    console_handler.set_name(_CONSOLE_HANDLER_NAME)
    console_handler.setFormatter(formatter)
    console_handler.setLevel(level)
    root_logger.addHandler(console_handler)

    return root_logger


def set_console_log_level(level: int) -> None:
    """Change the level of the console output, leaving any log file's level alone.

    If configure_logging's console handler has been replaced, the root logger is kept at
    this level, or lower if a log file needs more, from now on. A replacement handler
    that sets no level of its own then also shows what a more verbose log file needs;
    give it a level to keep the two apart.

    Parameters:
        level: The new console logging level.
    """
    global _console_level_without_handler
    handler = _find_handler(_CONSOLE_HANDLER_NAME)
    if handler is None:
        _console_level_without_handler = level
    else:
        handler.setLevel(level)
    _update_root_level()


def add_log_file(path: str | os.PathLike[str], level: int = logging.DEBUG) -> logging.Handler:
    """Also write log output to a file, at its own level.

    The file is appended to, so a resumed run adds to the log of the run it resumes.
    Calling this again replaces the previous log file.

    Parameters:
        path: The file to write to. Its directory must already exist.
        level: The logging level for the file (default: DEBUG), independent of the
            console's level.

    Returns:
        The file handler that was added.

    Raises:
        OSError: If the file cannot be opened for appending.
    """
    root_logger = logging.getLogger()
    old_handler = _find_handler(_FILE_HANDLER_NAME)
    if old_handler is not None:
        root_logger.removeHandler(old_handler)
        old_handler.close()

    file_handler = _AppendingFileHandler(path, mode="a", encoding="utf-8")
    file_handler.set_name(_FILE_HANDLER_NAME)
    file_handler.setFormatter(MicrosecondFormatter(fmt=LOG_FORMAT, datefmt=LOG_DATE_FORMAT))
    file_handler.setLevel(level)
    root_logger.addHandler(file_handler)
    _update_root_level()
    return file_handler


def remove_log_file(handler: logging.Handler) -> None:
    """Stop writing to a log file added by add_log_file, and close it.

    Parameters:
        handler: The handler add_log_file returned. Nothing is done if it has already
            been removed.
    """
    root_logger = logging.getLogger()
    if handler in root_logger.handlers:
        root_logger.removeHandler(handler)
        handler.close()
        _update_root_level()


#: Width to wrap logged prose to. Log lines already carry a timestamp and a level, so this
#: leaves the whole line inside a wide terminal without making short messages look ragged.
LOG_TEXT_WIDTH = 88


def wrap_log_text(text: str, width: int = LOG_TEXT_WIDTH, indent: str = "") -> list[str]:
    """Wrap a block of text into lines short enough to log one at a time.

    Paragraphs are separated by newlines. A paragraph that is already laid out - one that
    starts with whitespace, such as a table or a list of options - is passed through
    untouched, since re-wrapping it would take it apart.

    Parameters:
        text: The text to wrap; newlines separate paragraphs
        width: Maximum length of a returned line, before `indent` is added
        indent: Prefix for every line of a wrapped paragraph after the first, so that
            continuations are visibly continuations

    Returns:
        list[str]: The lines to log, in order. Never empty for non-empty input.
    """
    lines: list[str] = []
    for paragraph in text.split("\n"):
        if paragraph[:1].isspace():
            lines.append(paragraph)
            continue
        wrapped = textwrap.wrap(paragraph, width=width, subsequent_indent=indent)
        lines.extend(wrapped or [""])
    return lines
