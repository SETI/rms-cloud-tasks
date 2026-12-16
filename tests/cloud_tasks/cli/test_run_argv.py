"""Tests for cloud_tasks.cli: run_argv, build_parser, dump_tasks_by_status, log_task_stats, print_final_report."""

import datetime
import logging
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from cloud_tasks.cli import (
    _read_reply,
    build_parser,
    dump_tasks_by_status,
    estimate_time_remaining,
    format_duration,
    log_task_stats,
    print_final_report,
    run_argv,
)
from cloud_tasks.common.config import Config, GCPConfig, RunConfig
from cloud_tasks.common.task_db import TaskDatabase
from cloud_tasks.common.time_utils import utc_now
from cloud_tasks.instance_manager.instance_manager import NoInstanceTypeError


def test_build_parser_returns_parser() -> None:
    """build_parser returns an ArgumentParser with subparsers and expected options.

    Parameters:
        None.

    Returns:
        None. Asserts parser is not None and parses show_queue with config/provider.
    """
    parser = build_parser()
    assert parser is not None
    args = parser.parse_args(["show_queue", "--config", "/nonexistent", "--provider", "gcp"])
    assert args.command == "show_queue"
    assert args.config == "/nonexistent"
    assert args.func is not None


def test_run_argv_help_exits_zero() -> None:
    """run_argv with --help exits with code 0.

    Returns:
        None. Asserts exit code is 0.
    """
    code = run_argv(["--help"])
    assert code == 0


def test_run_argv_no_args_exits_nonzero() -> None:
    """run_argv with no arguments returns non-zero (parse error).

    Returns:
        None. Asserts exit code is 2.
    """
    code = run_argv([])
    assert code == 2


def test_run_argv_invalid_config_exits_one(tmp_path: Path) -> None:
    """run_argv with invalid or missing config file returns exit code 1.

    Parameters:
        tmp_path: Pytest fixture providing a temporary directory.

    Returns:
        None. Asserts exit code is 1 when config file is missing.
    """
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    # Missing --config with a subcommand that requires it: use invalid path so load fails
    code = run_argv(
        ["show_queue", "--config", str(tmp_path / "nonexistent.yaml"), "--provider", "gcp"]
    )
    assert code == 1


def test_run_argv_show_queue_success(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """show_queue with mocked create_queue returns 0 and prints queue depth.

    Parameters:
        tmp_path: Pytest fixture providing a temporary directory.
        capsys: Pytest fixture capturing stdout/stderr.

    Returns:
        None. Asserts exit code 0 and output contains queue depth (42) and 'queue'.
    """
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_queue = AsyncMock()
    mock_queue.get_queue_depth = AsyncMock(return_value=42)
    mock_queue.receive_tasks = AsyncMock(return_value=[])

    with patch("cloud_tasks.cli.create_queue", new_callable=AsyncMock, return_value=mock_queue):
        code = run_argv(["show_queue", "--config", str(config_path), "--provider", "gcp"])
    assert code == 0
    out = capsys.readouterr().out
    assert "42" in out
    assert "queue" in out.lower()


def test_run_argv_show_queue_detail_success(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """show_queue --detail with mocked queue and one message.

    Parameters:
        tmp_path: Path – temporary directory fixture.
        capsys: pytest.CaptureFixture[str] – captures stdout/stderr.

    Returns:
        None.
    """
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_queue = AsyncMock()
    mock_queue.get_queue_depth = AsyncMock(return_value=1)
    mock_queue.receive_tasks = AsyncMock(
        return_value=[{"ack_id": "a1", "task_id": "task-1", "data": {}}]
    )
    mock_queue.retry_task = AsyncMock()

    with patch("cloud_tasks.cli.create_queue", new_callable=AsyncMock, return_value=mock_queue):
        code = run_argv(
            ["show_queue", "--config", str(config_path), "--provider", "gcp", "--detail"]
        )
    assert code == 0
    out = capsys.readouterr().out
    assert "1" in out
    mock_queue.retry_task.assert_called_once()


def test_run_argv_status_success(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """status with mocked InstanceOrchestrator returns 0.

    Parameters:
        tmp_path: Path – temporary directory fixture.
        capsys: pytest.CaptureFixture[str] – captures stdout/stderr.

    Returns:
        None.
    """
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_orch = AsyncMock()
    mock_orch.get_job_instances = AsyncMock(
        return_value=(2, 4, 0.5, "2 instances, 4 vCPUs, $0.50/hr")
    )
    mock_orch.get_queue_depth = AsyncMock(return_value=10)

    with patch("cloud_tasks.cli.InstanceOrchestrator", return_value=mock_orch):
        mock_orch.initialize = AsyncMock()
        code = run_argv(["status", "--config", str(config_path), "--provider", "gcp"])
    assert code == 0
    out = capsys.readouterr().out
    assert re.search(r"\b2\s+instances\b", out, re.IGNORECASE), (
        f"Expected '2 instances' (or similar) in output, got: {out!r}"
    )
    assert re.search(r"queue\s+depth\s*:\s*10", out, re.IGNORECASE), (
        f"Expected 'Queue depth: 10' (or similar) in output, got: {out!r}"
    )


def test_run_argv_list_regions_success(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """list_regions with mocked create_instance_manager returns 0."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.get_available_regions = AsyncMock(
        return_value={
            "us-central1": {
                "name": "us-central1",
                "description": "Iowa",
                "zones": ["us-central1-a"],
            }
        }
    )

    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(["list_regions", "--config", str(config_path), "--provider", "gcp"])
    assert code == 0
    out = capsys.readouterr().out
    assert "us-central1" in out


def test_run_argv_list_images_success(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """list_images with mocked create_instance_manager returns 0."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.list_available_images = AsyncMock(
        return_value=[{"name": "img-1", "family": "debian", "source": "google"}]
    )

    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(["list_images", "--config", str(config_path), "--provider", "gcp"])
    assert code == 0
    out = capsys.readouterr().out
    assert "img-1" in out
    assert "debian" in out


def test_run_argv_list_instance_types_success(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """list_instance_types with mocked create_instance_manager returns 0."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    instances = {"n1-standard-1": {"name": "n1-standard-1", "vcpu": 1, "mem_gb": 3.75}}
    # pricing_data: {zone: {instance_name: {boot_disk_type: price_info}}}; CLI expects many keys per price_info
    price_info = {
        "name": "n1-standard-1",
        "vcpu": 1,
        "mem_gb": 3.75,
        "zone": "us-central1-a",
        "architecture": "x86_64",
        "local_ssd_gb": 0.0,
        "boot_disk_gb": 10.0,
        "boot_disk_type": "pd-standard",
        "per_cpu_price": 0.01,
        "mem_per_gb_price": 0.001,
        "total_price": 0.05,
        "total_price_per_cpu": 0.05,
        "local_ssd_per_gb_price": 0.0,
        "boot_disk_per_gb_price": 0.0001,
        "boot_disk_iops_price": 0.0,
        "boot_disk_throughput_price": 0.0,
        "cpu_rank": 1,
        "cpu_family": "Intel",
        "description": "Test type",
    }
    pricing_data = {"us-central1-a": {"n1-standard-1": {"pd-standard": price_info}}}
    mock_im = AsyncMock()
    mock_im.get_available_instance_types = AsyncMock(return_value=instances)
    mock_im.get_instance_pricing = AsyncMock(return_value=pricing_data)

    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(["list_instance_types", "--config", str(config_path), "--provider", "gcp"])
    assert code == 0
    out = capsys.readouterr().out
    assert "n1-standard-1" in out


def test_run_argv_list_instance_types_explains_when_nothing_matches(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """With no matching type, list_instance_types explains which constraints ruled them out."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    offered = {"n2-standard-4": {"name": "n2-standard-4", "vcpu": 4}}
    mock_im = MagicMock()
    mock_im.get_available_instance_types = AsyncMock(
        side_effect=lambda constraints=None: {} if constraints else offered
    )
    mock_im.describe_rejected_instance_types = MagicMock(
        return_value=["n2-standard-4: min_cpu needs >= 8, has 4"]
    )
    mock_im.explain_no_instance_types = AsyncMock(
        return_value=["No instance type meets the requirements.", "  min_cpu: needs >= 8"]
    )

    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(
            [
                "list_instance_types",
                "--config",
                str(config_path),
                "--provider",
                "gcp",
                "--min-cpu",
                "8",
                "--explain",
            ]
        )

    assert code == 0
    out = capsys.readouterr().out
    # The explanation already lists each type's reasons, so --explain adds nothing
    assert "ruled out by the constraints:" not in out
    mock_im.describe_rejected_instance_types.assert_not_called()
    assert "No instance types found\nNo instance type meets the requirements.\n  min_cpu" in out


def test_run_argv_list_instance_types_explain_shows_why_the_rest_were_ruled_out(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """With some types matching, --explain lists the ones ruled out before the table."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = MagicMock()
    matched = {"n2-standard-8": {"name": "n2-standard-8", "vcpu": 8}}
    offered = {"n2-standard-4": {"name": "n2-standard-4", "vcpu": 4}, **matched}
    mock_im.get_available_instance_types = AsyncMock(
        side_effect=lambda constraints=None: matched if constraints else offered
    )
    mock_im.describe_rejected_instance_types = MagicMock(
        return_value=["n2-standard-4: min_cpu needs >= 8, has 4"]
    )
    mock_im.get_instance_pricing = AsyncMock(return_value={})

    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        run_argv(
            [
                "list_instance_types",
                "--config",
                str(config_path),
                "--provider",
                "gcp",
                "--min-cpu",
                "8",
                "--explain",
            ]
        )

    out = capsys.readouterr().out
    assert "1 of the 2 instance types offered are ruled out by the constraints:" in out
    assert "  n2-standard-4: min_cpu needs >= 8, has 4" in out


def test_run_argv_list_running_instances_success(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """list_running_instances with mocked create_instance_manager returns 0."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.list_running_instances = AsyncMock(return_value=[])

    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(
            ["list_running_instances", "--config", str(config_path), "--provider", "gcp"]
        )
    assert code == 0


def test_run_argv_purge_queue_abort(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """purge_queue without --force prompts; user cancels so returns 0."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_queue = AsyncMock()
    mock_queue.get_queue_depth = AsyncMock(return_value=1)
    mock_queue.purge_queue = AsyncMock()

    with patch("cloud_tasks.cli.create_queue", new_callable=AsyncMock, return_value=mock_queue):
        with patch("builtins.input", return_value="n"):
            code = run_argv(["purge_queue", "--config", str(config_path), "--provider", "gcp"])
    # User typed 'n' so confirm != 'EMPTY test-job', operation cancelled, returns 0
    assert code == 0


def test_run_argv_purge_queue_force_success(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """purge_queue --force with mocked queues returns 0."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_task_queue = AsyncMock()
    mock_task_queue.get_queue_depth = AsyncMock(return_value=0)
    mock_task_queue.purge_queue = AsyncMock()
    mock_event_queue = AsyncMock()
    mock_event_queue.get_queue_depth = AsyncMock(return_value=0)
    mock_event_queue.purge_queue = AsyncMock()

    async def create_queue_side_effect(config, queue_name=None):
        if queue_name and "event" in queue_name.lower():
            return mock_event_queue
        return mock_task_queue

    with patch(
        "cloud_tasks.cli.create_queue", new_callable=AsyncMock, side_effect=create_queue_side_effect
    ):
        code = run_argv(
            ["purge_queue", "--config", str(config_path), "--provider", "gcp", "--force"]
        )
    assert code == 0
    mock_task_queue.purge_queue.assert_called_once()
    mock_event_queue.purge_queue.assert_called_once()


def test_run_argv_delete_queue_force_success(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """delete_queue --force with mocked queues returns 0."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_task_queue = AsyncMock()
    mock_task_queue.delete_queue = AsyncMock()
    mock_event_queue = AsyncMock()
    mock_event_queue.delete_queue = AsyncMock()

    async def create_queue_side_effect(config, queue_name=None):
        if queue_name and "event" in queue_name.lower():
            return mock_event_queue
        return mock_task_queue

    with patch(
        "cloud_tasks.cli.create_queue", new_callable=AsyncMock, side_effect=create_queue_side_effect
    ):
        code = run_argv(
            ["delete_queue", "--config", str(config_path), "--provider", "gcp", "--force"]
        )
    assert code == 0


def test_run_argv_stop_success(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """stop with mocked InstanceOrchestrator returns 0."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_orch = AsyncMock()
    mock_orch.job_id = "test-job"
    mock_orch.initialize = AsyncMock()
    mock_orch.stop = AsyncMock()
    mock_orch.task_queue = AsyncMock()
    mock_orch.task_queue.purge_queue = AsyncMock()

    with patch("cloud_tasks.cli.InstanceOrchestrator", return_value=mock_orch):
        code = run_argv(["stop", "--config", str(config_path), "--provider", "gcp"])
    assert code == 0
    mock_orch.stop.assert_called_once()


def test_run_argv_load_queue_no_task_file_exits_one(tmp_path: Path) -> None:
    """load_queue without --task-file and without --continue exits 1."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    code = run_argv(["load_queue", "--config", str(config_path), "--provider", "gcp"])
    assert code == 1


def test_run_argv_load_queue_continue_no_db_exits_one(tmp_path: Path) -> None:
    """load_queue --continue when db file does not exist exits 1."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    code = run_argv(
        [
            "load_queue",
            "--config",
            str(config_path),
            "--provider",
            "gcp",
            "--continue",
            "--db-file",
            str(tmp_path / "nonexistent.db"),
        ]
    )
    assert code == 1


def test_run_argv_monitor_event_queue_no_db_exits_one(tmp_path: Path) -> None:
    """monitor_event_queue when database file does not exist exits 1."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    code = run_argv(
        [
            "monitor_event_queue",
            "--config",
            str(config_path),
            "--provider",
            "gcp",
            "--db-file",
            str(tmp_path / "nonexistent.db"),
        ]
    )
    assert code == 1


def test_run_argv_run_dry_run(tmp_path: Path) -> None:
    """run --dry-run skips queue load and returns 0."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    task_file = tmp_path / "tasks.json"
    task_file.write_text('[{"task_id": "t1", "data": {}}]')
    code = run_argv(
        [
            "run",
            "--config",
            str(config_path),
            "--provider",
            "gcp",
            "--task-file",
            str(task_file),
            "--dry-run",
        ]
    )
    assert code == 0


def test_run_argv_run_no_task_file_exits_one(tmp_path: Path) -> None:
    """run without --task-file and without --continue exits 1."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    code = run_argv(["run", "--config", str(config_path), "--provider", "gcp"])
    assert code == 1


# --- show_queue error and edge paths ---


def test_run_argv_run_reports_no_instance_type_without_a_traceback(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A configuration that selects no instance type is one clear error, not two tracebacks."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    task_file = tmp_path / "tasks.json"
    task_file.write_text('[{"task_id": "t1", "data": {}}]')
    orchestrator = MagicMock()
    orchestrator.start = AsyncMock(
        side_effect=NoInstanceTypeError("No instance type meets requirements")
    )
    orchestrator.is_running = False
    orchestrator.keepalive_abort_reason = None
    event_monitor = MagicMock()
    event_monitor.start = AsyncMock()

    with (
        patch(
            "cloud_tasks.cli.load_queue_common",
            new_callable=AsyncMock,
            return_value=(MagicMock(), AsyncMock(), AsyncMock(), 1),
        ),
        patch("cloud_tasks.cli.InstanceOrchestrator", return_value=orchestrator),
        patch("cloud_tasks.cli.EventMonitor", return_value=event_monitor),
        patch("cloud_tasks.cli.run_event_monitoring_loop", new_callable=AsyncMock),
        caplog.at_level(logging.INFO),
    ):
        code = run_argv(
            [
                "run",
                "--config",
                str(config_path),
                "--provider",
                "gcp",
                "--task-file",
                str(task_file),
            ]
        )

    assert code == 1
    fatal = [r for r in caplog.records if r.getMessage().startswith("Cannot run the job:")]
    assert len(fatal) == 1
    assert fatal[0].getMessage() == "Cannot run the job: No instance type meets requirements"
    assert fatal[0].exc_info is None
    assert not [r for r in caplog.records if r.exc_info is not None]


def test_run_argv_show_queue_create_queue_raises_exits_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """show_queue when create_queue raises exits 1."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    with patch(
        "cloud_tasks.cli.create_queue",
        new_callable=AsyncMock,
        side_effect=RuntimeError("connection failed"),
    ):
        code = run_argv(["show_queue", "--config", str(config_path), "--provider", "gcp"])
    assert code == 1
    out = capsys.readouterr()
    assert "connection failed" in out.out


def test_run_argv_show_queue_get_queue_depth_raises_exits_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """show_queue when get_queue_depth raises exits 1."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_queue = AsyncMock()
    mock_queue.get_queue_depth = AsyncMock(side_effect=RuntimeError("permission denied"))
    with patch("cloud_tasks.cli.create_queue", new_callable=AsyncMock, return_value=mock_queue):
        code = run_argv(["show_queue", "--config", str(config_path), "--provider", "gcp"])
    assert code == 1
    out = capsys.readouterr()
    assert "Error retrieving queue depth" in out.out
    assert re.search(r"permission\s+denied", out.out, re.IGNORECASE), (
        f"Expected permission-denied error in output, got: {out.out!r}"
    )


def test_run_argv_show_queue_depth_none_exits_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """show_queue when get_queue_depth returns None exits 1."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_queue = AsyncMock()
    mock_queue.get_queue_depth = AsyncMock(return_value=None)
    with patch("cloud_tasks.cli.create_queue", new_callable=AsyncMock, return_value=mock_queue):
        code = run_argv(["show_queue", "--config", str(config_path), "--provider", "gcp"])
    assert code == 1
    out = capsys.readouterr().out
    assert "Failed to get queue depth" in out


def test_run_argv_show_queue_empty_queue(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """show_queue when queue depth is 0 prints empty message."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_queue = AsyncMock()
    mock_queue.get_queue_depth = AsyncMock(return_value=0)
    with patch("cloud_tasks.cli.create_queue", new_callable=AsyncMock, return_value=mock_queue):
        code = run_argv(["show_queue", "--config", str(config_path), "--provider", "gcp"])
    assert code == 0
    out = capsys.readouterr().out
    assert "Queue depth: 0" in out
    assert "empty" in out.lower() or "No messages" in out


def test_run_argv_show_queue_detail_empty_messages(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """show_queue --detail when receive_tasks returns empty prints fallback message."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_queue = AsyncMock()
    mock_queue.get_queue_depth = AsyncMock(return_value=1)
    mock_queue.receive_tasks = AsyncMock(return_value=[])
    with patch("cloud_tasks.cli.create_queue", new_callable=AsyncMock, return_value=mock_queue):
        code = run_argv(
            ["show_queue", "--config", str(config_path), "--provider", "gcp", "--detail"]
        )
    assert code == 0
    out = capsys.readouterr().out
    assert "Could not retrieve" in out


def test_run_argv_show_queue_detail_receipt_handle_aws(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """show_queue --detail with message containing receipt_handle (AWS-style) prints it."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_queue = AsyncMock()
    mock_queue.get_queue_depth = AsyncMock(return_value=1)
    mock_queue.receive_tasks = AsyncMock(
        return_value=[
            {
                "ack_id": "a1",
                "receipt_handle": "x" * 60,
                "task_id": "t1",
                "data": {"k": "v"},
            }
        ]
    )
    mock_queue.retry_task = AsyncMock()
    with patch("cloud_tasks.cli.create_queue", new_callable=AsyncMock, return_value=mock_queue):
        code = run_argv(
            ["show_queue", "--config", str(config_path), "--provider", "gcp", "--detail"]
        )
    assert code == 0
    out = capsys.readouterr().out
    assert "Receipt Handle" in out or "..." in out


def test_run_argv_show_queue_detail_lock_token_azure(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """show_queue --detail with message containing lock_token (Azure-style) and ack_id for retry."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_queue = AsyncMock()
    mock_queue.get_queue_depth = AsyncMock(return_value=1)
    mock_queue.receive_tasks = AsyncMock(
        return_value=[
            {
                "ack_id": "a1",
                "lock_token": "lock-" + "x" * 60,
                "task_id": "t1",
                "data": {"k": "v"},
            }
        ]
    )
    mock_queue.retry_task = AsyncMock()
    with patch("cloud_tasks.cli.create_queue", new_callable=AsyncMock, return_value=mock_queue):
        code = run_argv(
            ["show_queue", "--config", str(config_path), "--provider", "gcp", "--detail"]
        )
    assert code == 0
    out = capsys.readouterr().out
    assert "Task ID" in out
    assert "t1" in out
    assert "Data:" in out


def test_run_argv_show_queue_detail_data_not_dict(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """show_queue --detail with message data not a dict still prints (non-dict branch)."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_queue = AsyncMock()
    mock_queue.get_queue_depth = AsyncMock(return_value=1)
    mock_queue.receive_tasks = AsyncMock(
        return_value=[{"ack_id": "a1", "task_id": "t1", "data": "raw string"}]
    )
    mock_queue.retry_task = AsyncMock()
    with patch("cloud_tasks.cli.create_queue", new_callable=AsyncMock, return_value=mock_queue):
        code = run_argv(
            ["show_queue", "--config", str(config_path), "--provider", "gcp", "--detail"]
        )
    assert code == 0
    out = capsys.readouterr().out
    assert "Data:" in out or "raw" in out


# --- list_running_instances extra paths ---


def test_run_argv_list_running_instances_with_instances_table(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """list_running_instances with instances returned prints table."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.list_running_instances = AsyncMock(
        return_value=[
            {
                "id": "i-1",
                "type": "n1-standard-1",
                "state": "running",
                "zone": "us-central1-a",
                "creation_time": "2024-01-01",
                "job_id": "test-job",
            }
        ]
    )
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(
            ["list_running_instances", "--config", str(config_path), "--provider", "gcp"]
        )
    assert code == 0
    out = capsys.readouterr().out
    assert "i-1" in out
    assert "n1-standard-1" in out
    assert "Summary" in out
    assert "1 total" in out


def test_run_argv_list_running_instances_with_job_id(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """list_running_instances --job-id prints job filter message."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.list_running_instances = AsyncMock(return_value=[])
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(
            [
                "list_running_instances",
                "--config",
                str(config_path),
                "--provider",
                "gcp",
                "--job-id",
                "my-job",
            ]
        )
    assert code == 0
    out = capsys.readouterr().out
    assert "my-job" in out
    assert "No instances found" in out


def test_run_argv_list_running_instances_invalid_sort_exits_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """list_running_instances with invalid --sort-by exits 1."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.list_running_instances = AsyncMock(
        return_value=[
            {
                "id": "i-1",
                "type": "t",
                "state": "running",
                "zone": "z",
                "creation_time": "t",
                "job_id": "j",
            }
        ]
    )
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(
            [
                "list_running_instances",
                "--config",
                str(config_path),
                "--provider",
                "gcp",
                "--sort-by",
                "invalid_field",
            ]
        )
    assert code == 1
    out = capsys.readouterr().out
    assert "Invalid sort field" in out


def test_run_argv_list_running_instances_detail(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """list_running_instances --detail prints per-instance details."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.list_running_instances = AsyncMock(
        return_value=[
            {
                "id": "i-1",
                "type": "n1-standard-1",
                "state": "running",
                "zone": "us-central1-a",
                "creation_time": "2024-01-01",
                "job_id": "test-job",
                "private_ip": "10.0.0.1",
                "public_ip": "1.2.3.4",
            }
        ]
    )
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(
            [
                "list_running_instances",
                "--config",
                str(config_path),
                "--provider",
                "gcp",
                "--detail",
            ]
        )
    assert code == 0
    out = capsys.readouterr().out
    assert "Instance ID" in out
    assert "i-1" in out
    assert "10.0.0.1" in out
    assert "1.2.3.4" in out


def test_run_argv_list_running_instances_raises_exits_one(tmp_path: Path) -> None:
    """list_running_instances when create_instance_manager/list_running_instances raises exits 1."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.list_running_instances = AsyncMock(side_effect=RuntimeError("api error"))
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(
            ["list_running_instances", "--config", str(config_path), "--provider", "gcp"]
        )
    assert code == 1


# --- list_regions extra paths ---


def test_run_argv_list_regions_empty(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """list_regions when no regions returned prints No regions found."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.get_available_regions = AsyncMock(return_value={})
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(["list_regions", "--config", str(config_path), "--provider", "gcp"])
    assert code == 0
    out = capsys.readouterr().out
    assert "No regions found" in out


def test_run_argv_list_regions_with_prefix(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """list_regions --prefix prints filtered count."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.get_available_regions = AsyncMock(
        return_value={"us-central1": {"name": "us-central1", "description": "Iowa", "zones": []}}
    )
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(
            ["list_regions", "--config", str(config_path), "--provider", "gcp", "--prefix", "us-"]
        )
    assert code == 0
    out = capsys.readouterr().out
    assert "us-" in out, f"Expected region prefix (e.g. us-central1) in output, got: {out!r}"


# --- list_images extra paths ---


def test_run_argv_list_images_empty(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """list_images when no images returned prints No images found."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.list_available_images = AsyncMock(return_value=[])
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(["list_images", "--config", str(config_path), "--provider", "gcp"])
    assert code == 0
    out = capsys.readouterr().out
    assert "No images found" in out


def test_run_argv_list_images_with_filter(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """list_images --filter filters by text."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.list_available_images = AsyncMock(
        return_value=[
            {"name": "debian-11", "family": "debian", "source": "google"},
            {"name": "ubuntu-22", "family": "ubuntu", "source": "google"},
        ]
    )
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(
            ["list_images", "--config", str(config_path), "--provider", "gcp", "--filter", "debian"]
        )
    assert code == 0
    out = capsys.readouterr().out
    assert "debian" in out


def test_run_argv_list_images_invalid_sort_exits_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """list_images with invalid --sort-by exits 1."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.list_available_images = AsyncMock(
        return_value=[{"name": "img1", "family": "f", "source": "google"}]
    )
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(
            [
                "list_images",
                "--config",
                str(config_path),
                "--provider",
                "gcp",
                "--sort-by",
                "invalid_field",
            ]
        )
    assert code == 1
    out = capsys.readouterr().out
    assert "Invalid sort field" in out


def test_run_argv_list_images_with_detail(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """list_images --detail prints table with detail columns."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.list_available_images = AsyncMock(
        return_value=[
            {
                "name": "debian-11",
                "family": "debian",
                "source": "google",
                "creation_date": "2024-01-01",
            }
        ]
    )
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(
            ["list_images", "--config", str(config_path), "--provider", "gcp", "--detail"]
        )
    assert code == 0
    out = capsys.readouterr().out
    assert "debian" in out


def test_run_argv_list_regions_with_zones(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """list_regions --zones shows zones in table."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.get_available_regions = AsyncMock(
        return_value={
            "us-central1": {
                "name": "us-central1",
                "description": "Iowa",
                "zones": ["us-central1-a", "us-central1-b"],
            }
        }
    )
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(
            ["list_regions", "--config", str(config_path), "--provider", "gcp", "--zones"]
        )
    assert code == 0
    out = capsys.readouterr().out
    assert "us-central1" in out
    assert "Zones" in out or "zone" in out.lower()


# --- list_instance_types extra paths ---


def test_run_argv_list_instance_types_empty(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """list_instance_types when no instance types returned prints No instance types found."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_im = AsyncMock()
    mock_im.get_available_instance_types = AsyncMock(return_value={})
    mock_im.get_instance_pricing = AsyncMock(return_value={})
    with patch(
        "cloud_tasks.cli.create_instance_manager", new_callable=AsyncMock, return_value=mock_im
    ):
        code = run_argv(["list_instance_types", "--config", str(config_path), "--provider", "gcp"])
    assert code == 0
    out = capsys.readouterr().out
    assert "No instance types found" in out


# --- status and stop error paths ---


def test_run_argv_status_queue_depth_none(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """status when get_queue_depth returns None prints failure message."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_orch = AsyncMock()
    mock_orch.get_job_instances = AsyncMock(return_value=(0, 0, 0.0, "0 instances"))
    mock_orch.get_queue_depth = AsyncMock(return_value=None)
    with patch("cloud_tasks.cli.InstanceOrchestrator", return_value=mock_orch):
        mock_orch.initialize = AsyncMock()
        code = run_argv(["status", "--config", str(config_path), "--provider", "gcp"])
    assert code == 0
    out = capsys.readouterr().out
    assert "queue depth" in out.lower() or "not initialized" in out.lower()


def test_run_argv_status_raises_exits_one(tmp_path: Path) -> None:
    """status when orchestrator.initialize or get_job_instances raises exits 1."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    with patch("cloud_tasks.cli.InstanceOrchestrator") as mock_class:
        mock_orch = MagicMock()
        mock_orch.initialize = AsyncMock(side_effect=RuntimeError("init failed"))
        mock_class.return_value = mock_orch
        code = run_argv(["status", "--config", str(config_path), "--provider", "gcp"])
    assert code == 1


def test_run_argv_stop_with_purge_queue(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """stop --purge-queue purges queue after stopping."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    mock_orch = AsyncMock()
    mock_orch.job_id = "test-job"
    mock_orch.queue_name = "test-job"
    mock_orch.initialize = AsyncMock()
    mock_orch.stop = AsyncMock()
    mock_orch.purge_queue = AsyncMock()
    with patch("cloud_tasks.cli.InstanceOrchestrator", return_value=mock_orch):
        code = run_argv(
            ["stop", "--config", str(config_path), "--provider", "gcp", "--purge-queue"]
        )
    assert code == 0
    mock_orch.purge_queue.assert_called_once()


def test_run_argv_stop_raises_exits_one(tmp_path: Path) -> None:
    """stop when orchestrator.initialize or stop raises exits 1."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    with patch("cloud_tasks.cli.InstanceOrchestrator") as mock_class:
        mock_orch = MagicMock()
        mock_orch.initialize = AsyncMock(side_effect=RuntimeError("init failed"))
        mock_class.return_value = mock_orch
        code = run_argv(["stop", "--config", str(config_path), "--provider", "gcp"])
    assert code == 1


# --- CLI helper functions (dump_tasks_by_status, log_task_stats, print_final_report) ---


def test_dump_tasks_by_status_empty_db(tmp_path: Path) -> None:
    """dump_tasks_by_status with no tasks does not write files."""
    db_path = tmp_path / "test.db"
    task_db = TaskDatabase(str(db_path))
    dump_tasks_by_status(task_db, str(tmp_path / "out"))
    task_db.close()
    assert list(tmp_path.glob("*.json")) == []


def test_dump_tasks_by_status_writes_files(tmp_path: Path) -> None:
    """dump_tasks_by_status writes one JSON file per status."""
    db_path = tmp_path / "test.db"
    task_db = TaskDatabase(str(db_path))
    task_db.insert_task("t1", {"x": 1})
    task_db.insert_task("t2", {"x": 2})
    task_db.update_task_enqueued("t1")
    task_db.update_task_from_event(
        {
            "event_type": "task_completed",
            "task_id": "t1",
            "timestamp": "2025-01-01T12:00:00Z",
            "result": {},
        }
    )
    dump_tasks_by_status(task_db, str(tmp_path / "out"))
    task_db.close()
    completed_file = tmp_path / "out_completed.json"
    pending_file = tmp_path / "out_pending.json"
    assert completed_file.exists()
    content = completed_file.read_text()
    assert "t1" in content
    assert pending_file.exists()
    pending_content = pending_file.read_text()
    assert "t2" in pending_content


def test_log_task_stats_smoke(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """log_task_stats runs without error and logs expected output."""
    db_path = tmp_path / "test.db"
    task_db = TaskDatabase(str(db_path))
    task_db.insert_task("t1", {"x": 1})
    caplog.set_level(logging.INFO)
    caplog.clear()
    log_task_stats(task_db, header="Test summary:", include_remaining_ids=True)
    task_db.close()
    assert "Test summary:" in caplog.text
    assert "t1" in caplog.text
    assert len(caplog.records) >= 1


def test_log_task_stats_reports_peak_memory(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The summary includes the tasks' peak memory, and which task used the most."""
    task_db = TaskDatabase(str(tmp_path / "test.db"))
    for task_id, peak in [("t1", 0.5), ("t2", 1.5), ("t3", 4.0)]:
        task_db.insert_task(task_id, {})
        task_db.update_task_from_event(
            {
                "event_type": "task_completed",
                "task_id": task_id,
                "elapsed_time": 1.0,
                "result": {},
                "peak_memory_gb": peak,
            }
        )
    caplog.set_level(logging.INFO)
    caplog.clear()
    log_task_stats(task_db, header="Summary:")
    task_db.close()

    lines = [record.getMessage() for record in caplog.records]
    start = lines.index("  Peak memory statistics:")
    assert lines[start + 1 : start + 6] == [
        "    Range:  0.500 to 4.000 GB (largest: task t3)",
        "    Mean:   2.000 +/- 1.472 GB",
        "    Median: 1.500 GB",
        "    90th %: 3.500 GB",
        "    95th %: 3.750 GB",
    ]


def test_log_task_stats_omits_peak_memory_until_reported(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """With no task's peak memory known, the summary leaves the memory section out."""
    task_db = TaskDatabase(str(tmp_path / "test.db"))
    task_db.insert_task("t1", {})
    task_db.update_task_from_event(
        {"event_type": "task_completed", "task_id": "t1", "elapsed_time": 1.0, "result": {}}
    )
    caplog.set_level(logging.INFO)
    caplog.clear()
    log_task_stats(task_db, header="Summary:")
    task_db.close()

    assert "Peak memory" not in caplog.text


@pytest.mark.parametrize(
    "seconds, expected",
    [
        (0, "0s"),
        (9.4, "9s"),
        (9.6, "10s"),
        (90, "1m 30s"),
        (3600, "1h 0m 0s"),
        (7509, "2h 5m 9s"),
    ],
)
def test_format_duration(seconds: float, expected: str) -> None:
    """A duration reads in the largest units it needs and no larger."""
    assert format_duration(seconds) == expected


def test_estimate_time_remaining_divides_the_work_over_the_pool() -> None:
    """The tasks left take their mean time each, several at a time."""
    estimate = estimate_time_remaining(100, 60.0, task_slots=10)

    assert estimate is not None
    seconds, concurrency = estimate
    assert seconds == pytest.approx(600.0)
    assert concurrency == "10 task slot(s)"


def test_estimate_time_remaining_falls_back_to_what_the_job_has_managed() -> None:
    """Without a slot count, the concurrency reached so far stands in for it.

    Fifty tasks of a minute each inside ten minutes of wall clock is five at a time, so
    fifty more of them is another ten minutes.
    """
    estimate = estimate_time_remaining(50, 60.0, completed_tasks=50, elapsed_wall_time=600.0)

    assert estimate is not None
    seconds, concurrency = estimate
    assert seconds == pytest.approx(600.0)
    assert concurrency == "the 5.0 task(s) at a time it has managed so far"


def test_estimate_time_remaining_never_claims_less_than_one_task_at_a_time() -> None:
    """A job slower than one task at a time is still at least one task at a time.

    Wall-clock time a job spent not running tasks - booting its instances, waiting for a
    queue - would otherwise divide the estimate by a fraction and inflate it.
    """
    estimate = estimate_time_remaining(10, 60.0, completed_tasks=1, elapsed_wall_time=6000.0)

    assert estimate is not None
    assert estimate[0] == pytest.approx(600.0)


def test_estimate_time_remaining_prefers_the_slots_to_the_history() -> None:
    """A pool that has just been enlarged will finish faster than it has been going."""
    estimate = estimate_time_remaining(
        100, 60.0, task_slots=100, completed_tasks=10, elapsed_wall_time=600.0
    )

    assert estimate is not None
    assert estimate[0] == pytest.approx(60.0)


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"remaining_tasks": 0, "mean_task_time": 60.0}, id="nothing left to do"),
        pytest.param({"remaining_tasks": 10, "mean_task_time": None}, id="no task has finished"),
        pytest.param({"remaining_tasks": 10, "mean_task_time": 0.0}, id="no time per task"),
        pytest.param({"remaining_tasks": 10, "mean_task_time": 60.0}, id="no concurrency known"),
    ],
)
def test_estimate_time_remaining_declines_to_guess(kwargs: dict) -> None:
    """Nothing to estimate from means no estimate, rather than a made-up one."""
    assert estimate_time_remaining(**kwargs) is None


def test_estimate_time_remaining_says_nothing_about_a_pool_running_nothing() -> None:
    """A known-empty pool is a fact about the pool, not a gap in what is known.

    Zero slots is not "how many tasks run at once isn't known": it is a pool that cannot run
    the next task at all, and no arithmetic on how the job used to go says how long it will
    be down for.
    """
    assert (
        estimate_time_remaining(10, 60.0, task_slots=0, completed_tasks=50, elapsed_wall_time=600.0)
        is None
    )


def test_estimate_time_remaining_is_at_least_one_task_long() -> None:
    """Idle slots cannot divide the last task into a fraction of a task.

    One task left with 32 slots free is still a task: 31 of them have nothing to do, and the
    job waits the length of the one that is running.
    """
    estimate = estimate_time_remaining(1, 60.0, task_slots=32)

    assert estimate is not None
    assert estimate[0] == pytest.approx(60.0)

    # Two tasks over one slot is still two tasks' worth of waiting
    two_over_one = estimate_time_remaining(2, 60.0, task_slots=1)
    assert two_over_one is not None
    assert two_over_one[0] == pytest.approx(120.0)


def _db_with_one_finished_task(tmp_path: Path) -> TaskDatabase:
    """A database with one task done in 60 seconds and two still to run.

    Parameters:
        tmp_path: Directory to put the database in

    Returns:
        TaskDatabase: The open database.
    """
    task_db = TaskDatabase(str(tmp_path / "test.db"))
    for task_id in ("t1", "t2", "t3"):
        task_db.insert_task(task_id, {"x": 1})
        task_db.update_task_enqueued(task_id)
    # The task was enqueued just now, so it has to finish after that for the job to have
    # spent any wall-clock time at all
    task_db.update_task_from_event(
        {
            "event_type": "task_completed",
            "task_id": "t1",
            "elapsed_time": 60.0,
            "timestamp": (utc_now() + datetime.timedelta(seconds=60)).isoformat(),
        }
    )
    return task_db


def test_log_task_stats_estimates_the_time_remaining(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The summary says how much longer the tasks that haven't reported back will take."""
    task_db = _db_with_one_finished_task(tmp_path)
    caplog.set_level(logging.INFO)
    caplog.clear()

    log_task_stats(task_db, task_slots=2)
    task_db.close()

    # Two tasks left at 60s each, two at a time, is one more minute
    assert "Est. time remaining: 1m 0s" in caplog.text
    assert "2 task(s) left at 60.0s each over 2 task slot(s)" in caplog.text


def test_log_task_stats_has_no_estimate_before_a_task_finishes(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """With nothing finished there is no time per task to estimate from."""
    task_db = TaskDatabase(str(tmp_path / "test.db"))
    task_db.insert_task("t1", {"x": 1})
    task_db.update_task_enqueued("t1")
    caplog.set_level(logging.INFO)
    caplog.clear()

    log_task_stats(task_db, task_slots=2)
    task_db.close()

    assert "Est. time remaining" not in caplog.text


def test_print_final_report_has_no_estimate_of_what_is_left(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A job with every task accounted for has no remaining time to estimate."""
    task_db = TaskDatabase(str(tmp_path / "test.db"))
    task_db.insert_task("t1", {"x": 1})
    task_db.update_task_enqueued("t1")
    task_db.update_task_from_event(
        {
            "event_type": "task_completed",
            "task_id": "t1",
            "elapsed_time": 60.0,
            "timestamp": "2026-01-01T00:01:00+00:00",
        }
    )
    caplog.set_level(logging.INFO)
    caplog.clear()

    print_final_report(task_db)
    task_db.close()

    assert "Est. time remaining" not in caplog.text


def test_print_final_report_smoke(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """print_final_report runs without error and logs expected output."""
    db_path = tmp_path / "test.db"
    task_db = TaskDatabase(str(db_path))
    task_db.insert_task("t1", {"x": 1})
    caplog.set_level(logging.INFO)
    caplog.clear()
    print_final_report(task_db)
    task_db.close()
    assert "JOB COMPLETE" in caplog.text or "Total tasks: 1" in caplog.text
    assert "t1" in caplog.text
    assert len(caplog.records) >= 1


def test_use_spot_is_not_set_unless_asked_for() -> None:
    """Leaving --use-spot off must leave the configured value alone.

    argparse's store_true supplies False for an option that isn't given, and
    overload_from_cli takes any value that isn't None as one the user asked for. Without
    default=None, every run that didn't name the flag overwrote use_spot in the configuration
    file with False and quietly started on-demand instances.

    Returns:
        None. Asserts a configured use_spot survives a command line that doesn't mention it,
        and that --use-spot still turns it on.
    """
    parser = build_parser()

    args = parser.parse_args(["run", "--config", "/nonexistent", "--provider", "gcp"])
    assert args.use_spot is None

    config = Config(provider="GCP", gcp=GCPConfig(use_spot=True))
    config.overload_from_cli(vars(args))
    assert config.gcp.use_spot is True

    args = parser.parse_args(["run", "--config", "/nonexistent", "--provider", "gcp", "--use-spot"])
    assert args.use_spot is True

    config = Config(provider="GCP", gcp=GCPConfig(use_spot=False))
    config.overload_from_cli(vars(args))
    assert config.gcp.use_spot is True


def test_allow_cpu_wasting_is_not_set_unless_asked_for() -> None:
    """Leaving --allow-cpu-wasting off must leave the configured value alone.

    argparse's store_true supplies False for an option that isn't given, and
    overload_from_cli takes any value that isn't None as one the user asked for, so
    without default=None every run that didn't name the flag would turn the setting off.

    Returns:
        None. Asserts the configured value survives a command line that doesn't mention
        the flag, and that the flag still turns it on.
    """
    parser = build_parser()

    args = parser.parse_args(["run", "--config", "/nonexistent", "--provider", "gcp"])
    assert args.allow_cpu_wasting is None

    config = Config(provider="GCP", run=RunConfig(allow_cpu_wasting=True))
    config.overload_from_cli(vars(args))
    assert config.run.allow_cpu_wasting is True

    args = parser.parse_args(
        ["run", "--config", "/nonexistent", "--provider", "gcp", "--allow-cpu-wasting"]
    )
    assert args.allow_cpu_wasting is True

    config = Config(provider="GCP", run=RunConfig(allow_cpu_wasting=False))
    config.overload_from_cli(vars(args))
    assert config.run.allow_cpu_wasting is True


@pytest.mark.parametrize(
    "given,expected",
    [
        (["us-central1-a"], ["us-central1-a"]),
        (["us-central1-a", "us-central1-b"], ["us-central1-a", "us-central1-b"]),
    ],
)
def test_zone_accepts_more_than_one_zone(given: list[str], expected: list[str]) -> None:
    """--zone takes a list, so a run can be told where else to go when a zone is full.

    Parameters:
        given: The zone arguments passed on the command line.
        expected: The list they should reach the provider config as.
    """
    parser = build_parser()

    args = parser.parse_args(
        ["run", "--config", "/nonexistent", "--provider", "gcp", "--zone", *given]
    )
    assert args.zone == expected

    # A configured zone is replaced, not merged, by what the command line names
    config = Config(provider="GCP", gcp=GCPConfig(zone="us-central1-f"))
    config.overload_from_cli(vars(args))
    assert config.gcp.zone == expected


# --- Reading an answer from a terminal that may not answer ---


def test_read_reply_returns_the_answer() -> None:
    """An answered prompt is the answer, with surrounding space removed."""
    with patch("builtins.input", return_value="  T  "):
        assert _read_reply("choice: ") == "T"


def test_read_reply_survives_end_of_input() -> None:
    """A prompt nobody can answer returns None instead of raising.

    Unhandled, the EOFError propagated out of the shutdown handler that offers
    the prompt, which left every instance of a running pool up and billing with
    nothing said about it.
    """
    with patch("builtins.input", side_effect=EOFError):
        assert _read_reply("choice: ") is None


def test_read_reply_survives_an_interrupt() -> None:
    """A second interrupt at the prompt is an unanswered prompt, not a crash."""
    with patch("builtins.input", side_effect=KeyboardInterrupt):
        assert _read_reply("choice: ") is None


def test_read_reply_accepts_a_piped_answer() -> None:
    """Whether stdin is a terminal is not this function's question to ask.

    A caller that must refuse a piped answer -- the confirmation before a fresh
    run deletes a database -- asks it for itself, and says what it is refusing.
    """
    with patch("sys.stdin.isatty", return_value=False), patch("builtins.input", return_value="yes"):
        assert _read_reply("confirm: ") == "yes"


@pytest.fixture
def restore_root_logging() -> Iterator[None]:
    """Restore the root logger's handlers, its level, and its handlers' levels afterward.

    run_argv changes the console handler's level and may add a file handler.

    Yields:
        None.
    """
    root = logging.getLogger()
    saved_level = root.level
    saved_handlers = list(root.handlers)
    saved_handler_levels = {handler: handler.level for handler in saved_handlers}
    try:
        yield
    finally:
        for handler in list(root.handlers):
            if handler not in saved_handlers:
                root.removeHandler(handler)
                handler.close()
        for handler in saved_handlers:
            if handler not in root.handlers:
                root.addHandler(handler)
            handler.setLevel(saved_handler_levels[handler])
        root.setLevel(saved_level)


def test_run_argv_log_file_records_at_its_own_level(
    tmp_path: Path, restore_root_logging: None
) -> None:
    """--log-file writes the run's log at --log-file-level while the console stays quiet.

    The file is closed and detached when run_argv returns, so that a later invocation
    without --log-file does not go on writing to it.
    """
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    log_path = tmp_path / "cli.log"
    seen: dict[str, int] = {}
    root = logging.getLogger()

    def failing_create_queue(*args: Any, **kwargs: Any) -> None:
        by_name = {h.get_name(): h for h in root.handlers}
        seen["file"] = by_name["rms_cloud_tasks_file"].level
        seen["console"] = by_name["rms_cloud_tasks_console"].level
        raise RuntimeError("no queue")

    with patch("cloud_tasks.cli.create_queue", side_effect=failing_create_queue):
        code = run_argv(
            [
                "show_queue",
                "--config",
                str(config_path),
                "--provider",
                "gcp",
                "--log-file",
                str(log_path),
                "--log-file-level",
                "info",
            ]
        )

    assert code == 1
    assert seen == {"file": logging.INFO, "console": logging.WARNING}
    assert "rms_cloud_tasks_file" not in [h.get_name() for h in root.handlers]
    log_text = log_path.read_text(encoding="utf-8")
    assert f"INFO - Loading configuration from {config_path}" in log_text
    assert "CRITICAL - Error connecting to queue: no queue" in log_text


def test_run_argv_log_file_that_cannot_be_opened_exits_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], restore_root_logging: None
) -> None:
    """A log file in a directory that does not exist is reported, not a traceback."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text("provider: gcp\ngcp:\n  job_id: test-job\n  project_id: test-project\n")
    bad_path = tmp_path / "missing-dir" / "cli.log"

    code = run_argv(
        [
            "show_queue",
            "--config",
            str(config_path),
            "--provider",
            "gcp",
            "--log-file",
            str(bad_path),
        ]
    )

    assert code == 1
    assert f"Cannot open log file {bad_path}" in capsys.readouterr().out
