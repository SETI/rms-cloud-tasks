"""Tests for cloud_tasks.common.task_db."""

import sqlite3
from pathlib import Path

import pytest

from cloud_tasks.common.task_db import TaskDatabase


def test_task_database_init_creates_tables(tmp_path: Path) -> None:
    """TaskDatabase creates DB file and tables on init."""
    db_path = tmp_path / "test.db"
    db = TaskDatabase(str(db_path))
    db.insert_task("t1", {"k": "v"})
    counts = db.get_task_counts()
    assert counts.get("pending", 0) == 1
    db.close()


def test_insert_task_and_get_task_counts(tmp_path: Path) -> None:
    """insert_task adds task; get_task_counts reflects status."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("task-1", {"a": 1})
    db.insert_task("task-2", {"b": 2}, status="pending")
    counts = db.get_task_counts()
    assert counts["pending"] == 2
    db.close()


def test_update_task_enqueued(tmp_path: Path) -> None:
    """update_task_enqueued sets status and started_at."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_enqueued("t1")
    tasks = db.get_tasks_by_status("in_queue_original")
    assert len(tasks) == 1
    assert tasks[0]["task_id"] == "t1"
    assert tasks[0]["started_at"] is not None
    db.close()


def test_get_task_counts_in_queue_original(tmp_path: Path) -> None:
    """get_task_counts includes in_queue_original for enqueued tasks."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.insert_task("t2", {})
    db.update_task_enqueued("t1")
    counts = db.get_task_counts()
    assert counts["in_queue_original"] == 1
    assert counts["pending"] == 1
    tasks = db.get_tasks_by_status("in_queue_original")
    assert len(tasks) == 1
    assert tasks[0]["task_id"] == "t1"
    db.close()


def test_update_task_from_event_no_task_id(tmp_path: Path) -> None:
    """update_task_from_event with no task_id returns without updating."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_from_event({"event_type": "spot_termination"})
    counts = db.get_task_counts()
    assert counts.get("pending", 0) == 1
    db.close()


def test_update_task_from_event_task_completed(tmp_path: Path) -> None:
    """update_task_from_event with task_completed sets completed status."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_enqueued("t1")
    db.update_task_from_event(
        {
            "event_type": "task_completed",
            "task_id": "t1",
            "timestamp": "2025-01-01T12:00:00Z",
            "result": {"x": 1},
        }
    )
    tasks = db.get_tasks_by_status("completed")
    assert len(tasks) == 1
    assert tasks[0]["task_id"] == "t1"
    db.close()


def test_update_task_from_event_task_exception_with_retry(tmp_path: Path) -> None:
    """update_task_from_event task_exception with retry sets exception_with_retry."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_from_event(
        {
            "event_type": "task_exception",
            "task_id": "t1",
            "retry": True,
            "exception": "ValueError",
        }
    )
    tasks = db.get_tasks_by_status("exception_with_retry")
    assert len(tasks) == 1
    db.close()


def test_update_task_from_event_task_exception_no_retry(tmp_path: Path) -> None:
    """update_task_from_event task_exception without retry sets exception."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_from_event({"event_type": "task_exception", "task_id": "t1", "retry": False})
    tasks = db.get_tasks_by_status("exception")
    assert len(tasks) == 1
    db.close()


def test_update_task_from_event_task_timed_out(tmp_path: Path) -> None:
    """update_task_from_event task_timed_out with retry=False sets timed_out."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_from_event({"event_type": "task_timed_out", "task_id": "t1", "retry": False})
    tasks = db.get_tasks_by_status("timed_out")
    assert len(tasks) == 1
    db.close()


def test_update_task_from_event_task_timed_out_with_retry(tmp_path: Path) -> None:
    """update_task_from_event task_timed_out with retry=True sets timed_out_with_retry."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_from_event({"event_type": "task_timed_out", "task_id": "t1", "retry": True})
    counts = db.get_task_counts()
    assert counts["timed_out_with_retry"] == 1
    tasks = db.get_tasks_by_status("timed_out_with_retry")
    assert len(tasks) == 1
    assert tasks[0]["task_id"] == "t1"
    db.close()


def test_update_task_from_event_task_exited(tmp_path: Path) -> None:
    """update_task_from_event task_exited with retry=False sets exited_without_status."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_from_event(
        {"event_type": "task_exited", "task_id": "t1", "retry": False, "exit_code": 1}
    )
    tasks = db.get_tasks_by_status("exited_without_status")
    assert len(tasks) == 1
    assert tasks[0].get("exit_code") == 1
    db.close()


def test_update_task_from_event_task_exited_with_retry(tmp_path: Path) -> None:
    """update_task_from_event task_exited with retry=True sets exited_without_status_with_retry."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_from_event(
        {"event_type": "task_exited", "task_id": "t1", "retry": True, "exit_code": 2}
    )
    counts = db.get_task_counts()
    assert counts["exited_without_status_with_retry"] == 1
    tasks = db.get_tasks_by_status("exited_without_status_with_retry")
    assert len(tasks) == 1
    assert tasks[0]["task_id"] == "t1"
    assert tasks[0].get("exit_code") == 2
    db.close()


def test_insert_event(tmp_path: Path) -> None:
    """insert_event stores event in events table."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_event(
        {
            "timestamp": "2025-01-01T12:00:00Z",
            "hostname": "host1",
            "event_type": "task_completed",
            "task_id": "t1",
        }
    )
    stats = db.get_task_statistics()
    assert "spot_terminations" in stats
    db.close()


def test_get_total_tasks(tmp_path: Path) -> None:
    """get_total_tasks returns correct count."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    assert db.get_total_tasks() == 0
    db.insert_task("t1", {})
    db.insert_task("t2", {})
    assert db.get_total_tasks() == 2
    db.close()


def test_is_all_tasks_complete(tmp_path: Path) -> None:
    """is_all_tasks_complete True when all terminal, False otherwise."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    assert db.is_all_tasks_complete() is False
    db.update_task_from_event({"event_type": "task_completed", "task_id": "t1", "result": {}})
    assert db.is_all_tasks_complete() is True
    db.close()


def test_get_tasks_by_status(tmp_path: Path) -> None:
    """get_tasks_by_status returns tasks with given status."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.insert_task("t2", {})
    db.update_task_enqueued("t1")
    pending = db.get_tasks_by_status("pending")
    assert len(pending) == 1
    assert pending[0]["task_id"] == "t2"
    db.close()


def test_get_task_statistics_with_elapsed_times(tmp_path: Path) -> None:
    """get_task_statistics includes percentiles when elapsed_time present."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_from_event(
        {
            "event_type": "task_completed",
            "task_id": "t1",
            "elapsed_time": 10.5,
            "result": {},
        }
    )
    stats = db.get_task_statistics()
    assert "time_stats" in stats
    assert "percentiles" in stats
    assert "median" in stats["percentiles"]
    db.close()


def test_get_task_statistics_peak_memory(tmp_path: Path) -> None:
    """get_task_statistics summarizes peak memory over every task that reported one.

    A task that failed counts too; one that reported no peak memory does not.
    """
    db = TaskDatabase(str(tmp_path / "test.db"))
    for task_id, event_type, peak in [
        ("t1", "task_completed", 0.5),
        ("t2", "task_completed", 1.5),
        ("t3", "task_exited", 4.0),
        ("t4", "task_completed", None),
    ]:
        db.insert_task(task_id, {})
        db.update_task_from_event(
            {"event_type": event_type, "task_id": task_id, "peak_memory_gb": peak}
        )
    db.insert_task("t5", {})

    memory = db.get_task_statistics()["memory_stats"]
    db.close()

    assert memory == {
        "count": 3,
        "min": 0.5,
        "max": 4.0,
        "max_task_id": "t3",
        "mean": 2.0,
        "std": pytest.approx(1.47196, abs=1e-5),
        "median": 1.5,
        "p90": pytest.approx(3.5),
        "p95": pytest.approx(3.75),
    }


@pytest.mark.parametrize(
    ("retry_peak", "expected"),
    [(1.0, 4.0), (None, 4.0), (6.0, 6.0)],
    ids=["less", "unreported", "more"],
)
def test_peak_memory_is_the_largest_over_retries(
    tmp_path: Path, retry_peak: float | None, expected: float
) -> None:
    """A retried task keeps the largest peak memory of any of its attempts.

    The attempt that needed the most is what the task's memory has to be sized for, and
    a retry that used less, or reported nothing, must not hide it.
    """
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_from_event(
        {"event_type": "task_exited", "task_id": "t1", "retry": True, "peak_memory_gb": 4.0}
    )
    db.update_task_from_event(
        {"event_type": "task_completed", "task_id": "t1", "peak_memory_gb": retry_peak}
    )

    memory = db.get_task_statistics()["memory_stats"]
    db.close()

    assert memory["max"] == expected
    assert memory["count"] == 1


def test_get_task_statistics_no_peak_memory(tmp_path: Path) -> None:
    """get_task_statistics has empty memory statistics until a task reports its peak."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_from_event({"event_type": "task_completed", "task_id": "t1", "result": {}})

    assert db.get_task_statistics()["memory_stats"] == {}
    db.close()


def test_get_remaining_task_ids(tmp_path: Path) -> None:
    """get_remaining_task_ids returns only non-terminal task IDs."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.insert_task("t2", {})
    db.update_task_from_event({"event_type": "task_completed", "task_id": "t1", "result": {}})
    remaining = db.get_remaining_task_ids()
    assert remaining == ["t2"]
    db.close()


def test_close_prevents_further_use(tmp_path: Path) -> None:
    """close() closes connection; subsequent use raises."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.close()
    with pytest.raises(RuntimeError) as exc_info:
        db.get_total_tasks()
    assert "closed" in str(exc_info.value).lower()


def test_context_manager_closes_on_exit(tmp_path: Path) -> None:
    """Context manager closes DB on exit."""
    db_path = tmp_path / "test.db"
    with TaskDatabase(str(db_path)) as db:
        db.insert_task("t1", {})
        assert db.get_total_tasks() == 1
    with pytest.raises(RuntimeError) as exc_info:
        db.get_total_tasks()
    assert "closed" in str(exc_info.value).lower()


def test_update_task_from_event_records_peak_memory(tmp_path: Path) -> None:
    """A task event's peak_memory_gb is stored in the tasks table."""
    db = TaskDatabase(str(tmp_path / "test.db"))
    db.insert_task("t1", {})
    db.update_task_from_event(
        {
            "event_type": "task_exited",
            "task_id": "t1",
            "retry": False,
            "elapsed_time": 3.0,
            "exit_code": -9,
            "peak_memory_gb": 7.5,
        }
    )
    (task,) = db.get_tasks_by_status("exited_without_status")
    assert task["peak_memory_gb"] == 7.5
    db.close()


def test_older_database_gains_the_peak_memory_column(tmp_path: Path) -> None:
    """A database made before peak_memory_gb existed is given the column when opened."""
    db_path = tmp_path / "old.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE tasks (task_id TEXT PRIMARY KEY, task_data TEXT, status TEXT, "
        "retry BOOLEAN, enqueued_at TIMESTAMP, started_at TIMESTAMP, completed_at TIMESTAMP, "
        "elapsed_time REAL, hostname TEXT, result TEXT, exception TEXT, exit_code INTEGER)"
    )
    conn.execute("INSERT INTO tasks (task_id, task_data, status) VALUES ('t1', '{}', 'pending')")
    conn.commit()
    conn.close()

    db = TaskDatabase(str(db_path))
    db.update_task_from_event(
        {
            "event_type": "task_completed",
            "task_id": "t1",
            "retry": False,
            "elapsed_time": 1.0,
            "result": "ok",
            "peak_memory_gb": 0.25,
        }
    )
    (task,) = db.get_tasks_by_status("completed")
    assert task["peak_memory_gb"] == 0.25
    db.close()
    # Opening it again does not try to add the column twice
    TaskDatabase(str(db_path)).close()
