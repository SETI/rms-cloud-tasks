"""Unit tests for the InstanceOrchestrator."""

import asyncio
import logging
from collections.abc import Callable
from typing import Any
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from cloud_tasks.common.base import IncompleteInstanceListError
from cloud_tasks.common.config import Config, RunConfig
from cloud_tasks.instance_manager.instance_manager import InstanceManager
from cloud_tasks.instance_manager.orchestrator import InstanceOrchestrator


@pytest.fixture
def mock_config():
    """Create a mock configuration object."""
    config = MagicMock(spec=Config)

    # Mock provider config
    provider_config = MagicMock()
    provider_config.job_id = "test-job"
    provider_config.queue_name = "test-queue"
    provider_config.region = "us-central1"
    provider_config.zone = "us-central1-a"
    provider_config.startup_script = "#!/bin/bash\necho 'Hello World'"

    # Mock run config
    run_config = MagicMock()
    run_config.min_instances = 1
    run_config.max_instances = 10
    run_config.cpus_per_task = 2
    run_config.min_tasks_per_instance = 1
    run_config.max_tasks_per_instance = 4
    run_config.min_cpu = 2
    run_config.max_cpu = 8
    run_config.min_total_memory = 4
    run_config.max_total_memory = 32
    run_config.min_memory_per_cpu = 2
    run_config.max_memory_per_cpu = 4
    run_config.min_local_ssd = 0
    run_config.max_local_ssd = 375
    run_config.min_local_ssd_per_cpu = 0
    run_config.max_local_ssd_per_cpu = 100
    run_config.use_spot = False
    run_config.instance_types = ["n1-standard-2", "n1-standard-4"]
    run_config.image = "ubuntu-2404-lts"
    run_config.startup_script = "#!/bin/bash\necho 'Hello World'"

    # Add price-related attributes
    run_config.min_total_price_per_hour = 0.0
    run_config.max_total_price_per_hour = 100.0
    run_config.min_boot_disk = 10
    run_config.max_boot_disk = 100
    run_config.min_boot_disk_per_cpu = 5
    run_config.max_boot_disk_per_cpu = 20
    run_config.min_total_cpus = 2
    run_config.max_total_cpus = 16
    run_config.min_simultaneous_tasks = 1
    run_config.max_simultaneous_tasks = 8
    run_config.instance_termination_delay = 300
    run_config.scaling_check_interval = 60
    run_config.worker_use_new_process = True
    run_config.keepalive_max_startup_failures = None

    # Setup config return values
    config.provider = "gcp"
    config.get_provider_config.return_value = provider_config
    config.run = run_config

    return config


@pytest.fixture
def orchestrator(mock_config):
    """Create an InstanceOrchestrator with mocked dependencies."""
    # Create orchestrator
    orchestrator = InstanceOrchestrator(mock_config)

    # Setup orchestrator for testing
    orchestrator._instance_manager = AsyncMock()
    # local_credential_warning is synchronous on the real interface, and the credentials
    # are fine by default
    orchestrator._instance_manager.local_credential_warning = Mock(return_value=None)
    _wire_sync_instance_manager_methods(orchestrator)
    orchestrator._task_queue = AsyncMock()
    orchestrator._optimal_instance_info = {
        "name": "n1-standard-2",
        "vcpu": 2,
        "mem_gb": 8,
        "local_ssd_gb": 0,
        "total_price": 5.75,
        "zone": "us-central1-a",
        "boot_disk_type": "pd-balanced",
        "boot_disk_iops": None,
        "boot_disk_throughput": None,
    }
    orchestrator._optimal_instance_boot_disk_size = 20
    orchestrator._optimal_instance_num_tasks = 2
    orchestrator._image_uri = (
        "https://compute.googleapis.com/compute/v1/projects/ubuntu-os-cloud/global/images/"
        "ubuntu-2404-lts"
    )

    # Override start_instance_max_threads for testing
    orchestrator._start_instance_max_threads = 3

    yield orchestrator


def test_orchestrator_init_missing_job_id(mock_config: Any) -> None:
    """InstanceOrchestrator.__init__ raises ValueError when provider_config.job_id is missing."""
    mock_config.get_provider_config.return_value.job_id = None
    with pytest.raises(ValueError) as exc_info:
        InstanceOrchestrator(mock_config)
    assert "job_id" in str(exc_info.value).lower()


def test_orchestrator_init_missing_queue_name(mock_config: Any) -> None:
    """InstanceOrchestrator.__init__ raises ValueError when provider_config.queue_name is missing."""
    mock_config.get_provider_config.return_value.queue_name = None
    with pytest.raises(ValueError) as exc_info:
        InstanceOrchestrator(mock_config)
    assert "queue_name" in str(exc_info.value).lower() or "queue" in str(exc_info.value).lower()


def test_orchestrator_init_missing_run_config(mock_config: Any) -> None:
    """InstanceOrchestrator.__init__ raises ValueError when config.run is missing."""
    mock_config.run = None
    with pytest.raises(ValueError) as exc_info:
        InstanceOrchestrator(mock_config)
    assert "run" in str(exc_info.value).lower() or "configuration" in str(exc_info.value).lower()


@pytest.mark.asyncio
async def test_get_job_instances_list_raises(orchestrator: Any) -> None:
    """A listing that fails raises rather than reporting a pool of zero instances.

    Zeros would be indistinguishable from a job with nothing running, which is the
    reading that sizes a whole new pool on top of the one that could not be seen.
    """
    assert orchestrator._instance_manager is not None
    with patch.object(orchestrator, "_initialize_pricing_info", new_callable=AsyncMock):
        orchestrator._instance_manager.list_running_instances = AsyncMock(
            side_effect=RuntimeError("api error")
        )
        with pytest.raises(RuntimeError) as exc_info:
            await orchestrator.get_job_instances()
    assert "api error" in str(exc_info.value)


@pytest.mark.asyncio
async def test_get_job_instances_empty_running(orchestrator: Any) -> None:
    """get_job_instances returns zero counts and 'No running instances' when list is empty."""
    assert orchestrator._instance_manager is not None
    with patch.object(orchestrator, "_initialize_pricing_info", new_callable=AsyncMock):
        orchestrator._instance_manager.list_running_instances = AsyncMock(return_value=[])
        num_running, running_cpus, running_price, summary = await orchestrator.get_job_instances()
    assert num_running == 0
    assert running_cpus == 0
    assert running_price == 0.0
    assert "no running" in summary.lower()


@pytest.mark.asyncio
async def test_provision_instances_parallel(orchestrator: Any) -> None:
    """Test that instances are provisioned in parallel with a maximum concurrency limit."""
    # Arrange
    instance_count = 5

    # Track concurrency metrics
    concurrent_starts = 0
    max_concurrent_starts = 0
    start_times = []

    # Create a delayed mocked start_instance method to simulate real-world behavior
    async def delayed_start_instance(*args, **kwargs):
        nonlocal concurrent_starts, max_concurrent_starts
        concurrent_starts += 1
        max_concurrent_starts = max(max_concurrent_starts, concurrent_starts)

        # Add a timestamp to track when this instance was started
        start_times.append(asyncio.get_event_loop().time())

        # Simulate API call time
        await asyncio.sleep(0.2)

        concurrent_starts -= 1
        instance_id = f"instance-{len(start_times)}"
        return instance_id, "us-central1-a"

    orchestrator._instance_manager.start_instance = AsyncMock(side_effect=delayed_start_instance)

    # Mock the generate_worker_startup_script method
    orchestrator._generate_worker_startup_script = MagicMock(
        return_value="#!/bin/bash\necho 'Mocked script'"
    )

    # Act
    instance_ids = await orchestrator._provision_instances(instance_count)

    # Assert
    assert len(instance_ids) == instance_count
    assert max_concurrent_starts <= orchestrator._start_instance_max_threads

    # Verify that the instance manager's start_instance was called the correct number of times
    assert orchestrator._instance_manager.start_instance.call_count == instance_count

    # Assert parallelism: more than one start was in flight at once
    assert max_concurrent_starts > 1, "Expected parallel starts (max_concurrent_starts > 1)"


@pytest.mark.asyncio
async def test_provision_instances_handles_failures(orchestrator: Any) -> None:
    """Test that provision_instances correctly handles instance creation failures."""
    # Arrange
    instance_count = 5

    # Mock start_instance to fail for every other instance
    call_count = 0

    async def mock_start_instance(*args, **kwargs):
        nonlocal call_count
        call_count += 1
        if call_count % 2 == 0:
            raise RuntimeError("Instance creation failed")
        instance_id = f"instance-{call_count}"
        return instance_id, "us-central1-a"

    orchestrator._instance_manager.start_instance = AsyncMock(side_effect=mock_start_instance)

    # Mock the generate_worker_startup_script method
    orchestrator._generate_worker_startup_script = MagicMock(
        return_value="#!/bin/bash\necho 'Mocked script'"
    )

    # Act
    instance_ids = await orchestrator._provision_instances(instance_count)

    # Assert
    # Should have 3 successful instances (odd-numbered calls: 1, 3, 5)
    assert len(instance_ids) == 3

    # Verify that start_instance was called 5 times (even if some failed)
    assert orchestrator._instance_manager.start_instance.call_count == instance_count


@pytest.mark.asyncio
async def test_dry_run_prevents_instance_creation(orchestrator: Any) -> None:
    """Test that dry_run mode prevents instance creation and sets running to False."""
    # Arrange
    orchestrator._dry_run = True
    orchestrator._instance_manager.start_instance = AsyncMock()
    orchestrator._task_queue.get_queue_depth = AsyncMock(return_value=10)  # Non-empty queue

    # Mock the optimal instance info
    optimal_instance_info = {
        "name": "n1-standard-2",
        "vcpu": 2,
        "mem_gb": 8,
        "local_ssd_gb": 0,
        "total_price": 5.75,
        "zone": "us-central1-a",
        "boot_disk_type": "pd-balanced",
        "boot_disk_iops": None,
        "boot_disk_throughput": None,
        "boot_disk_gb": 20,
    }
    orchestrator._instance_manager.get_optimal_instance_type = AsyncMock(
        return_value=optimal_instance_info
    )

    # Act
    await orchestrator.start()

    # Assert
    # Verify that no instances were started
    orchestrator._instance_manager.start_instance.assert_not_called()

    # Verify that running is set to False after start()
    assert not orchestrator.is_running

    # Verify that scaling task was not created
    assert orchestrator._scaling_task is None


def _make_instance(
    instance_id: str,
    state: str = "running",
    zone: str = "us-central1-a",
    instance_type: str = "n1-standard-2",
) -> dict:
    """Build a minimal instance dict as returned by list_job_instances."""
    return {
        "id": instance_id,
        "type": instance_type,
        "state": state,
        "zone": zone,
        "creation_time": "2026-01-01T00:00:00+00:00",
    }


def test_record_keepalive(orchestrator: Any) -> None:
    """record_keepalive tracks the last-heard time and that any instance was heard."""
    assert not orchestrator._keepalive_ever_heard
    orchestrator.record_keepalive("instance-1", "2026-01-01T00:00:00+00:00")
    assert "instance-1" in orchestrator._keepalive_last_heard
    assert orchestrator._keepalive_ever_heard
    assert orchestrator.keepalive_abort_reason is None


@pytest.mark.asyncio
async def test_check_keepalives_terminates_silent_instance(
    orchestrator: Any,
) -> None:
    """An instance that stops sending keep-alives is terminated."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1"), _make_instance("instance-2")]
    )
    orchestrator.record_keepalive("instance-1")
    orchestrator.record_keepalive("instance-2")
    # instance-2 has been silent for longer than the keep-alive timeout
    orchestrator._keepalive_last_heard["instance-2"] = time.time() - 400

    await orchestrator._check_keepalives()

    orchestrator._instance_manager.terminate_instance.assert_awaited_once_with(
        "instance-2", "us-central1-a"
    )
    assert "instance-2" not in orchestrator._keepalive_last_heard
    assert orchestrator.keepalive_abort_reason is None
    # Terminating a single crashed instance must not stop the whole job
    assert orchestrator._running is True


@pytest.mark.asyncio
async def test_check_keepalives_aborts_when_no_instance_ever_heard(
    orchestrator: Any,
) -> None:
    """If every instance misses the startup timeout and none was ever heard, abort the job."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1"), _make_instance("instance-2")]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    # Both instances were first seen long ago and never sent a keep-alive
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time() - 700,
    }

    await orchestrator._check_keepalives()

    orchestrator._terminate_all_instances_locked.assert_awaited_once()
    assert orchestrator.keepalive_abort_reason is not None
    assert orchestrator._running is False
    orchestrator._instance_manager.terminate_instance.assert_not_awaited()


@pytest.mark.asyncio
async def test_check_keepalives_waits_for_young_instances(
    orchestrator: Any,
) -> None:
    """If some instances are still within the startup window, nothing is terminated yet."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1"), _make_instance("instance-2")]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    # instance-1 is overdue but instance-2 was just seen; nothing was ever heard
    orchestrator._keepalive_first_seen = {"instance-1": time.time() - 700}

    await orchestrator._check_keepalives()

    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    orchestrator._instance_manager.terminate_instance.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None
    assert orchestrator._running is True


@pytest.mark.asyncio
async def test_check_keepalives_terminates_startup_failure_when_others_alive(
    orchestrator: Any,
) -> None:
    """If other instances are alive, a startup-timeout instance is terminated individually."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1"), _make_instance("instance-2")]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator.record_keepalive("instance-1")
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time() - 700,
    }

    await orchestrator._check_keepalives()

    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    orchestrator._instance_manager.terminate_instance.assert_awaited_once_with(
        "instance-2", "us-central1-a"
    )
    assert orchestrator.keepalive_abort_reason is None
    assert orchestrator._running is True


@pytest.mark.asyncio
async def test_check_keepalives_disabled_timeouts(orchestrator: Any) -> None:
    """Timeouts of 0 disable the keep-alive checks."""
    import time

    orchestrator._keepalive_startup_timeout = 0.0
    orchestrator._keepalive_timeout = 0.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1")]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {"instance-1": time.time() - 100000}
    orchestrator.record_keepalive("instance-1")
    orchestrator._keepalive_last_heard["instance-1"] = time.time() - 100000

    await orchestrator._check_keepalives()

    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    orchestrator._instance_manager.terminate_instance.assert_not_awaited()
    assert orchestrator._running is True


@pytest.mark.asyncio
async def test_check_keepalives_cleans_up_gone_instances(
    orchestrator: Any,
) -> None:
    """Tracking data is dropped for instances that no longer exist."""
    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1")]
    )
    orchestrator.record_keepalive("instance-1")
    orchestrator.record_keepalive("instance-gone")
    orchestrator._keepalive_first_seen["instance-gone"] = 1.0

    await orchestrator._check_keepalives()

    assert "instance-gone" not in orchestrator._keepalive_last_heard
    assert "instance-gone" not in orchestrator._keepalive_first_seen
    assert "instance-1" in orchestrator._keepalive_last_heard


def test_startup_script_exports_keepalive_interval(orchestrator: Any, mock_config: Any) -> None:
    """The generated startup script exports the configured keep-alive interval."""
    mock_config.run.keepalive_interval = 45
    mock_config.run.startup_script = "#!/bin/bash\necho 'Hello World'"
    script = orchestrator._generate_worker_startup_script()
    assert "export RMS_CLOUD_TASKS_KEEPALIVE_INTERVAL=45" in script


def test_startup_script_omits_keepalive_interval_when_unset(
    orchestrator: Any, mock_config: Any
) -> None:
    """The generated startup script omits the keep-alive interval when not configured."""
    mock_config.run.keepalive_interval = None
    mock_config.run.startup_script = "#!/bin/bash\necho 'Hello World'"
    script = orchestrator._generate_worker_startup_script()
    assert "RMS_CLOUD_TASKS_KEEPALIVE_INTERVAL" not in script


def test_startup_script_exports_max_memory(orchestrator: Any, mock_config: Any) -> None:
    """The generated startup script exports the configured memory limit."""
    mock_config.run.keepalive_interval = None
    mock_config.run.max_memory_allowed_per_task = 2.5
    mock_config.run.startup_script = "#!/bin/bash\necho 'Hello World'"
    script = orchestrator._generate_worker_startup_script()
    assert "export RMS_CLOUD_TASKS_MAX_MEMORY_ALLOWED_PER_TASK=2.5" in script


def test_startup_script_omits_max_memory_when_unset(orchestrator: Any, mock_config: Any) -> None:
    """The generated startup script omits the memory limit when not configured."""
    mock_config.run.keepalive_interval = None
    mock_config.run.max_memory_allowed_per_task = None
    mock_config.run.startup_script = "#!/bin/bash\necho 'Hello World'"
    script = orchestrator._generate_worker_startup_script()
    assert "RMS_CLOUD_TASKS_MAX_MEMORY_ALLOWED_PER_TASK" not in script


@pytest.mark.asyncio
async def test_check_keepalives_abort_terminates_starting_instances(
    orchestrator: Any,
) -> None:
    """A full abort terminates instances still in the 'starting' state, not just 'running'."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[
            _make_instance("instance-1", state="running"),
            _make_instance("instance-2", state="starting"),
        ]
    )
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time() - 700,
    }

    # Use the real terminate_all_instances so the state filter is exercised
    await orchestrator._check_keepalives()

    assert orchestrator.keepalive_abort_reason is not None
    assert orchestrator._running is False
    terminated = {
        call.args[0] for call in orchestrator._instance_manager.terminate_instance.await_args_list
    }
    assert terminated == {"instance-1", "instance-2"}


@pytest.mark.asyncio
async def test_check_keepalives_replaces_a_wedged_starting_instance_without_aborting(
    orchestrator: Any,
) -> None:
    """An instance stuck in 'starting' past the startup timeout is replaced, not blamed.

    It never booted, so it never ran the startup script; its silence says nothing about
    the script, and must not abort the job even when it is the only instance.
    """
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1", state="starting")]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {"instance-1": time.time() - 700}

    await orchestrator._check_keepalives()

    orchestrator._instance_manager.terminate_instance.assert_awaited_once_with(
        "instance-1", "us-central1-a"
    )
    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None
    assert orchestrator._running is True
    assert "instance-1" in orchestrator._deleted_instances


@pytest.mark.asyncio
async def test_check_keepalives_leaves_a_young_starting_instance_alone(
    orchestrator: Any,
) -> None:
    """An instance that has been starting for less than the startup timeout is left alone."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1", state="starting")]
    )
    orchestrator._keepalive_first_seen = {"instance-1": time.time() - 100}

    await orchestrator._check_keepalives()

    orchestrator._instance_manager.terminate_instance.assert_not_awaited()
    assert orchestrator._running is True


@pytest.mark.asyncio
async def test_check_keepalives_wedged_instance_does_not_hold_off_an_abort(
    orchestrator: Any,
) -> None:
    """Booted instances that all failed still abort the job when another one is wedged.

    The wedged instance is replaced; it is not an instance "still within its startup
    window" that the abort decision should wait for.
    """
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[
            _make_instance("instance-1", state="running"),
            _make_instance("instance-2", state="starting"),
        ]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time() - 700,
    }

    await orchestrator._check_keepalives()

    orchestrator._instance_manager.terminate_instance.assert_awaited_once_with(
        "instance-2", "us-central1-a"
    )
    orchestrator._terminate_all_instances_locked.assert_awaited_once()
    assert orchestrator.keepalive_abort_reason is not None
    assert "1 instance(s)" in orchestrator.keepalive_abort_reason


@pytest.mark.asyncio
async def test_check_keepalives_running_instance_waits_while_another_is_young(
    orchestrator: Any,
) -> None:
    """A wedged instance is replaced while a young booted one is still given its window."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[
            _make_instance("instance-1", state="running"),
            _make_instance("instance-2", state="starting"),
            _make_instance("instance-3", state="running"),
        ]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time() - 700,
        "instance-3": time.time() - 100,
    }

    await orchestrator._check_keepalives()

    orchestrator._instance_manager.terminate_instance.assert_awaited_once_with(
        "instance-2", "us-central1-a"
    )
    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None


@pytest.mark.asyncio
async def test_check_keepalives_does_not_abort_over_a_replacement_started_meanwhile(
    orchestrator: Any,
) -> None:
    """A replacement created while a wedged instance was being terminated holds off the abort.

    The scaling loop runs independently, so by the time the abort is decided the pool
    can hold an instance the earlier listing didn't, still within its startup window.
    """
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        side_effect=[
            [
                _make_instance("instance-1", state="running"),
                _make_instance("instance-2", state="starting"),
            ],
            [
                _make_instance("instance-1", state="running"),
                _make_instance("instance-3", state="starting"),
            ],
        ]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time() - 700,
    }

    await orchestrator._check_keepalives()

    orchestrator._instance_manager.terminate_instance.assert_awaited_once_with(
        "instance-2", "us-central1-a"
    )
    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None
    assert orchestrator._running is True


@pytest.mark.asyncio
async def test_check_keepalives_spares_an_instance_heard_from_meanwhile(
    orchestrator: Any,
) -> None:
    """An instance whose first keep-alive arrives during an awaited termination is spared."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[
            _make_instance("instance-1", state="running"),
            _make_instance("instance-2", state="starting"),
        ]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time() - 700,
    }

    async def terminate(instance_id: str, zone: str | None = None) -> None:
        # instance-1's worker comes up while instance-2 is being terminated
        orchestrator.record_keepalive("instance-1")

    orchestrator._instance_manager.terminate_instance = AsyncMock(side_effect=terminate)

    await orchestrator._check_keepalives()

    orchestrator._instance_manager.terminate_instance.assert_awaited_once_with(
        "instance-2", "us-central1-a"
    )
    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None


def _heard_from(orchestrator: Any, instance_id: str) -> None:
    """The instance's worker sends its first keep-alive."""
    orchestrator.record_keepalive(instance_id)


def _restarted(orchestrator: Any, instance_id: str) -> None:
    """The instance is reclaimed and restarted, which clears its startup clock."""
    orchestrator._keepalive_first_seen.pop(instance_id, None)
    orchestrator._keepalive_last_heard.pop(instance_id, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("meanwhile", [_heard_from, _restarted], ids=["heard-from", "restarted"])
@pytest.mark.parametrize("state", ["starting", "running"], ids=["wedged", "startup-failure"])
async def test_check_keepalives_spares_a_candidate_that_changed_meanwhile(
    orchestrator: Any, meanwhile: Callable[[Any, str], None], state: str
) -> None:
    """A candidate that boots or restarts while a crashed instance is terminated is spared.

    A starting candidate is wedged; a running one, once other instances have sent
    keep-alives, is an individual startup failure. The crashed instance's termination is
    awaited before either kind of candidate is checked.
    """
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[
            _make_instance("instance-1", state="running"),
            _make_instance("instance-3", state=state),
        ]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    # instance-1 sent keep-alives, then went silent for longer than keepalive_timeout
    orchestrator.record_keepalive("instance-1")
    orchestrator._keepalive_last_heard["instance-1"] = time.time() - 400
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 900,
        "instance-3": time.time() - 700,
    }

    async def terminate(instance_id: str, zone: str | None = None) -> None:
        # instance-3 changes while instance-1 is being terminated
        meanwhile(orchestrator, "instance-3")

    orchestrator._instance_manager.terminate_instance = AsyncMock(side_effect=terminate)

    await orchestrator._check_keepalives()

    orchestrator._instance_manager.terminate_instance.assert_awaited_once_with(
        "instance-1", "us-central1-a"
    )
    orchestrator._terminate_all_instances_locked.assert_not_awaited()


@pytest.mark.asyncio
async def test_check_keepalives_does_not_abort_over_an_instance_restarted_meanwhile(
    orchestrator: Any,
) -> None:
    """An overdue instance restarted during an awaited termination has a fresh window."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        side_effect=[
            [
                _make_instance("instance-1", state="running"),
                _make_instance("instance-2", state="starting"),
            ],
            [_make_instance("instance-1", state="starting")],
        ]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time() - 700,
    }

    async def terminate(instance_id: str, zone: str | None = None) -> None:
        # instance-1 is stopped and restarted meanwhile, which restarts its startup clock
        orchestrator._keepalive_first_seen.pop("instance-1", None)

    orchestrator._instance_manager.terminate_instance = AsyncMock(side_effect=terminate)

    await orchestrator._check_keepalives()

    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None
    assert orchestrator._running is True


@pytest.mark.asyncio
async def test_check_keepalives_waits_for_an_instance_being_created(
    orchestrator: Any,
) -> None:
    """An instance still being created when the abort is in view holds it off.

    The scaling loop holds the creation lock while it creates instances, which are not
    listed until it is done; the abort is decided after it finishes.
    """
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    pool = [
        _make_instance("instance-1", state="running"),
        _make_instance("instance-2", state="starting"),
    ]
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        side_effect=lambda *args, **kwargs: list(pool)
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time() - 700,
    }

    async def create_instance() -> None:
        async with orchestrator._instance_creation_lock:
            await asyncio.sleep(0.05)
            pool.append(_make_instance("instance-3", state="starting"))

    creator = asyncio.create_task(create_instance())
    await asyncio.sleep(0)  # The creator takes the lock first
    await orchestrator._check_keepalives()
    await creator

    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None
    assert orchestrator._running is True


@pytest.mark.asyncio
async def test_check_keepalives_terminates_wedged_instances_at_once(orchestrator: Any) -> None:
    """Wedged instances are terminated concurrently, not one deletion after another."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance(f"instance-{n}", state="starting") for n in range(3)]
    )
    orchestrator._keepalive_first_seen = {f"instance-{n}": time.time() - 700 for n in range(3)}
    in_progress = 0
    most_in_progress = 0

    async def terminate(instance_id: str, zone: str | None = None) -> None:
        nonlocal in_progress, most_in_progress
        in_progress += 1
        most_in_progress = max(most_in_progress, in_progress)
        await asyncio.sleep(0.01)
        in_progress -= 1

    orchestrator._instance_manager.terminate_instance = AsyncMock(side_effect=terminate)

    await orchestrator._check_keepalives()

    assert orchestrator._instance_manager.terminate_instance.await_count == 3
    assert most_in_progress == 3
    assert orchestrator._startup_failures_wedged == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["starting", "running"], ids=["wedged", "startup-failure"])
async def test_check_keepalives_aborts_after_too_many_startup_failures(
    orchestrator: Any, state: str
) -> None:
    """The job is aborted once too many instances in a row have failed to start.

    Without the limit, every replacement would be terminated and replaced in turn, for as
    long as the job ran.
    """
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._keepalive_max_startup_failures = 3
    orchestrator._running = True
    # Another instance started earlier, so a silent booted instance is an individual
    # startup failure rather than a sign that the script never worked
    orchestrator._keepalive_ever_heard = True
    orchestrator._startup_failures_wedged = 1
    orchestrator._startup_failures_silent = 1
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1", state=state)]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {"instance-1": time.time() - 700}

    await orchestrator._check_keepalives()

    orchestrator._instance_manager.terminate_instance.assert_awaited_once_with(
        "instance-1", "us-central1-a"
    )
    orchestrator._terminate_all_instances_locked.assert_awaited_once()
    wedged, silent = (2, 1) if state == "starting" else (1, 2)
    assert orchestrator.keepalive_abort_reason == (
        "3 instance(s) in a row failed to start with no instance starting successfully in "
        f"between: {wedged} never left the provider's starting state and {silent} booted but "
        "sent no keep-alive event within 600 seconds (limit 3); the startup script may be "
        "failing on new instances, or the provider may be unable to start them"
    )
    assert orchestrator._running is False


@pytest.mark.asyncio
async def test_check_keepalives_replaces_startup_failures_below_the_limit(
    orchestrator: Any,
) -> None:
    """Startup failures below the limit are replaced without aborting the job."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._keepalive_max_startup_failures = 3
    orchestrator._running = True
    orchestrator._startup_failures_wedged = 1
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1", state="starting")]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {"instance-1": time.time() - 700}

    await orchestrator._check_keepalives()

    orchestrator._instance_manager.terminate_instance.assert_awaited_once()
    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None
    assert orchestrator._startup_failures_wedged == 2


@pytest.mark.asyncio
async def test_check_keepalives_does_not_count_a_failed_termination(
    orchestrator: Any,
) -> None:
    """An instance that could not be terminated is not counted as a startup failure."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1", state="starting")]
    )
    orchestrator._instance_manager.terminate_instance = AsyncMock(
        side_effect=RuntimeError("provider error")
    )
    orchestrator._keepalive_first_seen = {"instance-1": time.time() - 700}

    await orchestrator._check_keepalives()

    assert orchestrator._startup_failures_wedged == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["starting", "running"], ids=["wedged", "startup-failure"])
async def test_check_keepalives_keeps_a_reset_made_during_a_termination(
    orchestrator: Any, state: str
) -> None:
    """A first keep-alive that arrives while a startup failure is terminated resets the count.

    The termination is counted on top of the reset, rather than the count from before
    it being restored, so the job is not aborted.
    """
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._keepalive_max_startup_failures = 3
    orchestrator._running = True
    orchestrator._keepalive_ever_heard = True
    orchestrator._startup_failures_wedged = 1
    orchestrator._startup_failures_silent = 1
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[
            _make_instance("instance-1", state=state),
            _make_instance("instance-2", state="running"),
        ]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time(),
    }

    async def terminate(instance_id: str, zone: str | None = None) -> None:
        # Another instance's worker comes up while instance-1 is being terminated
        orchestrator.record_keepalive("instance-2")

    orchestrator._instance_manager.terminate_instance = AsyncMock(side_effect=terminate)

    await orchestrator._check_keepalives()

    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None
    counts = (orchestrator._startup_failures_wedged, orchestrator._startup_failures_silent)
    assert counts == ((1, 0) if state == "starting" else (0, 1))


@pytest.mark.asyncio
async def test_startup_failure_abort_rechecks_the_count_under_the_lock(
    orchestrator: Any,
) -> None:
    """A first keep-alive that arrives while the abort waits for the lock prevents it."""
    import time

    orchestrator._keepalive_max_startup_failures = 2
    orchestrator._keepalive_first_seen = {"instance-3": time.time()}
    orchestrator._running = True
    orchestrator._startup_failures_wedged = 2
    orchestrator._terminate_all_instances_locked = AsyncMock()

    async def create_instance() -> None:
        async with orchestrator._instance_creation_lock:
            await asyncio.sleep(0.05)
            # The new instance's worker comes up while the abort waits for the lock
            orchestrator.record_keepalive("instance-3")

    creator = asyncio.create_task(create_instance())
    await asyncio.sleep(0)  # The creator takes the lock first
    aborted = await orchestrator._abort_if_too_many_startup_failures()
    await creator

    assert aborted is False
    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["starting", "running"], ids=["wedged", "startup-failure"])
async def test_check_keepalives_counts_only_terminations_after_a_reset(
    orchestrator: Any, state: str
) -> None:
    """A startup failure terminated before another instance's first keep-alive is not counted.

    The keep-alive starts a new streak, so only the terminations that complete after it
    count toward the limit, and the job is not aborted.
    """
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._keepalive_max_startup_failures = 2
    orchestrator._running = True
    orchestrator._keepalive_ever_heard = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[
            _make_instance("instance-1", state=state),
            _make_instance("instance-2", state=state),
            _make_instance("instance-3", state="running"),
        ]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time() - 700,
        "instance-3": time.time(),
    }

    async def terminate(instance_id: str, zone: str | None = None) -> None:
        if instance_id == "instance-2":
            # instance-1's termination completes first; then another instance's worker
            # comes up while instance-2 is still being terminated
            await asyncio.sleep(0.01)
            orchestrator.record_keepalive("instance-3")

    orchestrator._instance_manager.terminate_instance = AsyncMock(side_effect=terminate)

    await orchestrator._check_keepalives()

    assert orchestrator._instance_manager.terminate_instance.await_count == 2
    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None
    counts = (orchestrator._startup_failures_wedged, orchestrator._startup_failures_silent)
    assert counts == ((1, 0) if state == "starting" else (0, 1))


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["starting", "running"], ids=["wedged", "startup-failure"])
async def test_check_keepalives_spares_a_failure_heard_from_before_its_termination_starts(
    orchestrator: Any, state: str
) -> None:
    """An overdue instance whose first keep-alive arrives before its termination starts stays.

    Each termination runs as its own task, so the keep-alive can be handled after the
    overdue instances were chosen but before the task for this one runs.
    """
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._keepalive_ever_heard = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[
            _make_instance("instance-1", state=state),
            _make_instance("instance-2", state=state),
        ]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time() - 700,
    }

    async def terminate(instance_id: str, zone: str | None = None) -> None:
        # instance-2's worker comes up before its termination task has run
        orchestrator.record_keepalive("instance-2")

    orchestrator._instance_manager.terminate_instance = AsyncMock(side_effect=terminate)

    await orchestrator._check_keepalives()

    orchestrator._instance_manager.terminate_instance.assert_awaited_once_with(
        "instance-1", "us-central1-a"
    )
    assert "instance-2" not in orchestrator._deleted_instances


@pytest.mark.asyncio
async def test_check_keepalives_retries_an_abort_whose_cleanup_failed(
    orchestrator: Any,
) -> None:
    """An abort whose cleanup raised is finished later, even after the count was reset.

    Provisioning is blocked once the abort is decided, so leaving it unfinished would
    leave the job running with no way to replace an instance.
    """
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._keepalive_max_startup_failures = 1
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1", state="starting")]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock(
        side_effect=[RuntimeError("listing failed"), None]
    )
    orchestrator._keepalive_first_seen = {"instance-1": time.time() - 700}

    with pytest.raises(RuntimeError, match="^listing failed$"):
        await orchestrator._check_keepalives()
    assert orchestrator.keepalive_abort_reason is not None
    assert orchestrator._running is True

    # Another instance's worker comes up before the next check, resetting the count
    orchestrator._keepalive_first_seen["instance-2"] = time.time()
    orchestrator.record_keepalive("instance-2")
    assert orchestrator._startup_failures_wedged == 0
    await orchestrator._check_keepalives()

    assert orchestrator._terminate_all_instances_locked.await_count == 2
    assert orchestrator._running is False


@pytest.mark.asyncio
async def test_startup_failure_abort_credits_an_instance_created_while_it_waited(
    orchestrator: Any,
) -> None:
    """An instance created while the abort waits for the lock, and heard from, prevents it.

    It was not listed when its first keep-alive arrived, so that keep-alive could not
    reset the count then; the abort lists the pool before deciding.
    """
    orchestrator._keepalive_max_startup_failures = 2
    orchestrator._running = True
    orchestrator._startup_failures_wedged = 2
    orchestrator._terminate_all_instances_locked = AsyncMock()
    pool: list[dict[str, Any]] = []
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        side_effect=lambda *args, **kwargs: list(pool)
    )

    async def create_instance() -> None:
        async with orchestrator._instance_creation_lock:
            await asyncio.sleep(0.05)
            pool.append(_make_instance("instance-3", state="running"))
            # The new instance's worker comes up before creation releases the lock
            orchestrator.record_keepalive("instance-3")

    creator = asyncio.create_task(create_instance())
    await asyncio.sleep(0)  # The creator takes the lock first
    aborted = await orchestrator._abort_if_too_many_startup_failures()
    await creator

    assert aborted is False
    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None
    assert orchestrator._startup_failures_wedged == 0


@pytest.mark.asyncio
async def test_startup_failure_abort_leaves_a_restarted_candidate_untracked(
    orchestrator: Any,
) -> None:
    """Listing the pool before an abort doesn't start the clock of a restarted instance.

    An overdue instance restarted while the abort waited has had its startup clock
    cleared; giving it one again would make the rest of the check take it for the overdue
    instance it was, and terminate it.
    """
    import time

    orchestrator._keepalive_max_startup_failures = 2
    orchestrator._running = True
    orchestrator._startup_failures_wedged = 2
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[
            _make_instance("instance-1", state="running"),
            _make_instance("instance-2", state="running"),
        ]
    )
    orchestrator._keepalive_first_seen = {"instance-2": time.time()}

    async def create_instance() -> None:
        async with orchestrator._instance_creation_lock:
            await asyncio.sleep(0.05)
            # instance-1 was restarted, clearing its startup clock, and instance-2's
            # worker comes up
            orchestrator.record_keepalive("instance-2")

    creator = asyncio.create_task(create_instance())
    await asyncio.sleep(0)  # The creator takes the lock first
    aborted = await orchestrator._abort_if_too_many_startup_failures()
    await creator

    assert aborted is False
    assert "instance-1" not in orchestrator._keepalive_first_seen


@pytest.mark.asyncio
async def test_untracked_startup_is_credited_only_once(orchestrator: Any) -> None:
    """A keep-alive from an untracked instance resets the count once, not at every look.

    An instance restarted while an abort waited is credited without starting its
    startup clock, and a later abort check must not credit the same keep-alive again.
    """
    import time

    orchestrator._keepalive_max_startup_failures = 2
    orchestrator._running = True
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1", state="running")]
    )
    # instance-1 was restarted, which cleared its tracking, and then sent a keep-alive
    orchestrator.record_keepalive("instance-1")
    orchestrator._startup_failures_wedged = 2

    assert await orchestrator._abort_if_too_many_startup_failures() is False
    assert orchestrator._startup_failures_wedged == 0

    # Two more instances fail to start, with no new successful startup
    orchestrator._startup_failures_silent = 2
    assert await orchestrator._abort_if_too_many_startup_failures() is True

    # Once a check tracks it, the credit is spent, and it is not credited again
    orchestrator._startup_failures_silent = 2
    orchestrator._track_listed_instance("instance-1", time.time())
    assert "instance-1" not in orchestrator._startup_credited
    assert orchestrator._startup_failures_silent == 2


def test_first_keepalive_resets_the_startup_failure_count(orchestrator: Any) -> None:
    """An instance's first keep-alive clears the count; later ones from it don't matter."""
    import time

    orchestrator._keepalive_first_seen = {"instance-1": time.time(), "instance-2": time.time()}
    orchestrator.record_keepalive("instance-1")
    orchestrator._startup_failures_wedged = 2
    orchestrator._startup_failures_silent = 3

    orchestrator.record_keepalive("instance-1")
    assert orchestrator._startup_failures_wedged == 2
    assert orchestrator._startup_failures_silent == 3

    orchestrator.record_keepalive("instance-2")
    assert orchestrator._startup_failures_wedged == 0
    assert orchestrator._startup_failures_silent == 0


@pytest.mark.asyncio
async def test_keepalive_from_an_unlisted_id_does_not_reset_the_count(orchestrator: Any) -> None:
    """A keep-alive whose ID matches no instance of the job is not a successful startup.

    A worker that could not look up its instance ID reports its hostname instead. Its
    tracking is dropped at every check, since nothing by that name is listed, so each of
    its keep-alives would otherwise look like a first one and reset the count.
    """
    import time

    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1", state="running")]
    )
    orchestrator._keepalive_first_seen = {"instance-1": time.time()}
    orchestrator._startup_failures_silent = 2

    for _ in range(2):
        orchestrator.record_keepalive("ip-10-0-0-1")
        await orchestrator._check_keepalives()

    assert orchestrator._startup_failures_silent == 2


@pytest.mark.asyncio
async def test_keepalive_before_an_instance_is_listed_counts_once_it_is(orchestrator: Any) -> None:
    """A first keep-alive that arrives before its instance is listed is credited later.

    A new or restarted instance can send it before the next check lists the instance.
    """
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1", state="running")]
    )
    orchestrator._startup_failures_silent = 2

    orchestrator.record_keepalive("instance-1")
    assert orchestrator._startup_failures_silent == 2

    await orchestrator._check_keepalives()
    assert orchestrator._startup_failures_silent == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("deletion_fails", "expected"), [(False, 2), (True, 0)], ids=["deleted", "deletion-failed"]
)
async def test_keepalive_from_an_instance_being_deleted_counts_only_if_it_stays(
    orchestrator: Any, deletion_fails: bool, expected: int
) -> None:
    """An overdue instance's own first keep-alive during its deletion is not a success.

    The instance is gone once the deletion completes, so it is still a startup failure,
    and the count of failures in a row keeps growing. If the deletion fails, the instance
    is still there and did start, which resets the count.
    """
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    orchestrator._keepalive_ever_heard = True
    orchestrator._startup_failures_silent = 1
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1", state="running")]
    )
    orchestrator._keepalive_first_seen = {"instance-1": time.time() - 700}

    async def terminate(instance_id: str, zone: str | None = None) -> None:
        # The overdue instance's worker comes up just as it is being deleted
        orchestrator.record_keepalive("instance-1")
        if deletion_fails:
            raise RuntimeError("provider error")

    orchestrator._instance_manager.terminate_instance = AsyncMock(side_effect=terminate)

    await orchestrator._check_keepalives()

    assert orchestrator._startup_failures_silent == expected
    assert orchestrator._startup_terminations_pending == set()


@pytest.mark.parametrize(
    ("configured", "largest_pool", "expected"),
    [(None, 2, 10), (None, 5, 15), (4, 50, 4), (0, 50, 0)],
    ids=["default-minimum", "default-per-instance", "configured", "no-limit"],
)
def test_max_startup_failures(
    orchestrator: Any, configured: int | None, largest_pool: int, expected: int
) -> None:
    """The limit is the configured one, or 3 per instance of the largest pool and >= 10."""
    orchestrator._keepalive_max_startup_failures = configured
    orchestrator._largest_pool_seen = largest_pool
    assert orchestrator._max_startup_failures() == expected


@pytest.mark.asyncio
async def test_check_keepalives_no_limit_on_startup_failures(orchestrator: Any) -> None:
    """With keepalive_max_startup_failures set to 0, startup failures never abort the job."""
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._keepalive_max_startup_failures = 0
    orchestrator._running = True
    orchestrator._startup_failures_wedged = 1000
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        return_value=[_make_instance("instance-1", state="starting")]
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {"instance-1": time.time() - 700}

    await orchestrator._check_keepalives()

    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None


@pytest.mark.asyncio
async def test_check_keepalives_counts_a_restarted_wedged_instance_toward_the_pool(
    orchestrator: Any,
) -> None:
    """A wedged instance restarted after its termination failed keeps the job alive.

    Its startup clock was cleared by the restart, so it may yet boot; an overdue booted
    instance beside it is not every instance in the pool.
    """
    import time

    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    orchestrator._running = True
    pool = [
        _make_instance("instance-1", state="running"),
        _make_instance("instance-2", state="starting"),
    ]
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        side_effect=lambda *args, **kwargs: list(pool)
    )
    orchestrator._terminate_all_instances_locked = AsyncMock()
    orchestrator._keepalive_first_seen = {
        "instance-1": time.time() - 700,
        "instance-2": time.time() - 700,
    }

    async def terminate(instance_id: str, zone: str | None = None) -> None:
        # Deleting instance-2 fails, and meanwhile it is stopped and restarted, which
        # clears its startup clock
        orchestrator._keepalive_first_seen.pop("instance-2", None)
        raise RuntimeError("provider error")

    orchestrator._instance_manager.terminate_instance = AsyncMock(side_effect=terminate)

    await orchestrator._check_keepalives()

    orchestrator._terminate_all_instances_locked.assert_not_awaited()
    assert orchestrator.keepalive_abort_reason is None
    assert orchestrator._running is True


@pytest.mark.asyncio
async def test_provision_instances_creates_nothing_after_an_abort(orchestrator: Any) -> None:
    """Provisioning that was waiting for the creation lock during an abort creates nothing.

    Anything it started would outlive the job and keep being billed.
    """
    orchestrator._keepalive_abort_reason = "No keep-alive event was received"
    orchestrator._restart_stopped_instances = AsyncMock(return_value=([], set()))
    orchestrator._create_instances = AsyncMock(return_value=["instance-1"])

    assert await orchestrator._provision_instances(2) == []

    orchestrator._restart_stopped_instances.assert_not_awaited()
    orchestrator._create_instances.assert_not_awaited()


def _instance_table(orchestrator, instances) -> list[str]:
    """Render the instance table and return its lines.

    Parameters:
        orchestrator: The orchestrator under test
        instances: Instance dictionaries to render

    Returns:
        list[str]: The lines of the rendered table.
    """
    table, _num_running, _cpus, _price = orchestrator._build_instance_table(instances)
    return table.split("\n")


def _short_id(instance_id: str) -> str:
    """The instance ID as the table abbreviates it: its last five characters.

    Parameters:
        instance_id: The full instance ID

    Returns:
        str: What the table's ID column holds for that instance.
    """
    return instance_id[-5:]


def _instance_rows(lines: list[str]) -> dict[str, str]:
    """Map each instance's abbreviated ID to its rendered row of the table.

    Parameters:
        lines: Lines of the rendered table

    Returns:
        dict[str, str]: Abbreviated instance ID (see _short_id) to the whole line
        describing it, with the border, the header and the totals row left out.
    """
    rows = {}
    for line in lines:
        if "\u2502" not in line:
            continue
        cells = [cell.strip() for cell in line.strip().strip("\u2502").split("\u2502")]
        if not cells[0] or cells[0] in ("ID", "TOTAL"):
            continue
        rows[cells[0]] = line
    return rows


@pytest.mark.asyncio
async def test_instance_table_is_the_summary_logged_by_a_run(
    orchestrator: Any,
) -> None:
    """There is one table, and it is what the run reports.

    An instance table and a separate summary of the same instances by type meant reading
    two tables against each other to answer one question.
    """
    instances = [_make_instance("instance-1")]
    orchestrator.list_job_instances = AsyncMock(return_value=instances)
    orchestrator._initialize_pricing_info = AsyncMock()
    orchestrator._all_instance_info = {"n1-standard-2": {"vcpu": 2}}
    orchestrator._pricing_info = {
        "n1-standard-2": {"us-central1-a": {"pd-balanced": {"total_price": 1.0}}}
    }

    num_running, running_cpus, running_price, summary = await orchestrator.get_job_instances()

    assert (num_running, running_cpus, running_price) == (1, 2, 1.0)
    assert _short_id("instance-1") in summary
    assert "$1.00" in summary
    assert "1 running or starting instance(s)" in summary
    # Every column of the old summary is in this one table
    for column in ("Boot Disk", "vCPUs", "Price/Hour", "Keep-Alive"):
        assert column in summary


@pytest.mark.asyncio
async def test_instance_table_totals_only_what_is_running(
    orchestrator: Any,
) -> None:
    """Terminated instances are listed but cost nothing and count for nothing."""
    orchestrator._all_instance_info = {"n1-standard-2": {"vcpu": 2}}
    orchestrator._pricing_info = {
        "n1-standard-2": {"us-central1-a": {"pd-balanced": {"total_price": 1.0}}}
    }
    instances = [
        _make_instance("alive", state="running"),
        _make_instance("starting-up", state="starting"),
        _make_instance("gone", state="terminated"),
    ]

    table, num_running, running_cpus, running_price = orchestrator._build_instance_table(instances)

    assert (num_running, running_cpus, running_price) == (2, 4, 2.0)
    rows = _instance_rows(table.split("\n"))
    assert rows[_short_id("gone")].endswith("- \u2502")
    assert "$1.00" in rows[_short_id("alive")]
    assert "2 running or starting instance(s)" in table


@pytest.mark.asyncio
async def test_instance_table_prices_from_a_wildcard_zone(
    orchestrator: Any,
) -> None:
    """GCP prices per region, so a price may be recorded against a wildcard zone."""
    orchestrator._all_instance_info = {"n1-standard-2": {"vcpu": 2}}
    orchestrator._pricing_info = {
        "n1-standard-2": {"us-central1-*": {"pd-balanced": {"total_price": 2.5}}}
    }

    table, _num, _cpus, price = orchestrator._build_instance_table([_make_instance("instance-1")])

    assert price == 2.5
    assert "$2.50" in table


def test_instance_table_rows_sorted_with_details(orchestrator: Any) -> None:
    """One row per instance, sorted by state then ID, carrying the instance's details."""
    orchestrator._running = True
    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    instances = [_make_instance("instance-2", state="starting"), _make_instance("instance-1")]

    lines = _instance_table(orchestrator, instances)

    header = next(line for line in lines if "Keep-Alive" in line)
    for column in ("ID", "Type", "State", "Zone", "Created", "Price/Hour"):
        assert column in header

    rows = _instance_rows(lines)
    assert list(rows) == [_short_id("instance-1"), _short_id("instance-2")]
    cells = [
        cell.strip()
        for cell in rows[_short_id("instance-2")].strip().strip("\u2502").split("\u2502")
    ]
    assert cells[0] == _short_id("instance-2")
    assert cells[1] == "n1-standard-2"
    assert cells[5] == "starting"
    assert cells[6] == "us-central1-a"
    assert cells[7] == "2026-01-01T00:00:00"
    assert cells[8] == "never"


def test_instance_table_orders_by_what_instances_are_doing(
    orchestrator: Any,
) -> None:
    """Instances doing the work come first; the ones on their way out come last."""
    orchestrator._running = True
    instances = [
        _make_instance("d", state="terminated"),
        _make_instance("e", state="tortoise"),  # A state this code doesn't know about
        _make_instance("b", state="starting"),
        _make_instance("c", state="stopping"),
        _make_instance("a"),
    ]

    rows = _instance_rows(_instance_table(orchestrator, instances))

    assert list(rows) == ["a", "b", "c", "d", "e"]


def test_instance_table_columns_size_to_content(orchestrator: Any) -> None:
    """Columns widen to fit their contents so long instance type names stay aligned."""
    orchestrator._running = True
    instances = [
        _make_instance("one", instance_type="n2d-highmem-96-lssd"),
        _make_instance("two", instance_type="e2-small"),
    ]

    lines = _instance_table(orchestrator, instances)

    assert "n2d-highmem-96-lssd" in "".join(lines)
    # Every line of the table proper is the same width, so the columns line up whatever is
    # in them; the caption underneath is prose and is not part of the table
    table_lines = [line for line in lines if line[:1] in "\u250c\u2502\u251c\u2514"]
    assert len(set(len(line) for line in table_lines)) == 1


def test_instance_table_abbreviates_instance_ids(orchestrator: Any) -> None:
    """Instances are identified by the tail of their ID, not the job name they all share.

    A full GCP instance name is the job name plus a random suffix, so spelling it out on
    every row spends the widest column in the table restating the job name.
    """
    orchestrator._running = True
    instances = [
        _make_instance("rmscr-parallel-addition-job-1riovtucuu1o1dx9lotafw5pb"),
        _make_instance("rmscr-parallel-addition-job-9kw2mzqf4c7hs3x8ybdn6tlv1"),
    ]

    lines = _instance_table(orchestrator, instances)

    assert "rmscr-parallel-addition-job" not in "".join(lines)
    rows = _instance_rows(lines)
    assert sorted(rows) == ["6tlv1", "fw5pb"]


def test_instance_table_keeps_a_whole_id_shorter_than_the_abbreviation(
    orchestrator: Any,
) -> None:
    """An ID with fewer characters than the abbreviation is shown as it is."""
    orchestrator._running = True

    rows = _instance_rows(_instance_table(orchestrator, [_make_instance("i-7")]))

    assert list(rows) == ["i-7"]


def test_instance_table_keepalive_states(orchestrator: Any) -> None:
    """Each keep-alive state - healthy, overdue, and never heard from - is reported."""
    import time

    orchestrator._running = True
    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0
    now = time.time()
    instances = [
        _make_instance("healthy"),
        _make_instance("silent"),
        _make_instance("young", state="starting"),
        _make_instance("never-started"),
        _make_instance("gone", state="terminated"),
    ]
    orchestrator._keepalive_last_heard = {"healthy": now - 60, "silent": now - 400}
    orchestrator._keepalive_first_seen = {
        "healthy": now - 1000,
        "silent": now - 1000,
        "young": now - 120,
        "never-started": now - 900,
    }

    rows = _instance_rows(_instance_table(orchestrator, instances))

    # The silence and the limit it is measured against are one column, not two
    assert "60s/300s" in rows[_short_id("healthy")]
    assert "OVERDUE" not in rows[_short_id("healthy")]

    assert "400s/300s OVERDUE" in rows[_short_id("silent")]

    # "never" is what says the startup timeout is the one being applied
    assert "never 120s/600s" in rows[_short_id("young")]
    assert "OVERDUE" not in rows[_short_id("young")]

    assert "never 900s/600s OVERDUE" in rows[_short_id("never-started")]

    # Terminated instances aren't monitored, so they get no keep-alive verdict
    gone_cells = [
        cell.strip() for cell in rows[_short_id("gone")].strip().strip("\u2502").split("\u2502")
    ]
    assert gone_cells[8] == "-"


def test_instance_table_not_monitored_when_not_running(orchestrator: Any) -> None:
    """The status command builds an orchestrator that never receives keep-alives.

    It must not report every healthy worker as silent, so the keep-alive columns say
    the instances aren't being monitored rather than that they never checked in.
    """
    orchestrator._running = False
    orchestrator._keepalive_startup_timeout = 600.0
    orchestrator._keepalive_timeout = 300.0

    row = _instance_rows(_instance_table(orchestrator, [_make_instance("instance-1")]))[
        _short_id("instance-1")
    ]

    assert "not monitored" in row
    assert "OVERDUE" not in row


def test_instance_table_not_monitored_when_timeouts_disabled(
    orchestrator: Any,
) -> None:
    """With both timeouts disabled there is nothing to be overdue against."""
    orchestrator._running = True
    orchestrator._keepalive_startup_timeout = 0.0
    orchestrator._keepalive_timeout = 0.0

    row = _instance_rows(_instance_table(orchestrator, [_make_instance("instance-1")]))[
        _short_id("instance-1")
    ]

    assert "not monitored" in row


def test_instance_table_azure_missing_fields(orchestrator: Any) -> None:
    """Azure instances report a location and no creation time; the row still renders."""
    orchestrator._running = True
    instance = {
        "id": "azure-vm-1",
        "type": "Standard_D4s_v3",
        "state": "running",
        "location": "eastus",
    }

    row = _instance_rows(_instance_table(orchestrator, [instance]))[_short_id("azure-vm-1")]

    assert "eastus" in row


def test_running_task_slots_records_what_the_table_counted(orchestrator: Any) -> None:
    """The pool's task capacity is recorded as the table is built, not listed again for it.

    Whoever is estimating how much longer the job has to run needs to know how many tasks
    run at a time, and the scaling loop has just worked that out for the table.
    """
    _configure_run(orchestrator, cpus_per_task=4)
    orchestrator._all_instance_info = {"n1-standard-2": {"vcpu": 32, "mem_gb": 128}}
    assert orchestrator.running_task_slots is None

    orchestrator._build_instance_table([_make_instance("one"), _make_instance("two")])

    assert orchestrator.running_task_slots == 16


@pytest.mark.asyncio
async def test_running_task_slots_is_zero_when_nothing_is_running(orchestrator: Any) -> None:
    """An empty pool runs no tasks at a time, which is not the same as not knowing."""
    orchestrator.list_job_instances = AsyncMock(return_value=[])
    orchestrator._initialize_pricing_info = AsyncMock()

    await orchestrator.get_job_instances()

    assert orchestrator.running_task_slots == 0


@pytest.mark.asyncio
async def test_running_task_slots_is_left_alone_when_the_pool_cant_be_seen(
    orchestrator: Any,
) -> None:
    """A listing that failed says nothing about the pool, so it must not report zero.

    Zero task slots reads downstream as a job that will never finish, when all that
    happened is that one listing failed.
    """
    orchestrator._running_task_slots = 16
    orchestrator.list_job_instances = AsyncMock(side_effect=RuntimeError("API is down"))
    orchestrator._initialize_pricing_info = AsyncMock()

    with pytest.raises(RuntimeError, match="API is down"):
        await orchestrator.get_job_instances()

    assert orchestrator.running_task_slots == 16


def test_keepalive_from_terminated_instance_is_ignored(orchestrator: Any) -> None:
    """A keep-alive that arrives after we terminated an instance doesn't revive it.

    Workers send keep-alives on a timer, so one can be in flight when its instance is
    terminated. Believing it would put a dead instance back into the health monitor's
    books, and would make the "no instance has ever checked in" abort think the startup
    script works.
    """
    orchestrator._terminated_instances.add("instance-1")

    orchestrator.record_keepalive("instance-1")

    assert "instance-1" not in orchestrator._keepalive_last_heard
    assert orchestrator._keepalive_ever_heard is False


def test_keepalive_from_live_instance_is_recorded(orchestrator: Any) -> None:
    """Instances we haven't terminated are still tracked."""
    orchestrator._terminated_instances.add("instance-1")

    orchestrator.record_keepalive("instance-2")

    assert "instance-2" in orchestrator._keepalive_last_heard
    assert orchestrator._keepalive_ever_heard is True


@pytest.mark.asyncio
async def test_terminating_an_instance_stops_its_keepalives_counting(
    orchestrator: Any,
) -> None:
    """An instance terminated for being unresponsive is remembered as gone."""
    orchestrator.record_keepalive("instance-1")

    await orchestrator._terminate_keepalive_instance(_make_instance("instance-1"))
    orchestrator.record_keepalive("instance-1")

    assert "instance-1" in orchestrator._terminated_instances
    assert "instance-1" not in orchestrator._keepalive_last_heard


def test_record_spot_termination_forgets_the_instance(
    orchestrator: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A reclaimed instance stops being watched for keep-alives and is counted."""
    orchestrator.record_keepalive("instance-1")

    with caplog.at_level(logging.INFO, logger="cloud_tasks.instance_manager.orchestrator"):
        orchestrator.record_spot_termination("instance-1")
        # A second report of the same instance says nothing more
        orchestrator.record_spot_termination("instance-1")

    assert orchestrator._spot_terminated_instances == {"instance-1"}
    assert "instance-1" not in orchestrator._keepalive_last_heard
    assert "instance-1" not in orchestrator._keepalive_first_seen
    reclaimed = [r for r in caplog.records if "reclaimed as spot capacity" in r.getMessage()]
    assert len(reclaimed) == 1

    # A keep-alive still in flight from the reclaimed instance is ignored
    orchestrator.record_keepalive("instance-1")
    assert "instance-1" not in orchestrator._keepalive_last_heard


@pytest.mark.asyncio
async def test_scaling_refills_a_pool_that_lost_instances(
    orchestrator: Any,
) -> None:
    """Losing an instance to a spot reclamation is made good on the next cycle.

    The minimum constraints describe the pool, so they are compared against the pool the
    job would have. Comparing them against the number of instances being added means a
    pool that has lost one is never refilled, because one replacement is fewer than the
    minimum size of the whole pool.
    """
    orchestrator._running = True
    orchestrator._min_instances = 4
    orchestrator._max_instances = 4
    orchestrator._run_config.min_total_cpus = None
    orchestrator._run_config.min_total_price_per_hour = None
    orchestrator._run_config.min_simultaneous_tasks = None
    orchestrator._run_config.max_simultaneous_tasks = None
    orchestrator._run_config.max_total_cpus = None
    orchestrator._run_config.max_total_price_per_hour = None
    orchestrator._get_remaining_task_count = lambda: 100
    # Three of the four instances are up; one was reclaimed
    orchestrator.get_job_instances = AsyncMock(return_value=(3, 6, 17.25, "summary"))
    orchestrator.record_spot_termination("instance-gone")

    with patch.object(orchestrator, "_provision_instances", new=AsyncMock()) as provision:
        await orchestrator._check_scaling()

    provision.assert_awaited_once_with(1)


@pytest.mark.asyncio
async def test_scaling_still_refuses_a_pool_below_the_minimum(
    orchestrator: Any,
) -> None:
    """The minimum is still enforced against the pool the job would end up with."""
    orchestrator._running = True
    orchestrator._min_instances = 4
    orchestrator._max_instances = 2
    orchestrator._run_config.min_total_cpus = None
    orchestrator._run_config.min_total_price_per_hour = None
    orchestrator._run_config.min_simultaneous_tasks = None
    orchestrator._run_config.max_simultaneous_tasks = None
    orchestrator._run_config.max_total_cpus = None
    orchestrator._run_config.max_total_price_per_hour = None
    orchestrator._get_remaining_task_count = lambda: 100
    orchestrator.get_job_instances = AsyncMock(return_value=(0, 0, 0.0, "summary"))

    with patch.object(orchestrator, "_provision_instances", new=AsyncMock()) as provision:
        await orchestrator._check_scaling()

    provision.assert_not_awaited()


@pytest.mark.asyncio
async def test_scaling_starts_nothing_when_the_instance_listing_fails(
    orchestrator: Any,
) -> None:
    """A pass that cannot see the pool provisions nothing at all.

    Every budget the pass computes is the configured maximum less what is already
    running, so an unreadable pool is one it would size from zero and duplicate --
    and duplicate again every interval the listing keeps failing.
    """
    orchestrator._running = True
    orchestrator._min_instances = 0
    orchestrator._max_instances = 25
    orchestrator._run_config.min_total_cpus = None
    orchestrator._run_config.min_total_price_per_hour = None
    orchestrator._run_config.min_simultaneous_tasks = None
    orchestrator._run_config.max_simultaneous_tasks = None
    orchestrator._run_config.max_total_cpus = None
    orchestrator._run_config.max_total_price_per_hour = None
    orchestrator._get_remaining_task_count = lambda: 10_000
    orchestrator.get_job_instances = AsyncMock(side_effect=RuntimeError("404 disk not found"))

    with patch.object(orchestrator, "_provision_instances", new=AsyncMock()) as provision:
        await orchestrator._check_scaling()

    provision.assert_not_awaited()


@pytest.mark.asyncio
async def test_scaling_says_why_it_started_nothing(
    orchestrator: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """The skipped pass is reported, so a pool that stops growing has a reason in the log."""
    orchestrator._running = True
    orchestrator._max_instances = 25
    orchestrator._get_remaining_task_count = lambda: 10_000
    orchestrator.get_job_instances = AsyncMock(side_effect=RuntimeError("404 disk not found"))

    with caplog.at_level(logging.ERROR):
        with patch.object(orchestrator, "_provision_instances", new=AsyncMock()):
            await orchestrator._check_scaling()

    assert any("without instance information" in record.message for record in caplog.records)


@pytest.mark.asyncio
async def test_local_credentials_warning_is_shown_and_can_be_declined(
    orchestrator: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A credential that won't last the job is called out before any instance is started."""
    orchestrator._instance_manager.local_credential_warning = Mock(
        return_value="These credentials expire.\nUse a service account."
    )

    with patch("sys.stdin.isatty", return_value=True), patch("builtins.input", return_value="no"):
        with caplog.at_level(logging.WARNING, logger="cloud_tasks.instance_manager.orchestrator"):
            with pytest.raises(RuntimeError, match="will not last the job"):
                await orchestrator._check_local_credentials()

    logged = "\n".join(record.getMessage() for record in caplog.records)
    assert "These credentials expire." in logged
    assert "Use a service account." in logged


@pytest.mark.asyncio
async def test_local_credentials_warning_can_be_accepted(
    orchestrator: Any,
) -> None:
    """Answering yes gets on with the job."""
    orchestrator._instance_manager.local_credential_warning = Mock(return_value="expiring")

    with patch("sys.stdin.isatty", return_value=True), patch("builtins.input", return_value="yes"):
        await orchestrator._check_local_credentials()


@pytest.mark.asyncio
async def test_local_credentials_warning_does_not_block_a_non_interactive_run(
    orchestrator: Any,
) -> None:
    """Nothing is there to answer the question when the job is started by a script."""
    orchestrator._instance_manager.local_credential_warning = Mock(return_value="expiring")

    with patch("sys.stdin.isatty", return_value=False), patch("builtins.input") as mock_input:
        await orchestrator._check_local_credentials()

    mock_input.assert_not_called()


@pytest.mark.asyncio
async def test_no_credentials_warning_asks_nothing(orchestrator: Any) -> None:
    """Credentials that will last the job are not worth interrupting anyone about."""
    orchestrator._instance_manager.local_credential_warning = Mock(return_value=None)

    with patch("sys.stdin.isatty", return_value=True), patch("builtins.input") as mock_input:
        await orchestrator._check_local_credentials()

    mock_input.assert_not_called()


def _configure_run(orchestrator, **fields) -> None:
    """Give the orchestrator a real RunConfig, since vars() of a mock has no fields.

    Parameters:
        orchestrator: The orchestrator under test
        **fields: RunConfig fields to set
    """
    orchestrator._run_config = RunConfig(**fields)
    _wire_sync_instance_manager_methods(orchestrator)


def _wire_sync_instance_manager_methods(orchestrator) -> None:
    """Give the mocked instance manager the real synchronous capacity calculations.

    effective_cpus_per_task and tasks_per_instance are synchronous on the real interface,
    so an AsyncMock would hand back coroutines. What the orchestrator derives from them is
    what these tests are about, so they run the real implementations.

    Parameters:
        orchestrator: The orchestrator under test
    """

    def effective_cpus_per_task(instance_info, constraints=None):
        """Work out the vCPUs per task the way a real instance manager would.

        Parameters:
            instance_info: Instance type attributes
            constraints: Constraint dict, or None

        Returns:
            float: vCPUs per task, from the real InstanceManager implementation.
        """
        return InstanceManager.effective_cpus_per_task(
            orchestrator._instance_manager, instance_info, constraints
        )

    def tasks_per_instance(instance_info, constraints=None):
        """Work out the tasks per instance the way a real instance manager would.

        Parameters:
            instance_info: Instance type attributes
            constraints: Constraint dict, or None

        Returns:
            int: Tasks per instance, from the real InstanceManager implementation.
        """
        return InstanceManager.tasks_per_instance(
            orchestrator._instance_manager, instance_info, constraints
        )

    orchestrator._instance_manager.effective_cpus_per_task = Mock(
        side_effect=effective_cpus_per_task
    )
    orchestrator._instance_manager.tasks_per_instance = Mock(side_effect=tasks_per_instance)
    # A property on the real interface, and provider-specific: these tests model GCP, where
    # a reclaimed spot instance is left TERMINATED rather than deleted
    orchestrator._instance_manager.restartable_states = ("stopped", "terminated")


def test_instance_table_counts_the_tasks_the_instances_can_run(
    orchestrator: Any,
) -> None:
    """Each row says how many tasks that instance can run, and the total is the capacity."""
    _configure_run(orchestrator, cpus_per_task=4)
    orchestrator._all_instance_info = {"n1-standard-2": {"vcpu": 32, "mem_gb": 128}}

    table, _num, cpus, _price = orchestrator._build_instance_table(
        [_make_instance("one"), _make_instance("two")]
    )

    rows = _instance_rows(table.split("\n"))
    # 32 vCPUs at 4 per task is 8 tasks on each of the two instances
    one = [cell.strip() for cell in rows[_short_id("one")].strip().strip("│").split("│")]
    assert one[4] == "8"
    totals = next(line for line in table.split("\n") if "TOTAL" in line)
    assert "16" in totals
    assert "16 task(s) can run at once" in table
    assert "at 4 vCPU(s) per task" in table


def test_instance_table_task_count_respects_tasks_per_instance_limits(
    orchestrator: Any,
) -> None:
    """max_tasks_per_instance bounds the capacity the table reports."""
    _configure_run(orchestrator, cpus_per_task=1, max_tasks_per_instance=3)
    orchestrator._all_instance_info = {"n1-standard-2": {"vcpu": 32, "mem_gb": 128}}

    table, _num, _cpus, _price = orchestrator._build_instance_table([_make_instance("one")])

    assert "3 task(s) can run at once" in table


def test_instance_table_says_when_cpus_per_task_was_raised_for_memory(
    orchestrator: Any,
) -> None:
    """With allow_cpu_wasting the vCPUs per task is not what the configuration asked for."""
    _configure_run(orchestrator, cpus_per_task=1, min_memory_per_task=32, allow_cpu_wasting=True)
    # 8 GB per vCPU, so a 32 GB task needs 4 vCPUs and only 8 tasks fit
    orchestrator._all_instance_info = {"n1-standard-2": {"vcpu": 32, "mem_gb": 256}}
    orchestrator._optimal_instance_info = {"vcpu": 32, "mem_gb": 256}

    table, _num, _cpus, _price = orchestrator._build_instance_table([_make_instance("one")])

    assert "8 task(s) can run at once" in table
    assert "at 4 vCPU(s) per task" in table
    assert "cpus_per_task is 1" in table


@pytest.mark.asyncio
async def test_provision_restarts_stopped_instances_before_creating_new_ones(
    orchestrator: Any,
) -> None:
    """A stopped instance is cheaper and faster to bring back than a replacement for it."""
    orchestrator.list_job_instances = AsyncMock(
        return_value=[
            _make_instance("running-1"),
            _make_instance("stopped-1", state="terminated"),
            _make_instance("stopped-2", state="stopped"),
        ]
    )
    orchestrator._instance_manager.restart_instance = AsyncMock()
    orchestrator._instance_manager.start_instance = AsyncMock(
        return_value=("new-1", "us-central1-a")
    )
    orchestrator._generate_worker_startup_script = MagicMock(return_value="#!/bin/bash\n")

    instance_ids = await orchestrator._provision_instances(3)

    assert instance_ids == ["stopped-1", "stopped-2", "new-1"]
    assert [
        call.args[0] for call in orchestrator._instance_manager.restart_instance.await_args_list
    ] == ["stopped-1", "stopped-2"]
    # Only the one instance the restarts couldn't supply is created
    orchestrator._instance_manager.start_instance.assert_awaited_once()


@pytest.mark.asyncio
async def test_provision_creates_nothing_when_restarts_cover_the_shortfall(
    orchestrator: Any,
) -> None:
    """Restarting is provisioning; it isn't done on top of creating the same instances again."""
    orchestrator.list_job_instances = AsyncMock(
        return_value=[_make_instance("stopped-1", state="terminated")]
    )
    orchestrator._instance_manager.restart_instance = AsyncMock()
    orchestrator._instance_manager.start_instance = AsyncMock()
    orchestrator._generate_worker_startup_script = MagicMock(return_value="#!/bin/bash\n")

    instance_ids = await orchestrator._provision_instances(1)

    assert instance_ids == ["stopped-1"]
    orchestrator._instance_manager.start_instance.assert_not_awaited()


@pytest.mark.asyncio
async def test_provision_restarts_no_more_than_the_pool_is_short_by(
    orchestrator: Any,
) -> None:
    """Restarting everything that is stopped would grow the pool past what was asked for."""
    orchestrator.list_job_instances = AsyncMock(
        return_value=[
            _make_instance("stopped-1", state="terminated"),
            _make_instance("stopped-2", state="terminated"),
            _make_instance("stopped-3", state="terminated"),
        ]
    )
    orchestrator._instance_manager.restart_instance = AsyncMock()
    orchestrator._instance_manager.start_instance = AsyncMock()
    orchestrator._generate_worker_startup_script = MagicMock(return_value="#!/bin/bash\n")

    instance_ids = await orchestrator._provision_instances(2)

    assert instance_ids == ["stopped-1", "stopped-2"]
    assert orchestrator._instance_manager.restart_instance.await_count == 2


@pytest.mark.asyncio
async def test_provision_does_not_create_where_a_stopped_instance_would_not_restart(
    orchestrator: Any,
) -> None:
    """A zone that won't give an instance back has no capacity for a new one either."""
    orchestrator.list_job_instances = AsyncMock(
        return_value=[_make_instance("stopped-1", state="terminated", zone="us-central1-a")]
    )
    orchestrator._instance_manager.restart_instance = AsyncMock(
        side_effect=RuntimeError("ZONE_RESOURCE_POOL_EXHAUSTED")
    )
    orchestrator._instance_manager.start_instance = AsyncMock(
        return_value=("new-1", "us-central1-b")
    )
    orchestrator._generate_worker_startup_script = MagicMock(return_value="#!/bin/bash\n")

    instance_ids = await orchestrator._provision_instances(1)

    assert instance_ids == ["new-1"]
    assert orchestrator._instance_manager.start_instance.await_args[1]["exclude_zones"] == {
        "us-central1-a"
    }


@pytest.mark.asyncio
async def test_provision_only_excludes_zones_holding_the_type_it_would_create(
    orchestrator: Any,
) -> None:
    """A stopped instance of some other type says nothing about the type this job creates."""
    orchestrator.list_job_instances = AsyncMock(
        return_value=[
            _make_instance(
                "other-type", state="terminated", zone="us-central1-a", instance_type="n2-highmem-4"
            )
        ]
    )
    orchestrator._instance_manager.restart_instance = AsyncMock(side_effect=RuntimeError("no"))
    orchestrator._instance_manager.start_instance = AsyncMock(
        return_value=("new-1", "us-central1-a")
    )
    orchestrator._generate_worker_startup_script = MagicMock(return_value="#!/bin/bash\n")

    await orchestrator._provision_instances(1)

    assert orchestrator._instance_manager.start_instance.await_args[1]["exclude_zones"] == set()


@pytest.mark.asyncio
async def test_provision_excludes_zones_of_stopped_instances_it_had_no_room_to_restart(
    orchestrator: Any,
) -> None:
    """A zone already holding a stopped instance gets that one back before it gets a new one."""
    orchestrator.list_job_instances = AsyncMock(
        return_value=[
            _make_instance("stopped-a", state="terminated", zone="us-central1-a"),
            _make_instance("stopped-b", state="terminated", zone="us-central1-b"),
        ]
    )

    async def restart(instance_id, zone=None):
        if instance_id == "stopped-a":
            raise RuntimeError("ZONE_RESOURCE_POOL_EXHAUSTED")

    orchestrator._instance_manager.restart_instance = AsyncMock(side_effect=restart)
    orchestrator._instance_manager.start_instance = AsyncMock(
        return_value=("new-1", "us-central1-c")
    )
    orchestrator._generate_worker_startup_script = MagicMock(return_value="#!/bin/bash\n")

    instance_ids = await orchestrator._provision_instances(2)

    assert instance_ids == ["stopped-b", "new-1"]
    assert orchestrator._instance_manager.start_instance.await_args[1]["exclude_zones"] == {
        "us-central1-a"
    }


@pytest.mark.asyncio
async def test_restarted_instance_is_alive_again_for_keep_alive_purposes(
    orchestrator: Any,
) -> None:
    """An instance that comes back must have its keep-alives counted again, not ignored."""
    orchestrator.record_spot_termination("stopped-1")
    assert "stopped-1" in orchestrator._terminated_instances

    orchestrator.list_job_instances = AsyncMock(
        return_value=[_make_instance("stopped-1", state="terminated")]
    )
    orchestrator._instance_manager.restart_instance = AsyncMock()
    orchestrator._instance_manager.start_instance = AsyncMock()
    orchestrator._generate_worker_startup_script = MagicMock(return_value="#!/bin/bash\n")

    await orchestrator._provision_instances(1)

    assert "stopped-1" not in orchestrator._terminated_instances
    assert "stopped-1" not in orchestrator._spot_terminated_instances
    orchestrator.record_keepalive("stopped-1")
    assert "stopped-1" in orchestrator._keepalive_last_heard
    # The reclamation still counts towards what happened over the job as a whole
    assert orchestrator._spot_termination_count == 1


@pytest.mark.asyncio
async def test_provision_creates_normally_when_the_instance_listing_fails(
    orchestrator: Any,
) -> None:
    """Not knowing what is stopped is no reason to stop growing the pool."""
    orchestrator.list_job_instances = AsyncMock(side_effect=RuntimeError("API is down"))
    orchestrator._instance_manager.restart_instance = AsyncMock()
    orchestrator._instance_manager.start_instance = AsyncMock(
        return_value=("new-1", "us-central1-a")
    )
    orchestrator._generate_worker_startup_script = MagicMock(return_value="#!/bin/bash\n")

    instance_ids = await orchestrator._provision_instances(1)

    assert instance_ids == ["new-1"]
    orchestrator._instance_manager.restart_instance.assert_not_awaited()


@pytest.mark.asyncio
async def test_terminate_all_instances_deletes_the_stopped_ones_too(
    orchestrator: Any,
) -> None:
    """A stopped instance keeps its disk, and its bill, until something deletes it."""
    orchestrator.list_job_instances = AsyncMock(
        return_value=[
            _make_instance("running-1"),
            _make_instance("starting-1", state="starting"),
            _make_instance("stopping-1", state="stopping"),
            _make_instance("stopped-1", state="stopped"),
            _make_instance("reclaimed-1", state="terminated"),
        ]
    )
    orchestrator._instance_manager.terminate_instance = AsyncMock()

    await orchestrator.terminate_all_instances()

    terminated = {
        call.args[0] for call in orchestrator._instance_manager.terminate_instance.await_args_list
    }
    assert terminated == {
        "running-1",
        "starting-1",
        "stopping-1",
        "stopped-1",
        "reclaimed-1",
    }


def _incomplete_listing() -> IncompleteInstanceListError:
    """A listing in which zone b could not be read and zone a held one instance."""
    return IncompleteInstanceListError(
        [_make_instance("in-zone-a")], {"us-central1-b": RuntimeError("permission denied")}
    )


@pytest.mark.asyncio
async def test_stop_terminates_the_instances_of_the_zones_it_could_list(
    orchestrator: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A zone that can't be listed doesn't stop shutdown deleting the instances found."""
    orchestrator._running = True
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        side_effect=_incomplete_listing()
    )
    orchestrator._instance_manager.terminate_instance = AsyncMock()

    with caplog.at_level(logging.ERROR):
        await orchestrator.stop()

    orchestrator._instance_manager.terminate_instance.assert_awaited_once_with(
        "in-zone-a", "us-central1-a"
    )
    assert "us-central1-b: permission denied" in caplog.text
    assert "deleted by hand" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("running", [True, False], ids=["running", "status-only"])
async def test_list_job_instances_is_strict_outside_teardown(
    orchestrator: Any, running: bool
) -> None:
    """Outside teardown, a listing missing a zone is an error, not a smaller pool.

    That holds for a stopped orchestrator too, such as the one the status command uses,
    which would otherwise report the instances of an unreadable zone as not there.
    """
    orchestrator._running = running
    orchestrator._instance_manager.list_running_instances = AsyncMock(
        side_effect=_incomplete_listing()
    )

    with pytest.raises(IncompleteInstanceListError, match="us-central1-b"):
        await orchestrator.list_job_instances()
    assert not orchestrator._tearing_down


@pytest.mark.asyncio
async def test_terminate_all_instances_survives_one_that_will_not_go(
    orchestrator: Any,
) -> None:
    """One instance refusing to be deleted must not leave the rest of them running."""
    orchestrator.list_job_instances = AsyncMock(
        return_value=[
            _make_instance("running-1"),
            _make_instance("stuck", state="terminated"),
            _make_instance("running-2"),
        ]
    )

    async def terminate(instance_id, zone=None):
        if instance_id == "stuck":
            raise RuntimeError("still deleting")

    orchestrator._instance_manager.terminate_instance = AsyncMock(side_effect=terminate)

    await orchestrator.terminate_all_instances()

    terminated = {
        call.args[0] for call in orchestrator._instance_manager.terminate_instance.await_args_list
    }
    assert terminated == {"running-1", "stuck", "running-2"}
    # The ones that did go are off the books; the one that didn't is not
    assert "running-1" in orchestrator._terminated_instances
    assert "stuck" not in orchestrator._terminated_instances


@pytest.mark.asyncio
async def test_terminate_all_instances_goes_at_every_instance_at_once(
    orchestrator: Any,
) -> None:
    """Terminating is what a user waits through at the end of a job, so it isn't batched.

    Each termination takes the provider the better part of a minute, so a concurrency limit
    turns the wait into that many minutes of paying for instances already finished with.
    """
    count = 25  # Comfortably more than any per-batch limit that used to apply
    orchestrator.list_job_instances = AsyncMock(
        return_value=[_make_instance(f"instance-{n}") for n in range(count)]
    )

    in_flight = 0
    most_at_once = 0

    async def terminate(instance_id, zone=None):
        nonlocal in_flight, most_at_once
        in_flight += 1
        most_at_once = max(most_at_once, in_flight)
        await asyncio.sleep(0.01)
        in_flight -= 1

    orchestrator._instance_manager.terminate_instance = AsyncMock(side_effect=terminate)

    await orchestrator.terminate_all_instances()

    assert most_at_once == count


@pytest.mark.asyncio
async def test_a_deleted_instance_is_not_a_restart_candidate(
    orchestrator: Any,
) -> None:
    """An instance this job deleted is never coming back, however long it stays listed.

    AWS keeps a deleted instance in its listing for about an hour. Trying to restart one
    would fail, and a failed restart blocks new instances of that type in that zone, so the
    pool could not refill for as long as the corpse lingered.
    """
    orchestrator._instance_manager.terminate_instance = AsyncMock()
    await orchestrator._terminate_keepalive_instance(_make_instance("dead-1"))

    orchestrator.list_job_instances = AsyncMock(
        return_value=[_make_instance("dead-1", state="terminated")]
    )
    orchestrator._instance_manager.restart_instance = AsyncMock()
    orchestrator._instance_manager.start_instance = AsyncMock(
        return_value=("new-1", "us-central1-a")
    )
    orchestrator._generate_worker_startup_script = MagicMock(return_value="#!/bin/bash\n")

    instance_ids = await orchestrator._provision_instances(1)

    orchestrator._instance_manager.restart_instance.assert_not_awaited()
    assert instance_ids == ["new-1"]
    # ... and its zone is not held against the replacement either
    assert orchestrator._instance_manager.start_instance.await_args[1]["exclude_zones"] == set()


@pytest.mark.asyncio
async def test_only_the_states_the_provider_calls_restartable_are_restarted(
    orchestrator: Any,
) -> None:
    """ "terminated" is a stopped VM on GCP and a deleted one on AWS, so the provider decides."""
    orchestrator._instance_manager.restartable_states = ("stopped",)
    orchestrator.list_job_instances = AsyncMock(
        return_value=[
            _make_instance("stopped-1", state="stopped"),
            _make_instance("gone-1", state="terminated"),
        ]
    )
    orchestrator._instance_manager.restart_instance = AsyncMock()
    orchestrator._instance_manager.start_instance = AsyncMock(
        return_value=("new-1", "us-central1-a")
    )
    orchestrator._generate_worker_startup_script = MagicMock(return_value="#!/bin/bash\n")

    await orchestrator._provision_instances(2)

    restarted = [
        call.args[0] for call in orchestrator._instance_manager.restart_instance.await_args_list
    ]
    assert restarted == ["stopped-1"]


@pytest.mark.asyncio
async def test_a_termination_that_fails_is_retried_and_then_reported(
    orchestrator: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """An instance that would not go is still running and still being billed for."""
    orchestrator._TERMINATION_RETRY_DELAY = 0.0
    orchestrator.list_job_instances = AsyncMock(
        return_value=[_make_instance("stubborn"), _make_instance("fine")]
    )

    attempts = 0

    async def terminate(instance_id, zone=None):
        nonlocal attempts
        if instance_id == "stubborn":
            attempts += 1
            raise RuntimeError("RateLimitExceeded")

    orchestrator._instance_manager.terminate_instance = AsyncMock(side_effect=terminate)

    with caplog.at_level(logging.ERROR):
        await orchestrator.terminate_all_instances()

    assert attempts == 1 + orchestrator._TERMINATION_RETRIES
    logged = "\n".join(record.getMessage() for record in caplog.records)
    assert "stubborn" in logged
    assert "still" in logged


@pytest.mark.asyncio
async def test_an_instance_without_a_zone_still_terminates(
    orchestrator: Any,
) -> None:
    """Not every provider reports a zone, and a missing one must not abort the deletion."""
    instance = _make_instance("no-zone")
    del instance["zone"]
    orchestrator.list_job_instances = AsyncMock(return_value=[instance])
    orchestrator._instance_manager.terminate_instance = AsyncMock()

    await orchestrator.terminate_all_instances()

    orchestrator._instance_manager.terminate_instance.assert_awaited_once_with("no-zone", None)


@pytest.mark.asyncio
async def test_a_failed_instance_creation_is_one_line_with_the_traceback_at_debug(
    orchestrator: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A zone with no capacity is routine: the error is one line, the traceback debug only."""
    import logging

    orchestrator._optimal_instance_info = {
        "name": "n2-standard-4",
        "boot_disk_type": "pd-balanced",
        "boot_disk_iops": None,
        "boot_disk_throughput": None,
        "zone": "us-central1-*",
        "boot_disk_gb": 10,
    }
    orchestrator._image_uri = "image"
    orchestrator._instance_manager.start_instance = AsyncMock(
        side_effect=RuntimeError("503 ZONE_RESOURCE_POOL_EXHAUSTED")
    )

    with caplog.at_level(logging.DEBUG):
        created = await orchestrator._create_instances(
            1, "#!/bin/bash", asyncio.Semaphore(1), set()
        )

    assert created == []
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert [r.getMessage() for r in errors] == [
        "Failed to start instance: 503 ZONE_RESOURCE_POOL_EXHAUSTED"
    ]
    assert errors[0].exc_info is None
    assert any(r.levelno == logging.DEBUG and r.exc_info for r in caplog.records)
