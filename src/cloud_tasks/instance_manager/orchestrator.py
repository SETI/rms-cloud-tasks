"""
Instance Orchestrator core module.
"""

import asyncio
import logging
import sys
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any, TypedDict, cast

from prettytable import PrettyTable, TableStyle

from ..common.base import IncompleteInstanceListError
from ..common.config import Config
from ..common.logging_config import LOG_TEXT_WIDTH, wrap_log_text
from ..queue_manager import QueueManager, create_queue
from . import create_instance_manager
from .instance_manager import InstanceManager

# Notes:
# - Instance selection constraints
# - # Instance constraints
# - Environment variables set in startup script
# - Startup script is required
# - Image is required (set default?)


class PriceInfo(TypedDict, total=False):
    """Per-instance price info. All numeric fields are in USD per hour unless noted.

    total_price is the total instance price (USD/hour). per_cpu_price is the price per vCPU
    (USD/hour); cpu_price is the total CPU component (per_cpu_price * cpu_count). mem_price,
    boot_disk_price, and local_ssd_price are component costs in USD/hour. Keys may be absent
    or None when data is unavailable.
    """

    total_price: float | None
    per_cpu_price: float | None
    cpu_price: float | None
    mem_price: float | None
    boot_disk_price: float | None
    local_ssd_price: float | None
    zone: str | None


class InstanceOrchestrator:
    """
    Class that manages a pool of worker instances based on queue status.
    Determines when to scale up (start new instances) and down (terminate instances).
    """

    _DEFAULT_BOOT_DISK_SIZE_PER_CPU_GB = 10
    _DEFAULT_SCALING_CHECK_INTERVAL = 60.0
    _DEFAULT_BOOT_DISK_TYPE = "pd-balanced"
    # Sentinel for max_allowed_instances when --max-instances is not set (no limit).
    _MAX_ALLOWED_INSTANCES_SENTINEL = 999999
    # How long to wait after an instance is started for its first keep-alive event
    _DEFAULT_KEEPALIVE_STARTUP_TIMEOUT = 600.0
    # How long to wait after a keep-alive event for the next one
    _DEFAULT_KEEPALIVE_TIMEOUT = 300.0
    # Without a configured keepalive_max_startup_failures, the job is aborted after this
    # many startup failures in a row for each instance in the largest pool seen, and
    # after no fewer than _MIN_DEFAULT_MAX_STARTUP_FAILURES
    _DEFAULT_MAX_STARTUP_FAILURES_PER_INSTANCE = 3
    _MIN_DEFAULT_MAX_STARTUP_FAILURES = 10
    # How often to check for overdue keep-alive events; each check lists the job's
    # instances, so this is kept coarse (the timeouts are minutes) to limit the extra
    # provider API load on top of the scaling loop's own instance listing
    _KEEPALIVE_CHECK_INTERVAL = 60.0
    # How many further attempts a termination that failed is given, and the base delay
    # between them (multiplied by the attempt number, so it backs off). The usual cause is
    # the provider throttling a large pool's worth of requests, which passes on its own.
    _TERMINATION_RETRIES = 3
    _TERMINATION_RETRY_DELAY = 5.0
    # The order instances are listed in, from the ones doing the work to the ones that have
    # stopped doing it. A table read while a job is running is nearly always being read to
    # find out what is working now, so that goes at the top; anything on its way out is
    # context for why the pool is the size it is. States a provider reports that aren't
    # listed here sort last, in name order.
    _INSTANCE_STATE_ORDER = ("running", "starting", "stopping", "stopped", "terminated")
    # How much of an instance ID the instance table shows; see _short_instance_id
    _SHORT_INSTANCE_ID_CHARS = 5

    def __init__(
        self,
        config: Config,
        *,
        dry_run: bool | None = False,
        auto_terminate_on_empty: bool | None = True,
        get_remaining_task_count: Callable[[], int] | None = None,
    ) -> None:
        """
        Initialize the instance orchestrator.

        Parameters:
            config: Configuration object containing all settings.
            dry_run: If True, don't actually create or terminate instances
            auto_terminate_on_empty: If True, automatically terminate instances when queue
                is empty for instance_termination_delay seconds. If False, instances will
                continue running until stop() is called externally.
            get_remaining_task_count: Optional callable that returns the number of remaining
                tasks (tasks not in terminal state). If None, falls back to queue depth.
        """
        self._logger = logging.getLogger(__name__)
        self._logger.debug("Initializing InstanceOrchestrator")

        self._config = config
        self._dry_run = dry_run
        self._auto_terminate_on_empty = auto_terminate_on_empty
        self._get_remaining_task_count = get_remaining_task_count

        self._provider = self._config.provider

        provider_config = self._config.get_provider_config()
        self._provider_config = provider_config
        if not provider_config.job_id:
            raise ValueError("job_id must be specified")
        self._job_id = provider_config.job_id

        if not provider_config.queue_name:
            # This should have been derived in get_provider_config if job_id was present
            raise ValueError("queue_name is missing - this should not happen")
        self._queue_name = provider_config.queue_name

        # Extract run configuration (assuming config.run is populated)
        self._run_config = self._config.run
        if not self._run_config:
            raise ValueError("Run configuration section is missing - this should not happen")

        self._task_queue: QueueManager | None = None

        # TODO: Add scale_up/down_thresholds to RunConfig?
        # self._scale_up_threshold = 10  # Default or fetch from config if added
        # self._scale_down_threshold = 2  # Default or fetch from config if added

        # Region/Location. The config allows one zone or several; normalizing here means
        # the rest of the orchestrator only ever deals with a list.
        self._region = provider_config.region
        self._zones = InstanceManager.normalize_zones(provider_config.zone)

        # Will be initialized in start()
        self._instance_manager: InstanceManager | None = None
        self._optimal_instance_info: dict[str, Any] | None = None
        self._optimal_instance_boot_disk_size: int | None = None
        self._optimal_instance_num_tasks: int | None = None
        self._image_uri: str | None = None
        self._all_instance_info: dict[str, dict[str, Any]] | None = None
        self._pricing_info: dict[str, dict[str, dict[str, PriceInfo | None]]] | None = None

        # Empty queue tracking for scale-down
        self._empty_queue_since = None
        self._instance_termination_delay = self._run_config.instance_termination_delay
        self._scaling_task: asyncio.Task[None] | None = None

        # Keep-alive tracking for detecting failed or crashed instances
        startup_timeout = self._run_config.keepalive_startup_timeout
        self._keepalive_startup_timeout: float = (
            float(startup_timeout)
            if startup_timeout is not None
            else self._DEFAULT_KEEPALIVE_STARTUP_TIMEOUT
        )
        keepalive_timeout = self._run_config.keepalive_timeout
        self._keepalive_timeout: float = (
            float(keepalive_timeout)
            if keepalive_timeout is not None
            else self._DEFAULT_KEEPALIVE_TIMEOUT
        )
        # Maps instance ID to the time we last received a keep-alive event from it
        self._keepalive_last_heard: dict[str, float] = {}
        # Maps instance ID to the time we first saw it in the running instance list
        self._keepalive_first_seen: dict[str, float] = {}
        # Whether any instance has ever sent a keep-alive event
        self._keepalive_ever_heard = False
        self._keepalive_task: asyncio.Task[None] | None = None
        # Set when keep-alive monitoring determined no instance ever started properly
        self._keepalive_abort_reason: str | None = None
        # The most startup failures in a row before the job is aborted; None for the
        # default, which depends on the size of the pool, and 0 for no limit
        self._keepalive_max_startup_failures: int | None = (
            self._run_config.keepalive_max_startup_failures
        )
        # Instances terminated for never sending their first keep-alive since an instance
        # last sent one: those wedged in the provider's starting state, and those that
        # booted and stayed silent. Without a limit on these, a startup script that stops
        # working partway through a job, or a provider that never boots an instance,
        # would have the pool replaced forever, an instance at a time.
        self._startup_failures_wedged = 0
        self._startup_failures_silent = 0
        # Instances being terminated for failing to start, whose keep-alives don't count
        # as a successful startup unless the termination fails
        self._startup_terminations_pending: set[str] = set()
        # Untracked instances whose first keep-alive has already reset the count of startup
        # failures, so that the same keep-alive does not reset it again
        self._startup_credited: set[str] = set()
        # The most running or starting instances the keep-alive monitor has seen at once
        self._largest_pool_seen = 0
        # Instances this orchestrator has terminated. A worker can send a keep-alive
        # moments before its instance goes away, and that event can arrive after the
        # termination; taking it at face value would put a dead instance back into the
        # health monitor's books and, worse, make _keepalive_ever_heard true on the
        # strength of an instance that no longer exists.
        self._terminated_instances: set[str] = set()
        # Instances this orchestrator actually asked the provider to delete. A subset of the
        # set above, which also holds instances that are merely on their way out: a spot
        # instance being reclaimed stops sending useful keep-alives but is exactly the kind
        # of instance worth restarting, whereas one we deleted is never coming back and must
        # not be treated as a restart candidate while the provider still lists it.
        self._deleted_instances: set[str] = set()
        # Instances currently known to have been reclaimed by the provider as spot
        # capacity. The scaling loop replaces them like any other missing instance; an
        # instance leaves this set if it is later restarted, so that a second reclamation of
        # the same instance is noticed rather than swallowed as a duplicate.
        self._spot_terminated_instances: set[str] = set()
        # How many reclamations have happened over the whole job, which is what explains a
        # pool that keeps shrinking; the set above only holds the ones outstanding now.
        self._spot_termination_count = 0
        # Tasks the pool could be running at once as of the last time its instances were
        # listed, or None before the first listing. Read by whoever is estimating how long
        # the remaining tasks will take, which needs to know how many of them run at once.
        self._running_task_slots: int | None = None

        # Initialize lock for instance creation
        self._instance_creation_lock = asyncio.Lock()

        # Initialize running state
        self._running = False

        # True while stop() is deleting the job's instances, when a listing that misses
        # some zones is still worth acting on (see list_job_instances)
        self._tearing_down = False

        # Initialize last scaling time
        self._last_scaling_time = None

        # Set check interval for scaling loop
        scaling_interval = self._run_config.scaling_check_interval
        self._scaling_check_interval: float = (
            float(scaling_interval)
            if scaling_interval is not None
            else self._DEFAULT_SCALING_CHECK_INTERVAL
        )

        # Maximum number of instances to create in parallel
        self._min_instances = self._run_config.min_instances
        self._max_instances = self._run_config.max_instances
        self._start_instance_max_threads = 10

        # Initialize thread pool for parallel instance creation
        self._thread_pool = ThreadPoolExecutor(max_workers=self._start_instance_max_threads)

        self._logger.info("Provider configuration:")
        self._logger.info(f"  Provider: {self._provider}")
        self._logger.info(f"  Region: {self._region}")
        self._logger.info(f"  Zone(s): {', '.join(self._zones) or None}")
        self._logger.info(f"  Job ID: {self._job_id}")
        self._logger.info(f"  Queue: {self._queue_name}")
        self._logger.info("Instance type selection constraints:")
        if self._run_config.instance_types is None:
            self._logger.info("  Instance types: None")
        else:
            inst_types_str = ", ".join(self._run_config.instance_types)
            self._logger.info(f"  Instance types: {inst_types_str}")
        self._logger.info(f"  CPUs: {self._run_config.min_cpu} to {self._run_config.max_cpu}")
        self._logger.info(
            f"  Memory: {self._run_config.min_total_memory} to "
            f"{self._run_config.max_total_memory} GB"
        )
        self._logger.info(
            f"  Memory per CPU: {self._run_config.min_memory_per_cpu} to "
            f"{self._run_config.max_memory_per_cpu} GB"
        )
        if self._run_config.boot_disk_types is None:
            self._logger.info("  Boot disk types: None")
        else:
            self._logger.info(f"  Boot disk types: {', '.join(self._run_config.boot_disk_types)}")
        self._logger.info(f"  Boot disk total size: {self._run_config.total_boot_disk_size} GB")
        self._logger.info(f"  Boot disk base size: {self._run_config.boot_disk_base_size} GB")
        self._logger.info(f"  Boot disk per CPU: {self._run_config.boot_disk_per_cpu} GB")
        self._logger.info(f"  Boot disk per task: {self._run_config.boot_disk_per_task} GB")
        self._logger.info(
            f"  Local SSD: {self._run_config.min_local_ssd} to {self._run_config.max_local_ssd} GB"
        )
        self._logger.info(
            f"  Local SSD per CPU: {self._run_config.min_local_ssd_per_cpu} to "
            f"{self._run_config.max_local_ssd_per_cpu} GB"
        )
        self._logger.info(
            f"  Local SSD per task: {self._run_config.min_local_ssd_per_task} to "
            f"{self._run_config.max_local_ssd_per_task} GB"
        )
        self._logger.info("Number of instances constraints:")
        self._logger.info(f"  # Instances: {self._min_instances} to {self._max_instances}")
        self._logger.info(
            f"  Total CPUs: {self._run_config.min_total_cpus} to {self._run_config.max_total_cpus}"
        )
        self._logger.info(f"  CPUs per task: {self._run_config.cpus_per_task}")
        self._logger.info(
            f"    Tasks per instance: {self._run_config.min_tasks_per_instance} to "
            f"{self._run_config.max_tasks_per_instance}"
        )
        self._logger.info(
            f"    Simultaneous tasks: {self._run_config.min_simultaneous_tasks} to "
            f"{self._run_config.max_simultaneous_tasks}"
        )
        if self._run_config.min_total_price_per_hour is not None:
            min_price_str = f"${self._run_config.min_total_price_per_hour:.2f}"
        else:
            min_price_str = "None"
        if self._run_config.max_total_price_per_hour is not None:
            max_price_str = f"${self._run_config.max_total_price_per_hour:.2f}"
        else:
            max_price_str = "None"
        self._logger.info(f"  Total price per hour: {min_price_str} to {max_price_str}")
        if self._run_config.use_spot:
            self._logger.info("  Pricing: Spot instances")
        else:
            self._logger.info("  Pricing: On-demand instances")
        self._logger.info("Miscellaneous:")
        self._logger.info(f"  Scaling check interval: {self._scaling_check_interval} seconds")
        self._logger.info(
            f"  Instance termination delay: {self._instance_termination_delay} seconds"
        )
        self._logger.info(f"  Max runtime: {self._run_config.max_runtime} seconds")
        if self._run_config.max_memory_allowed_per_task is not None:
            self._logger.info(
                f"  Max memory allowed per task: {self._run_config.max_memory_allowed_per_task} GB"
            )
        else:
            self._logger.info("  Max memory allowed per task: No limit")
        if self._run_config.keepalive_interval is not None:
            self._logger.info(
                f"  Worker keep-alive interval: {self._run_config.keepalive_interval} seconds"
            )
        else:
            self._logger.info("  Worker keep-alive interval: worker default (60 seconds)")
        self._logger.info(
            "  Keep-alive startup timeout: "
            f"{self._keepalive_startup_timeout} seconds"
            f"{' (disabled)' if self._keepalive_startup_timeout == 0 else ''}"
        )
        self._logger.info(
            f"  Keep-alive timeout: {self._keepalive_timeout} seconds"
            f"{' (disabled)' if self._keepalive_timeout == 0 else ''}"
        )
        self._logger.info(f"  Max parallel instance creations: {self._start_instance_max_threads}")
        self._logger.info(f"  Image: {self._run_config.image}")
        self._logger.info("  Startup script:")
        if self._run_config.startup_script is None:
            self._logger.info("    None")
        else:
            for line in self._run_config.startup_script.replace("\r", "").strip().split("\n"):
                self._logger.info(f"    {line}")

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def job_id(self) -> str:
        return self._job_id

    @property
    def queue_name(self) -> str:
        return self._queue_name

    @property
    def running_task_slots(self) -> int | None:
        """Tasks the running pool can run at once, or None before its first listing.

        This is the Tasks total of the instance table, recorded as it is built so that an
        estimate of how much longer the job will take can be made without listing the
        instances a second time. It is a snapshot: it describes the pool as of the last
        scaling cycle, not as of now.
        """
        return self._running_task_slots

    @property
    def keepalive_abort_reason(self) -> str | None:
        """Reason the job was aborted by keep-alive monitoring, or None."""
        return self._keepalive_abort_reason

    def record_keepalive(self, instance_id: str, timestamp: str | None = None) -> None:
        """Record a keep-alive event received from a worker instance.

        Parameters:
            instance_id: The ID of the instance the keep-alive came from, as reported
                by the instance manager (GCP/Azure: instance name; AWS: instance ID).
            timestamp: The time the keep-alive was sent, as reported by the worker
                (informational only; the local receive time is used for timeouts so
                clock skew between machines doesn't matter).
        """
        if instance_id in self._terminated_instances:
            # In flight when we terminated the instance, or sent by a worker that hadn't
            # noticed yet. Either way the instance is gone and must not be counted as alive.
            self._logger.debug(
                f"Ignoring keep-alive from terminated instance '{instance_id}' "
                f"(sent at {timestamp})"
            )
            return
        if instance_id not in self._keepalive_last_heard:
            self._logger.info(f"Received first keep-alive event from instance '{instance_id}'")
            # Only an instance listed for this job counts as starting successfully: a worker
            # can report an ID that matches none, such as a hostname when it could not look
            # up its instance ID, and every keep-alive from it would look like a first one.
            # One not listed yet is counted when it is (see _check_keepalives).
            if (
                instance_id in self._keepalive_first_seen
                and instance_id not in self._startup_terminations_pending
            ):
                self._reset_startup_failures()
        self._logger.debug(f"Keep-alive from instance '{instance_id}' (sent at {timestamp})")
        self._keepalive_last_heard[instance_id] = time.time()
        self._keepalive_ever_heard = True

    def record_spot_termination(self, instance_id: str) -> None:
        """Record that an instance is being reclaimed as spot capacity.

        The instance is on its way out, so it is treated as terminated for keep-alive
        purposes: its remaining keep-alives, if any, describe an instance that will not be
        there on the next pass. The scaling loop notices the missing capacity and starts a
        replacement on its next cycle.

        Parameters:
            instance_id: The ID of the instance being reclaimed, as reported by the
                instance manager (GCP/Azure: instance name; AWS: instance ID).
        """
        if instance_id in self._spot_terminated_instances:
            return
        self._logger.info(
            f"Instance '{instance_id}' is being reclaimed as spot capacity; it will be "
            "restarted, or replaced, on the next scaling cycle"
        )
        self._spot_termination_count += 1
        self._spot_terminated_instances.add(instance_id)
        self._terminated_instances.add(instance_id)
        self._keepalive_first_seen.pop(instance_id, None)
        self._keepalive_last_heard.pop(instance_id, None)
        self._startup_credited.discard(instance_id)

    def _generate_worker_startup_script(self) -> str:
        """
        Generate a startup script for worker instances.

        Returns:
            Shell script for instance startup
        """
        gcp_supplement = ""
        if self._provider == "GCP":
            project_id = getattr(self._provider_config, "project_id", "") or ""
            gcp_supplement = f"""\
export RMS_CLOUD_TASKS_PROJECT_ID={project_id}
"""

        if self._optimal_instance_info is None:
            raise RuntimeError("_optimal_instance_info is not set")
        if self._optimal_instance_boot_disk_size is None:
            raise RuntimeError("_optimal_instance_boot_disk_size is not set")
        if self._optimal_instance_num_tasks is None:
            raise RuntimeError("_optimal_instance_num_tasks is not set")
        keepalive_supplement = ""
        if self._run_config.keepalive_interval is not None:
            keepalive_supplement = f"""\
export RMS_CLOUD_TASKS_KEEPALIVE_INTERVAL={self._run_config.keepalive_interval}
"""

        max_memory_supplement = ""
        if self._run_config.max_memory_allowed_per_task is not None:
            max_memory_supplement = f"""\
export RMS_CLOUD_TASKS_MAX_MEMORY_ALLOWED_PER_TASK={self._run_config.max_memory_allowed_per_task}
"""

        oii = self._optimal_instance_info
        supplement = f"""\
export RMS_CLOUD_TASKS_PROVIDER={self._provider}
{gcp_supplement}
export RMS_CLOUD_TASKS_JOB_ID={self._job_id}
export RMS_CLOUD_TASKS_QUEUE_NAME={self._queue_name}
export RMS_CLOUD_TASKS_EVENT_LOG_TO_QUEUE=1
export RMS_CLOUD_TASKS_INSTANCE_TYPE={oii["name"]}
export RMS_CLOUD_TASKS_INSTANCE_NUM_VCPUS={oii["vcpu"]}
export RMS_CLOUD_TASKS_INSTANCE_MEM_GB={oii["mem_gb"]}
export RMS_CLOUD_TASKS_INSTANCE_SSD_GB={oii["local_ssd_gb"]}
export RMS_CLOUD_TASKS_INSTANCE_BOOT_DISK_GB={self._optimal_instance_boot_disk_size}
export RMS_CLOUD_TASKS_INSTANCE_IS_SPOT={self._run_config.use_spot}
export RMS_CLOUD_TASKS_INSTANCE_PRICE={oii["total_price"]}
export RMS_CLOUD_TASKS_NUM_TASKS_PER_INSTANCE={self._optimal_instance_num_tasks}
export RMS_CLOUD_TASKS_MAX_RUNTIME={self._run_config.max_runtime}
export RMS_CLOUD_TASKS_RETRY_ON_EXIT={self._run_config.retry_on_exit}
export RMS_CLOUD_TASKS_RETRY_ON_EXCEPTION={self._run_config.retry_on_exception}
{keepalive_supplement}{max_memory_supplement}"""
        if not self._run_config.startup_script:
            raise RuntimeError("No startup script provided")

        ss = self._run_config.startup_script.strip()
        ss = ss.replace("\r", "")  # Remove any Windows line endings
        if ss.startswith("#!"):
            # Insert supplement after the shebang line
            ss_lines = ss.split("\n", 1)
            if not ss_lines[0].endswith("/bash"):
                msg = "Startup script uses shell other than bash; this is not supported"
                self._logger.error(msg)
                raise RuntimeError(msg)
            rest = ss_lines[1] if len(ss_lines) > 1 else ""
            ss = f"{ss_lines[0]}\n{supplement}\n{rest}"
        else:
            ss = f"{supplement}\n{ss}"

        self._logger.debug("New startup script using optimal instance type:")
        for line in ss.replace("\r", "").strip().split("\n"):
            self._logger.debug(f"    {line}")
        return ss

    async def initialize(self) -> None:
        """Initialize the orchestrator.

        This initializes the instance manager and task queue and loads the instance
        and pricing information.
        """
        if self._instance_manager is None:
            self._instance_manager = await create_instance_manager(self._config)
        if self._task_queue is None:
            self._task_queue = await create_queue(self._config)

    async def _initialize_pricing_info(self) -> None:
        """Initialize the pricing information."""
        if self._instance_manager is None:
            raise RuntimeError("Orchestrator instance manager is not initialized")
        if self._all_instance_info is None:
            # No constraints on the instance types - we want all of them so that we can analyze
            # any running instances that may already exist.
            self._all_instance_info = await self._instance_manager.get_available_instance_types()
        if self._pricing_info is None:
            # We don't want to include boot_disk_type when getting the instance prices because
            # we need the instance prices to include all possible boot disk types in case there
            # are existing running instances that uses types other than the ones currently
            # selected in the config.
            boot_disk_constraints = {
                "boot_disk_iops": self._run_config.boot_disk_iops,
                "boot_disk_throughput": self._run_config.boot_disk_throughput,
            }
            use_spot = self._run_config.use_spot if self._run_config.use_spot is not None else False
            result = await self._instance_manager.get_instance_pricing(
                self._all_instance_info,
                use_spot=use_spot,
                boot_disk_constraints=boot_disk_constraints,
            )
            self._pricing_info = cast(
                dict[str, dict[str, dict[str, PriceInfo | None]]] | None, result
            )

    async def start(self) -> None:
        """Start the orchestrator.

        This initializes the instance manager and begins monitoring.
        """
        self._logger.debug(
            f"Starting InstanceOrchestrator for {self._provider} (Job ID: {self._job_id})"
        )

        await self.initialize()

        await self._check_local_credentials()

        if self._run_config.startup_script is None:
            raise RuntimeError("startup_script is required")

        if self._region is None:
            raise RuntimeError("Region is required")

        # Get image - either custom or default
        image = self._run_config.image
        assert self._instance_manager is not None
        if image is not None:
            # If it's a full URI, use it directly
            if image.startswith("https://") or "/" in image:
                self._logger.info(f"Using image: {image}")
                self._image_uri = image
            else:
                # Assume it's a family name in one of the standard projects
                self._image_uri = await self._instance_manager.get_image_from_family(image)
                if self._image_uri is None:
                    raise RuntimeError(f'No image found for family "{image}"')
                self._logger.info(
                    f'Using most recent image from family "{image}": {self._image_uri}'
                )
        else:
            # Get default image
            self._image_uri = await self._instance_manager.get_default_image()
            if self._image_uri is None:
                raise RuntimeError("No default image found")
            self._logger.info(f"Using current default image: {self._image_uri}")

        # Get optimal instance type based on requirements from config
        optimal_instance_info = await self._instance_manager.get_optimal_instance_type(
            vars(self._run_config)
        )

        self._optimal_instance_info = optimal_instance_info

        boot_disk_type = optimal_instance_info["boot_disk_type"]

        self._logger.info(
            f"|| Selected instance type: {optimal_instance_info['name']} ({boot_disk_type}) "
            f"in {optimal_instance_info['zone']} "
            f"at ${optimal_instance_info['total_price']:.6f}/hour"
        )
        local_ssd_str = (
            f"{optimal_instance_info['local_ssd_gb']} GB local SSD"
            if optimal_instance_info["local_ssd_gb"]
            else "no local SSD"
        )
        self._logger.info(
            f"||   {optimal_instance_info['vcpu']} vCPUs, {optimal_instance_info['mem_gb']} GB RAM, "
            f"{local_ssd_str}"
        )

        # Derive the boot disk size from the constraints and the number of vCPUs in the
        # optimal instance

        boot_disk_size = optimal_instance_info["boot_disk_gb"]

        vcpu_val = optimal_instance_info.get("vcpu")
        if vcpu_val is None:
            self._logger.error(
                "optimal_instance_info has no vcpu; cannot derive boot disk or tasks",
                extra={"optimal_instance_info": optimal_instance_info},
            )
            raise ValueError("optimal instance info missing vcpu")
        vcpu = int(vcpu_val)
        if vcpu <= 0:
            self._logger.error(
                f"optimal_instance_info vcpu must be positive, got {vcpu_val}",
                extra={"optimal_instance_info": optimal_instance_info},
            )
            raise ValueError("optimal instance info vcpu must be positive")

        if boot_disk_size is None:
            self._logger.warning(
                "No boot disk size constraints provided; using default of "
                f"{self._DEFAULT_BOOT_DISK_SIZE_PER_CPU_GB} GB per CPU",
            )
            boot_disk_size = self._DEFAULT_BOOT_DISK_SIZE_PER_CPU_GB * vcpu
        else:
            self._logger.info(f"|| Derived boot disk size: {boot_disk_size} GB")
        self._optimal_instance_boot_disk_size = int(boot_disk_size)

        # Derive the number of tasks per instance from the constraints and the number of vCPUs in the
        # optimal instance
        cpus_per_task = self._instance_manager.effective_cpus_per_task(
            optimal_instance_info, vars(self._run_config)
        )
        configured_cpus_per_task = self._run_config.cpus_per_task or 1
        if cpus_per_task > configured_cpus_per_task:
            # allow_cpu_wasting is on and this instance type doesn't have enough memory per
            # vCPU to give a task its memory at the configured number of vCPUs
            self._logger.info(
                f"|| Giving each task {cpus_per_task:g} vCPUs instead of "
                f"{configured_cpus_per_task:g} so that it has the "
                f"{self._run_config.min_memory_per_task} GB of memory it requires"
            )
        num_tasks = self._tasks_per_instance(optimal_instance_info)
        self._logger.info(f"|| Derived number of tasks per instance: {num_tasks}")
        self._optimal_instance_num_tasks = num_tasks

        self._running = True

        # Begin monitoring
        await self._check_scaling()  # Do it once right now

        if self._dry_run:
            self._running = False
        else:
            self._scaling_task = asyncio.create_task(self._scaling_loop())
            if self._keepalive_startup_timeout > 0 or self._keepalive_timeout > 0:
                self._keepalive_task = asyncio.create_task(self._keepalive_monitor_loop())

    def _tasks_per_instance(self, instance_info: dict[str, Any]) -> int:
        """How many tasks an instance of this type runs at once.

        The same count the instance manager ranks instance types by, so what the table
        reports an instance will do and what the job was costed on cannot drift apart. The
        vCPUs each task gets can be more than cpus_per_task asks for when allow_cpu_wasting
        is on and the instance type has too little memory per vCPU; see
        InstanceManager.tasks_per_instance.

        Parameters:
            instance_info: Instance type attributes; "vcpu" and "mem_gb" are used

        Returns:
            int: Tasks per instance, 0 if the instance type reports no vCPUs.
        """
        vcpu = instance_info.get("vcpu")
        if not vcpu:
            return 0
        if self._instance_manager is None:
            cpus_per_task = self._run_config.cpus_per_task or 1
            return int(int(vcpu) // cpus_per_task)
        return self._instance_manager.tasks_per_instance(instance_info, vars(self._run_config))

    def _effective_cpus_per_task(self) -> float:
        """Return the vCPUs each task gets on the selected instance type.

        This is cpus_per_task unless allow_cpu_wasting has raised it to satisfy
        min_memory_per_task on the instance type that was chosen; see
        InstanceManager.effective_cpus_per_task.

        Returns:
            float: vCPUs per task, at least 1.
        """
        configured = self._run_config.cpus_per_task or 1
        if self._instance_manager is None or self._optimal_instance_info is None:
            return float(configured)
        return self._instance_manager.effective_cpus_per_task(
            self._optimal_instance_info, vars(self._run_config)
        )

    async def _check_local_credentials(self) -> None:
        """Warn, and ask whether to go on, if the local credentials will not last the job.

        Raises:
            RuntimeError: If the user answers that they don't want to continue.
        """
        if self._instance_manager is None:
            raise RuntimeError("Instance manager not initialized. Call initialize() first.")
        warning = self._instance_manager.local_credential_warning()
        if warning is None:
            return

        # Wrap the prose and box it. Lines that are already laid out, like the table of
        # roles, come back untouched, so the box has to be as wide as the widest of them
        lines = wrap_log_text(warning)
        width = max([LOG_TEXT_WIDTH, *(len(line) for line in lines)])

        banner = "*" * (width + 4)
        self._logger.warning(banner)
        for line in lines:
            self._logger.warning(f"* {line:<{width}} *")
        self._logger.warning(banner)

        if self._dry_run:
            return
        if not sys.stdin.isatty():
            # Nothing is there to answer the question; a job started from a script or a
            # scheduler must not block on it
            self._logger.warning("Not running interactively, so continuing with these credentials")
            return
        # In a thread: start() is gathered with the event monitor, so a bare input() would
        # hold the loop and stop the job's other work while the question sits unanswered
        answer = await asyncio.to_thread(
            input, "Continue with these credentials? Type 'yes' to continue: "
        )
        if answer.strip().lower() not in ("y", "yes"):
            raise RuntimeError("Aborted because the local credentials will not last the job")

    async def _scaling_loop(self) -> None:
        """Background task to periodically check scaling."""
        last_check = time.time()
        try:
            while self._running:
                try:
                    now = time.time()
                    if now - last_check > self._scaling_check_interval:
                        await self._check_scaling()
                        last_check = now
                except Exception as e:
                    self._logger.error(f"Error in scaling loop: {e}", exc_info=True)

                # Wait for next check
                await asyncio.sleep(1)
        except asyncio.CancelledError:
            # Handle task cancellation gracefully
            self._logger.info("Scaling loop cancelled")
            raise  # Re-raise to properly handle cancellation

    async def _keepalive_monitor_loop(self) -> None:
        """Background task to periodically check for overdue keep-alive events."""
        last_check = time.time()
        try:
            while self._running:
                try:
                    now = time.time()
                    if now - last_check > self._KEEPALIVE_CHECK_INTERVAL:
                        await self._check_keepalives()
                        last_check = now
                except Exception as e:
                    self._logger.error(f"Error in keep-alive monitor loop: {e}", exc_info=True)

                await asyncio.sleep(1)
        except asyncio.CancelledError:
            self._logger.info("Keep-alive monitor loop cancelled")
            raise

    def _still_awaiting_first_keepalive(self, instance_id: str) -> bool:
        """Whether an instance found overdue for its first keep-alive still is.

        _check_keepalives awaits terminations, and meanwhile the instance may send its
        first keep-alive, or be reclaimed or restarted, which clears its startup clock.
        Either way it is no longer the overdue instance this pass found.

        Parameters:
            instance_id: The ID of the instance found overdue earlier in this pass.

        Returns:
            bool: True if its startup clock is still running and it has sent no
            keep-alive.
        """
        return (
            instance_id in self._keepalive_first_seen
            and instance_id not in self._keepalive_last_heard
        )

    async def _check_keepalives(self) -> None:
        """Check all job instances for overdue keep-alive events.

        Two timeouts are enforced:

        - keepalive_startup_timeout: How long after an instance is first seen we wait
          for its first keep-alive event. If it is exceeded and no instance has ever
          sent a keep-alive, and every active instance is overdue, the startup script
          is assumed to be broken: all instances are terminated and the job is aborted
          (keepalive_abort_reason is set). If other instances are alive, only the
          overdue instance is terminated. An instance the provider still reports as
          starting at that point never booted, so it is assumed to be wedged in the
          provider: it is terminated (the scaling loop replaces it if needed) and does
          not count toward the decision to abort the job.
        - keepalive_max_startup_failures: How many instances in a row may be terminated
          for missing the startup timeout, wedged or not, with no instance sending its
          first keep-alive in between. When it is reached the job is aborted
          (keepalive_abort_reason is set), since every new instance is failing to start.
        - keepalive_timeout: How long after the most recent keep-alive event from an
          instance we wait for the next one. If it is exceeded the instance is assumed
          to have crashed and is terminated; the scaling loop will start a replacement
          if one is needed.
        """
        if self._keepalive_abort_reason is not None:
            # The job was aborted but its cleanup failed, as when listing the instances
            # raises. The abort was decided, whatever has happened to the failure count
            # since, and provisioning stays blocked until it is done, so finish it.
            async with self._instance_creation_lock:
                self._logger.warning("Retrying the cleanup of the aborted job")
                await self._abort_job_locked(self._keepalive_abort_reason)
            return

        now = time.time()

        instances = await self.list_job_instances()
        active = {
            instance["id"]: instance
            for instance in instances
            if instance["state"] in ("running", "starting")
        }
        self._largest_pool_seen = max(self._largest_pool_seen, len(active))

        # Drop tracking for instances that no longer exist (terminated by us, by the
        # scaling loop, or externally)
        for instance_id in list(self._keepalive_first_seen):
            if instance_id not in active:
                del self._keepalive_first_seen[instance_id]
        for instance_id in list(self._keepalive_last_heard):
            if instance_id not in active:
                del self._keepalive_last_heard[instance_id]
                self._startup_credited.discard(instance_id)

        startup_overdue = []
        for instance_id, instance in active.items():
            self._track_listed_instance(instance_id, now)

            last_heard = self._keepalive_last_heard.get(instance_id)
            if last_heard is None:
                silent_for = now - self._keepalive_first_seen[instance_id]
                if self._keepalive_startup_timeout > 0 and silent_for > (
                    self._keepalive_startup_timeout
                ):
                    startup_overdue.append((instance, silent_for))
            else:
                silent_for = now - last_heard
                if self._keepalive_timeout > 0 and silent_for > self._keepalive_timeout:
                    self._logger.warning(
                        f"Instance '{instance_id}' has not sent a keep-alive event in "
                        f"{silent_for:.0f} seconds (limit {self._keepalive_timeout:.0f}); "
                        "assuming it has crashed and terminating it"
                    )
                    await self._terminate_keepalive_instance(instance)

        # An instance the provider still reports as starting has never booted, so it has
        # never run the startup script and its silence says nothing about whether the
        # script works. It is wedged in the provider, not failing in our code: replace it,
        # and leave it out of the decision below about aborting the job, which would
        # otherwise blame the startup script for a capacity or provider problem.
        wedged = [(i, s) for i, s in startup_overdue if i["state"] == "starting"]
        # Crashed instances were terminated above, with awaits, and meanwhile an instance
        # may have booted and sent its first keep-alive, or been restarted with a fresh
        # startup window; it is no longer wedged, and stays in the pool
        wedged_now = [(i, s) for i, s in wedged if self._still_awaiting_first_keepalive(i["id"])]
        for instance, silent_for in wedged_now:
            self._logger.warning(
                f"Instance '{instance['id']}' is still starting {silent_for:.0f} seconds after "
                f"it was first seen (limit {self._keepalive_startup_timeout:.0f}); assuming "
                "it is wedged and terminating it"
            )
            del active[instance["id"]]
        await self._terminate_startup_failures(
            [instance for instance, _ in wedged_now], wedged=True
        )
        if await self._abort_if_too_many_startup_failures():
            return
        # The terminations above were awaited, and an instance may have sent its first
        # keep-alive or been restarted meanwhile; it is no longer a startup failure
        startup_overdue = [
            (i, s)
            for i, s in startup_overdue
            if i["state"] != "starting" and self._still_awaiting_first_keepalive(i["id"])
        ]

        if not startup_overdue:
            return

        if self._keepalive_ever_heard:
            # Other instances have started successfully, so the startup script works;
            # only these specific instances failed. Terminate them and let the scaling
            # loop start replacements if needed, unless so many have failed in a row
            # that the script, or the provider, is evidently failing every new instance.
            for instance, silent_for in startup_overdue:
                self._logger.warning(
                    f"Instance '{instance['id']}' has not sent its first keep-alive event "
                    f"{silent_for:.0f} seconds after starting "
                    f"(limit {self._keepalive_startup_timeout:.0f}); "
                    "assuming it failed to start and terminating it"
                )
            await self._terminate_startup_failures(
                [instance for instance, _ in startup_overdue], wedged=False
            )
            await self._abort_if_too_many_startup_failures()
            return

        # No instance has ever sent a keep-alive event
        num_overdue, num_active = len(startup_overdue), len(active)
        if num_overdue == num_active:
            # Every instance seen at the start of this pass is overdue. Terminations above
            # were awaited, and the scaling loop may have started or restarted instances
            # meanwhile, or may be creating one now, so the pool is looked at again before
            # the job is aborted. That is done holding the creation lock: an instance
            # being created is then listed, and none can be created between the decision
            # and the terminations.
            async with self._instance_creation_lock:
                # A wedged instance doesn't count, whether it was deleted or its deletion
                # failed. One restarted meanwhile has had its startup clock cleared and
                # does count: it may yet boot and run the startup script.
                still_wedged = {
                    i["id"] for i, _ in wedged if self._still_awaiting_first_keepalive(i["id"])
                }
                pool = {
                    instance["id"]
                    for instance in await self.list_job_instances()
                    if instance["state"] in ("running", "starting")
                    and instance["id"] not in still_wedged
                    and instance["id"] not in self._deleted_instances
                }
                if self._keepalive_ever_heard:
                    # A keep-alive arrived meanwhile; the next pass will deal with any
                    # instance that is still silent
                    return
                # An instance restarted meanwhile has a fresh startup clock, which drops
                # its tracking, so it is not overdue whatever its ID
                overdue_ids = {
                    i["id"] for i, _ in startup_overdue if i["id"] in self._keepalive_first_seen
                }
                num_overdue, num_active = len(overdue_ids & pool), len(pool)
                if num_overdue > 0 and num_overdue == num_active:
                    # Every instance failed to start; the startup script is probably
                    # broken. Terminate everything and abort the job.
                    await self._abort_job_locked(
                        f"No keep-alive event was received from any of the {num_active} "
                        f"instance(s) within {self._keepalive_startup_timeout:.0f} seconds "
                        "of startup; the startup script is probably broken"
                    )
                    return
        if num_overdue > 0:
            # Some instances are still within their startup window. Don't terminate
            # anything yet: if the startup script is broken, replacements would fail
            # too, so wait until every instance is overdue and then abort above.
            self._logger.warning(
                f"{num_overdue} of {num_active} instance(s) have not sent their "
                "first keep-alive event within "
                f"{self._keepalive_startup_timeout:.0f} seconds and no instance has ever "
                "sent one; waiting for the remaining instances before deciding whether "
                "to abort the job"
            )

    def _track_listed_instance(self, instance_id: str, now: float) -> None:
        """Start the startup clock of an instance the provider lists as active.

        If it was already being tracked, nothing changes. If its first keep-alive came
        before it was listed, or since it was restarted, it is now known to be one of
        this job's instances, and has started successfully.

        Parameters:
            instance_id: The ID of a running or starting instance of this job.
            now: The time to start its startup clock at.
        """
        if instance_id in self._keepalive_first_seen:
            return
        self._credit_untracked_startup(instance_id)
        self._startup_credited.discard(instance_id)
        self._keepalive_first_seen[instance_id] = now

    def _credit_untracked_startup(self, instance_id: str) -> None:
        """Reset the startup failures for a listed instance heard from before it was tracked.

        Each such startup resets the count once, however many times it is looked at
        before the instance is tracked.

        Parameters:
            instance_id: The ID of a running or starting instance of this job.
        """
        if self._started_before_it_was_tracked(instance_id):
            self._reset_startup_failures()
            self._startup_credited.add(instance_id)

    def _started_before_it_was_tracked(self, instance_id: str) -> bool:
        """Whether a listed instance sent its first keep-alive before it was tracked.

        Parameters:
            instance_id: The ID of a running or starting instance of this job.

        Returns:
            bool: True if it has no startup clock, as before its first listing or after a
            restart, but has been heard from, is not being terminated for failing to start,
            and has not been credited for it already.
        """
        return (
            instance_id not in self._keepalive_first_seen
            and instance_id in self._keepalive_last_heard
            and instance_id not in self._startup_terminations_pending
            and instance_id not in self._startup_credited
        )

    def _reset_startup_failures(self) -> None:
        """Clear the count of startup failures, since an instance has started successfully.

        The startup failures before it were then not every new instance failing.
        """
        self._startup_failures_wedged = 0
        self._startup_failures_silent = 0

    def _max_startup_failures(self) -> int:
        """The most startup failures in a row before the job is aborted; 0 for no limit.

        Returns:
            int: keepalive_max_startup_failures if it is configured; otherwise
            _DEFAULT_MAX_STARTUP_FAILURES_PER_INSTANCE for each instance in the largest
            pool seen, and at least _MIN_DEFAULT_MAX_STARTUP_FAILURES, so that a pool whose
            instances all fail together once is not enough.
        """
        if self._keepalive_max_startup_failures is not None:
            return self._keepalive_max_startup_failures
        return max(
            self._MIN_DEFAULT_MAX_STARTUP_FAILURES,
            self._DEFAULT_MAX_STARTUP_FAILURES_PER_INSTANCE * self._largest_pool_seen,
        )

    def _too_many_startup_failures(self) -> bool:
        """Whether as many instances in a row as the limit allows have failed to start.

        Returns:
            bool: True if there is a limit and the count of failures has reached it.
        """
        limit = self._max_startup_failures()
        failures = self._startup_failures_wedged + self._startup_failures_silent
        return limit > 0 and failures >= limit

    async def _abort_if_too_many_startup_failures(self) -> bool:
        """Abort the job if too many instances in a row have failed to start.

        Returns:
            bool: True if the job was aborted.
        """
        if not self._too_many_startup_failures():
            return False
        async with self._instance_creation_lock:
            # An instance may have sent its first keep-alive while this waited for the
            # lock, which resets the count. One that was being created meanwhile is not
            # tracked yet, which leaves its first keep-alive waiting for a check to list
            # it; list the pool now, when no instance can be created, and credit it. Its
            # startup clock is left for the check to start: a candidate restarted
            # meanwhile must not get one, or the rest of that check would take it for
            # the overdue instance it was before the restart.
            for instance in await self.list_job_instances():
                if instance["state"] in ("running", "starting"):
                    self._credit_untracked_startup(instance["id"])
            if not self._too_many_startup_failures():
                return False
            failures = self._startup_failures_wedged + self._startup_failures_silent
            limit = self._max_startup_failures()
            await self._abort_job_locked(
                f"{failures} instance(s) in a row failed to start with no instance starting "
                f"successfully in between: {self._startup_failures_wedged} never left the "
                f"provider's starting state and {self._startup_failures_silent} booted but "
                "sent no keep-alive event within "
                f"{self._keepalive_startup_timeout:.0f} seconds (limit {limit}); the startup "
                "script may be failing on new instances, or the provider may be unable to "
                "start them"
            )
        return True

    async def _abort_job_locked(self, reason: str) -> None:
        """Terminate every instance and abort the job, holding the creation lock.

        The caller must hold the instance creation lock, so that no instance is restarted
        or created between the decision and the terminations, and _provision_instances
        creates none once it has the lock.

        Parameters:
            reason: Why the job is being aborted; it becomes keepalive_abort_reason.
        """
        self._keepalive_abort_reason = reason
        self._logger.error(reason)
        self._logger.error("Terminating all instances and aborting the job")
        await self._terminate_all_instances_locked()
        self._running = False

    async def _terminate_startup_failures(
        self, instances: list[dict[str, Any]], *, wedged: bool
    ) -> None:
        """Terminate instances that failed to start, all at once, and count each one.

        Deleting an instance can take the provider the better part of a minute, and the
        keep-alive monitor does nothing else until these are done.

        Parameters:
            instances: Instance dictionaries from list_job_instances, each found still
                awaiting its first keep-alive.
            wedged: True if the instances never left the provider's starting state, which
                counts them in _startup_failures_wedged; False if they booted but sent no
                keep-alive, which counts them in _startup_failures_silent.
        """

        async def terminate(instance: dict[str, Any]) -> None:
            """Terminate one instance that failed to start, and count it.

            Parameters:
                instance: Instance dictionary from list_job_instances
            """
            # Each termination runs as its own task, and other work queued first may run
            # before it: the instance may have sent its first keep-alive, or been
            # restarted with a fresh startup window, since it was found overdue
            instance_id = instance["id"]
            if not self._still_awaiting_first_keepalive(instance_id):
                return
            # A first keep-alive that arrives while it is deleted is not a successful
            # startup, since the instance is gone once the deletion completes
            self._startup_terminations_pending.add(instance_id)
            try:
                terminated = await self._terminate_keepalive_instance(instance)
            finally:
                self._startup_terminations_pending.discard(instance_id)
            if not terminated:
                if instance_id in self._keepalive_last_heard:
                    # It is still there, and it did start after all
                    self._reset_startup_failures()
                return
            # Counted as this termination completes, not with the others once all are
            # done: a first keep-alive that arrived before now reset the count, and a
            # failure that completed before that keep-alive is not part of the new streak
            if wedged:
                self._startup_failures_wedged += 1
            else:
                self._startup_failures_silent += 1

        await asyncio.gather(*(terminate(instance) for instance in instances))

    async def _terminate_keepalive_instance(self, instance: dict[str, Any]) -> bool:
        """Terminate an instance that failed its keep-alive checks.

        Parameters:
            instance: Instance dictionary from list_job_instances

        Returns:
            bool: True if the instance was terminated, False if terminating it failed.
        """
        instance_id = instance["id"]
        if self._instance_manager is None:
            raise RuntimeError("Instance manager not initialized. Call start() first.")
        try:
            await self._instance_manager.terminate_instance(instance_id, instance.get("zone"))
            self._logger.info(f"Terminated unresponsive instance '{instance_id}'")
        except Exception as e:
            self._logger.error(
                f"Failed to terminate unresponsive instance '{instance_id}': {e}", exc_info=True
            )
            return False
        self._terminated_instances.add(instance_id)
        self._deleted_instances.add(instance_id)
        self._keepalive_first_seen.pop(instance_id, None)
        self._keepalive_last_heard.pop(instance_id, None)
        self._startup_credited.discard(instance_id)
        return True

    def _get_default_boot_disk_type(self) -> str:
        """
        Return default boot disk type from run config.

        Returns:
            str: The first entry if boot_disk_types is a non-empty list; the string
            itself if boot_disk_types is a string; otherwise _DEFAULT_BOOT_DISK_TYPE.
        """
        boot_disk_types_cfg = self._run_config.boot_disk_types
        if isinstance(boot_disk_types_cfg, list) and len(boot_disk_types_cfg) > 0:
            return boot_disk_types_cfg[0]
        if isinstance(boot_disk_types_cfg, str):
            return boot_disk_types_cfg
        return self._DEFAULT_BOOT_DISK_TYPE

    def _keepalive_monitoring_active(self) -> bool:
        """Whether the keep-alive monitor is (about to be) running for this orchestrator.

        False when the orchestrator isn't running the job itself - e.g. the ``status``
        command, which builds an orchestrator just to query instances and so never
        receives keep-alive events - so the instance table doesn't report healthy
        workers as silent.
        """
        return (
            self._running
            and not self._dry_run
            and (self._keepalive_startup_timeout > 0 or self._keepalive_timeout > 0)
        )

    def _keepalive_status(self, instance: dict[str, Any], now: float) -> str:
        """Describe an instance's keep-alive state for the instance table.

        One column rather than two: how long an instance has been silent and what the
        monitor is waiting for are the same fact, so printing "8s ago" beside "keep-alive
        wait (8s of 300s)" spent forty characters saying it twice. The form is
        elapsed/limit, prefixed with "never" when no keep-alive has arrived at all - which
        is what says the limit being applied is the startup one rather than the interval
        one - and suffixed with OVERDUE once the limit has been passed.

        Parameters:
            instance: Instance dictionary from list_job_instances
            now: Current time (time.time()), passed in so every row of a table is
                described relative to the same instant

        Returns:
            str: The keep-alive column for this instance.
        """
        if instance["state"] not in ("running", "starting"):
            return "-"
        if not self._keepalive_monitoring_active():
            return "not monitored"

        instance_id = instance["id"]
        last_heard = self._keepalive_last_heard.get(instance_id)

        if last_heard is not None:
            silent_for = now - last_heard
            if self._keepalive_timeout <= 0:
                return f"{silent_for:.0f}s"
            status = f"{silent_for:.0f}s/{self._keepalive_timeout:.0f}s"
            return f"{status} OVERDUE" if silent_for > self._keepalive_timeout else status

        first_seen = self._keepalive_first_seen.get(instance_id)
        if first_seen is None:
            # The keep-alive monitor hasn't seen this instance yet; it will start its
            # startup clock on its next pass
            return "never"
        waiting_for = now - first_seen
        if self._keepalive_startup_timeout <= 0:
            return f"never {waiting_for:.0f}s"
        status = f"never {waiting_for:.0f}s/{self._keepalive_startup_timeout:.0f}s"
        return f"{status} OVERDUE" if waiting_for > self._keepalive_startup_timeout else status

    def _instance_price(self, instance: dict[str, Any], boot_disk_type: str) -> float | None:
        """Return the hourly price of one instance, or None if it isn't known.

        Parameters:
            instance: Instance dictionary from list_job_instances
            boot_disk_type: The boot disk the instance was created with

        Returns:
            float | None: Price per hour, or None if there is no price for this instance
            type on this boot disk in this zone.
        """
        if not self._pricing_info:
            return None
        zone = instance.get("zone") or instance.get("location")
        if not zone:
            # Azure instances report neither, and there is no per-zone price to look up
            return None
        for zone_key in (zone, f"{zone[:-1]}*"):
            # Pricing is per region, so it may be recorded against a wildcard zone
            try:
                price_info = self._pricing_info[instance["type"]][zone_key][boot_disk_type]
            except KeyError:
                continue
            if price_info is None:
                continue
            price = price_info["total_price"]
            return float(price) if price is not None else None
        self._logger.debug(
            f"No pricing info for instance type {instance['type']} ({boot_disk_type}) "
            f"in zone {zone}"
        )
        return None

    @classmethod
    def _short_instance_id(cls, instance_id: Any) -> str:
        """Shorten an instance ID to its last few characters for the instance table.

        Every instance in a job shares the job's name as a prefix and differs only in the
        random suffix the provider's ID ends with, so the prefix is a column of identical
        text as wide as the job name while the part that identifies the row is the tail.
        Five characters of a 36-character alphabet is 60 million possibilities, which is
        not close for a pool of tens of instances, and a suffix still matches the full ID
        in a provider console or a worker log.

        Parameters:
            instance_id: The instance ID as reported by the instance manager

        Returns:
            str: The last _SHORT_INSTANCE_ID_CHARS characters, or the whole ID if it is
            shorter than that.
        """
        return str(instance_id)[-cls._SHORT_INSTANCE_ID_CHARS :]

    @classmethod
    def _instance_sort_key(cls, instance: dict[str, Any]) -> tuple[int, str, str]:
        """Order instances by what they are doing, then by name.

        Parameters:
            instance: Instance dictionary from list_job_instances

        Returns:
            tuple[int, str, str]: Sort key placing running instances first and unrecognized
            states last.
        """
        state = str(instance["state"])
        try:
            rank = cls._INSTANCE_STATE_ORDER.index(state)
        except ValueError:
            rank = len(cls._INSTANCE_STATE_ORDER)
        return rank, state, str(instance["id"])

    def _build_instance_table(self, instances: list[dict[str, Any]]) -> tuple[str, int, int, float]:
        """Render one row per instance, ending with a total of what is running.

        Every instance is listed, not just a count by type, because when a job misbehaves
        the question is almost always which instance is doing what: an instance that never
        reported in reads very differently from one that has gone quiet after working. What
        each one is, what it costs, and what the keep-alive monitor makes of it are one row
        rather than two tables to read against each other.

        The table has to fit in a terminal to be read at all, so it says each thing once
        and in the fewest characters that still say it: instances are identified by the tail
        of their ID (see _short_instance_id) rather than by the job name repeated down the
        page, and the keep-alive column carries both the silence and the limit being applied
        to it (see _keepalive_status). The running totals go under the columns they total,
        with the count of instances in the caption underneath.

        Parameters:
            instances: Instance dictionaries from list_job_instances

        Returns:
            tuple[str, int, int, float]: The rendered table, the number of running or
            starting instances, their total vCPUs, and their total price per hour.
        """
        now = time.time()
        table = PrettyTable()
        table.field_names = [
            "ID",
            "Type",
            "Boot Disk",
            "vCPUs",
            "Tasks",
            "State",
            "Zone",
            "Created",
            "Keep-Alive",
            "Price/Hour",
        ]
        table.align = "l"
        for column in ("vCPUs", "Tasks", "Price/Hour"):
            table.align[column] = "r"
        table.set_style(TableStyle.SINGLE_BORDER)

        num_running = 0
        running_cpus = 0
        running_tasks = 0
        running_price = 0.0
        default_boot_disk = self._get_default_boot_disk_type()
        all_instance_info = self._all_instance_info or {}

        for instance in sorted(instances, key=self._instance_sort_key):
            boot_disk_type = str(instance.get("boot_disk_type") or default_boot_disk)
            instance_info = all_instance_info.get(instance["type"], {})
            vcpu = instance_info.get("vcpu")
            cpus = int(vcpu) if vcpu is not None else 0
            tasks = self._tasks_per_instance(instance_info)
            price = self._instance_price(instance, boot_disk_type)
            # Azure instances don't report a zone, creation time, or boot disk type
            created = str(instance.get("creation_time") or "-")[:19]
            zone = str(instance.get("zone") or instance.get("location") or "-")
            keepalive = self._keepalive_status(instance, now)

            if instance["state"] in ("running", "starting"):
                num_running += 1
                running_cpus += cpus
                running_tasks += tasks
                running_price += price or 0.0
                price_str = "N/A" if price is None else f"${price:.2f}"
            else:
                # Nothing is being paid for an instance that isn't there any more
                price_str = "-"

            table.add_row(
                [
                    self._short_instance_id(instance["id"]),
                    str(instance["type"]),
                    boot_disk_type,
                    cpus or "-",
                    tasks or "-",
                    str(instance["state"]),
                    zone,
                    created,
                    keepalive,
                    price_str,
                ]
            )

        table.add_divider()
        table.add_row(
            [
                "TOTAL",
                "",
                "",
                running_cpus,
                running_tasks,
                "",
                "",
                "",
                "",
                f"${running_price:.2f}",
            ]
        )

        # What the Tasks column is counting, since it follows from the memory and vCPU
        # constraints rather than from anything visible in the row
        cpus_per_task = self._effective_cpus_per_task()
        configured = self._run_config.cpus_per_task or 1
        caption = (
            f"{running_tasks} task(s) can run at once on the {num_running} running or "
            f"starting instance(s), at {cpus_per_task:g} vCPU(s) per task"
        )
        if cpus_per_task > configured:
            caption += (
                f" (cpus_per_task is {configured:g}, raised to give each task the "
                f"{self._run_config.min_memory_per_task} GB it requires)"
            )
        self._running_task_slots = running_tasks
        return f"{table.get_string()}\n{caption}", num_running, running_cpus, running_price

    async def get_job_instances(self) -> tuple[int, int, float, str]:
        """Return job instance counts and a table describing them.

        Returns:
            tuple[int, int, float, str]: (num_running, running_cpus, running_price,
            summary). num_running is the number of running or starting instances;
            running_cpus is the total vCPUs in use; running_price is what they cost per
            hour; summary is a table with a row per instance and a total.

        Raises:
            Exception: Whatever listing the instances raised. A failure to see the
                pool is not the same fact as a pool with nothing in it, and this
                cannot report it as one: zeros here read downstream as "no instances
                are running", which is the reading that starts a whole second pool
                on top of the one the caller could not see.

        Side effects:
            Calls _initialize_pricing_info() to ensure pricing data is loaded.
        """
        await self._initialize_pricing_info()

        try:
            running_instances = await self.list_job_instances()
        except Exception as e:
            self._logger.error(f"Failed to get running instances: {e}", exc_info=True)
            raise

        if not running_instances:
            self._running_task_slots = 0
            return 0, 0, 0.0, "No running instances found"

        table, num_running, running_cpus, running_price = self._build_instance_table(
            running_instances
        )
        return num_running, running_cpus, running_price, f"Instances:\n{table}"

    async def get_queue_depth(self) -> int | None:
        """
        Return the current task queue depth, or None if the queue is not initialized.

        Returns:
            Number of messages in the task queue, or None if the queue is not set
            or get_queue_depth on the queue returns None.
        """
        if self._task_queue is None:
            return None
        return await self._task_queue.get_queue_depth()

    async def purge_queue(self) -> None:
        """
        Purge all messages from the task queue.

        If the internal task queue is not initialized (_task_queue is None), this
        is a no-op. Otherwise delegates to the queue's purge_queue().
        """
        if self._task_queue is None:
            return
        await self._task_queue.purge_queue()

    async def _check_scaling(self) -> None:
        """Check if we need to scale up based on number of running instances.

        The number of desired instances is determined from these config parameters:

        - min_instances
        - max_instances
        - min_total_cpus
        - max_total_cpus
        - cpus_per_task
        - min_simultaneous_tasks
        - max_simultaneous_tasks
        - min_total_price_per_hour
        - max_total_price_per_hour

        In each case the maximum value is used to compute the number of instances
        and then the minimum value is used to verify that other constraints did
        not limit the number of instances excessively.
        """
        if not self._running:
            return

        self._logger.info("Checking if scaling is needed...")

        # queue depth doesn't work on GCP
        # if self._dry_run:
        #     queue_depth = 1
        # else:
        #     queue_depth = await self._task_queue.get_queue_depth()
        #     if queue_depth is None:
        #         self._logger.error("Failed to get queue depth, assuming depth of 1")
        #         queue_depth = 1
        #     else:
        #         self._logger.info(f"Current queue depth: {queue_depth}")

        #     # Check if queue is empty (only auto-terminate if enabled)
        #     if queue_depth == 0:
        #         if self._auto_terminate_on_empty:
        #             if self._empty_queue_since is None:
        #                 self._empty_queue_since = float(time.time())
        #                 self._logger.info("Queue is empty, starting termination timer")
        #             else:
        #                 empty_duration = float(time.time()) - self._empty_queue_since
        #                 self._logger.info(f"Queue has been empty for {empty_duration:.1f} seconds")
        #                 if empty_duration > self._instance_termination_delay:
        #                     self._logger.info("TERMINATION TIMER EXPIRED - TERMINATING ALL INSTANCES")
        #                     await self.terminate_all_instances()
        #                     self._running = False
        #             return
        #         else:
        #             # Don't auto-terminate, but log that queue is empty
        #             if self._empty_queue_since is None:
        #                 self._empty_queue_since = float(time.time())
        #                 self._logger.info(
        #                     "Queue is empty (auto-termination disabled, waiting for external stop)"
        #                 )
        #             return

        # Queue is not empty, reset timer
        # if self._empty_queue_since is not None:
        #     self._logger.info("Queue is no longer empty, resetting termination timer")
        # self._empty_queue_since = None

        # Get remaining task count (tasks not in terminal state)
        if self._get_remaining_task_count is not None:
            remaining_tasks = self._get_remaining_task_count()
            self._logger.info(f"Current remaining tasks: {remaining_tasks}")
        else:
            # Fallback to queue depth if callback not provided
            if self._dry_run:
                remaining_tasks = 1
            else:
                if self._task_queue is None:
                    raise RuntimeError("task queue not initialized")
                queue_depth = await self._task_queue.get_queue_depth()
                if queue_depth is None:
                    self._logger.error("Failed to get queue depth, assuming depth of 1")
                    remaining_tasks = 1
                else:
                    remaining_tasks = queue_depth
                    self._logger.info(f"Current queue depth: {remaining_tasks}")

        # Calculate desired number of instances based on remaining tasks and tasks per instance
        cpus_per_task = self._effective_cpus_per_task()
        desired_instances = int((remaining_tasks + cpus_per_task - 1) // cpus_per_task)
        if self._min_instances is not None:
            desired_instances = max(desired_instances, self._min_instances)
        if self._max_instances is not None:
            desired_instances = min(desired_instances, self._max_instances)

        try:
            num_running, running_cpus, running_price, summary = await self.get_job_instances()
        except Exception:
            # Every budget below is the configured maximum less what is already
            # running, so a pool this pass cannot see is a pool it would size from
            # zero and duplicate -- and would duplicate again on the pass after
            # that, for as long as the listing keeps failing. Skipping the pass
            # costs one scaling interval; guessing costs a second pool.
            self._logger.error(
                "Cannot make scaling decisions without instance information; "
                "starting no instances this cycle"
            )
            return
        for summary_line in summary.split("\n"):
            self._logger.info(summary_line)

        # Find our budget for new instances, cpus, and $$
        max_instances = self._max_instances
        if max_instances is not None and num_running > max_instances:
            self._logger.warning(
                f"  More instances running than max allowed: {num_running} > {max_instances}"
            )

        # Find the maximum number of instances allowed by looking at
        # --max-instances and --max-simultaneous-tasks with --cpus-per-task
        max_allowed_instances = (
            max_instances if max_instances is not None else self._MAX_ALLOWED_INSTANCES_SENTINEL
        )
        self._logger.debug(f"Initial constraint: max allowed instances: {max_allowed_instances}")

        # Derive the number of tasks per instance from the constraints and the number of vCPUs
        # in the optimal instance
        if self._optimal_instance_num_tasks is None:
            raise RuntimeError("optimal instance num tasks not set")
        tasks_per_instance = self._optimal_instance_num_tasks
        tasks_running = int(running_cpus // cpus_per_task)
        if self._run_config.max_simultaneous_tasks is not None:
            if tasks_running > self._run_config.max_simultaneous_tasks:
                self._logger.warning(
                    f"  More tasks running than max allowed: {tasks_running} > "
                    f"{self._run_config.max_simultaneous_tasks}"
                )
                available_instances = 0
            else:
                # The maximum number of instances is equal to the current number of
                # instances already running plus the number of instances that can be
                # started based on the unused number of simultaneous tasks
                new_instances_from_tasks = int(
                    (self._run_config.max_simultaneous_tasks - tasks_running) / tasks_per_instance
                )
                new_max_allowed_instances = num_running + new_instances_from_tasks
                if new_max_allowed_instances < max_allowed_instances:
                    max_allowed_instances = new_max_allowed_instances
                    self._logger.debug(
                        "Reducing max allowed instances based on max_simultaneous_tasks: "
                        f"running tasks={tasks_running}, cpus_per_task={cpus_per_task}, "
                        f"new tasks_per_instance={tasks_per_instance}, "
                        f"new max allowed instances={max_allowed_instances}"
                    )

        # How many instances we can start
        available_instances = max(max_allowed_instances - num_running, 0)

        # Find the maximum number of vCPUs allowed by looking at
        # --max-total-cpus
        if self._run_config.max_total_cpus is not None:
            if running_cpus > self._run_config.max_total_cpus:
                self._logger.warning(
                    f"  More vCPUs running than max allowed: {running_cpus} > "
                    f"{self._run_config.max_total_cpus}"
                )
                available_cpus = 0
            else:
                available_cpus = self._run_config.max_total_cpus - running_cpus
        else:
            available_cpus = None

        # Find the maximum amount of money allowed by looking at
        # --max-total-price-per-hour
        if self._run_config.max_total_price_per_hour is not None:
            if running_price > self._run_config.max_total_price_per_hour:
                self._logger.warning(
                    f"  More money being spent than max allowed: ${running_price:.2f} > "
                    f"${self._run_config.max_total_price_per_hour:.2f}"
                )
                available_price = 0.0
            else:
                available_price = self._run_config.max_total_price_per_hour - running_price
        else:
            available_price = None

        if self._optimal_instance_info is None:
            self._logger.error("_optimal_instance_info is not set; cannot compute instances to add")
            raise RuntimeError("_optimal_instance_info is not set")
        oii = self._optimal_instance_info
        opt_vcpu = int(oii["vcpu"]) if oii.get("vcpu") is not None else 0
        opt_price = float(oii["total_price"]) if oii.get("total_price") is not None else 0.0
        self._logger.debug(
            "Available instances "
            f"{'N/A' if available_instances is None else available_instances}, "
            f"cpus {'N/A' if available_cpus is None else available_cpus}, "
            f"price {'N/A' if available_price is None else available_price}"
        )

        # Find the minimum of the three budgets - this gives us the maximum number of instances
        # we can start
        instances_to_add = available_instances
        if available_cpus is not None and opt_vcpu > 0:
            new_instances_to_add = int(available_cpus // opt_vcpu)
            if new_instances_to_add < instances_to_add:
                instances_to_add = new_instances_to_add
                self._logger.debug(
                    f"Reducing instances to add based on max_total_cpus: "
                    f"available_cpus={available_cpus}, "
                    f"instances_to_add={instances_to_add}"
                )
        if available_price is not None and opt_price > 0:
            new_instances_to_add = int(available_price // opt_price)
            if new_instances_to_add < instances_to_add:
                instances_to_add = new_instances_to_add
                self._logger.debug(
                    f"Reducing instances to add based on max_total_price_per_hour: "
                    f"available_price=${available_price:.2f}, "
                    f"instances_to_add={instances_to_add}"
                )

        if instances_to_add > 0:
            # Check the minimum constraints against what the job will have once these
            # instances are running, not against the number being added. They are minimums
            # for the pool as a whole, and comparing them to an increment means a pool that
            # has lost instances - reclaimed as spot capacity, or terminated for failing
            # their keep-alive checks - is never refilled, because topping a pool up adds
            # fewer instances than the minimum size of the whole pool.
            min_inst = self._min_instances
            min_cpus = self._run_config.min_total_cpus
            min_price = self._run_config.min_total_price_per_hour
            min_tasks = self._run_config.min_simultaneous_tasks
            total_instances = num_running + instances_to_add
            total_cpus = running_cpus + instances_to_add * opt_vcpu
            total_price = running_price + instances_to_add * opt_price
            total_tasks = tasks_running + instances_to_add * tasks_per_instance
            if (
                (min_inst is not None and total_instances < min_inst)
                or (min_cpus is not None and total_cpus < min_cpus)
                or (min_price is not None and total_price < min_price)
                or (min_tasks is not None and total_tasks < min_tasks)
            ):
                # Any of these minimums can be unset, so none of them can be formatted
                # as a number
                min_price_str = "None" if min_price is None else f"${min_price:.2f}"
                self._logger.warning(
                    f"Violated minimum constraints: the most we can run is {total_instances} "
                    f"instances with {total_cpus} vCPUs at ${total_price:.2f}/hour "
                    f"giving a total of {total_tasks} simultaneous tasks, "
                    f"but minimums are {min_inst} instances, "
                    f"{min_cpus} vCPUs, "
                    f"{min_price_str}/hour, "
                    f"{min_tasks} simultaneous tasks"
                )
            else:
                if self._spot_termination_count:
                    self._logger.info(
                        f"{self._spot_termination_count} instance(s) have been reclaimed "
                        "as spot capacity so far in this job and are restarted, or replaced, "
                        "as capacity allows"
                    )
                if self._dry_run:
                    self._logger.info(
                        f"Dry run mode - would start {instances_to_add} new instances for an "
                        "incremental price of "
                        f"${instances_to_add * opt_price:.2f}/hour"
                    )
                else:
                    self._logger.info(
                        f"Starting {instances_to_add} new instances for an incremental price of "
                        f"${instances_to_add * opt_price:.2f}/hour"
                    )
                    await self._provision_instances(instances_to_add)

    async def stop(self, terminate_instances: bool = True) -> None:
        """Stop the orchestrator and optionally terminate all instances."""
        self._logger.debug("Stopping orchestrator")

        if self._region is None:
            raise RuntimeError("Region is required")

        self._running = False

        # Cancel scaling task if it exists
        if self._scaling_task is not None:
            self._scaling_task.cancel()
            try:
                await self._scaling_task
            except asyncio.CancelledError:
                pass

        # Cancel keep-alive monitor task if it exists
        if self._keepalive_task is not None:
            self._keepalive_task.cancel()
            try:
                await self._keepalive_task
            except asyncio.CancelledError:
                pass

        if terminate_instances:
            self._tearing_down = True
            try:
                await self.terminate_all_instances()
            finally:
                self._tearing_down = False

        # Shutdown thread pool
        self._thread_pool.shutdown(wait=True)

    async def list_job_instances(self) -> list[dict[str, Any]]:
        """
        List instances for the current job.

        A listing that misses some of the provider's zones is an error, since decisions
        and reports made from it would treat the missing instances as gone. The exception
        is while stop() is deleting the job's instances: then the instances that could be
        listed are returned and the zones that could not are logged, so that cleanup still
        reaches every instance it can.

        Returns:
            List of instance dictionaries

        Raises:
            IncompleteInstanceListError: If some zones could not be listed, except while
                stop() is deleting the job's instances.
        """
        if not self._instance_manager:
            raise RuntimeError("Instance manager not initialized. Call start() first.")

        # Use job_id and include_non_job=False (or True if needed)
        try:
            instances = await self._instance_manager.list_running_instances(
                job_id=self._job_id,
                include_non_job=False,
            )
        except IncompleteInstanceListError as e:
            if not self._tearing_down:
                raise
            self._logger.error(
                f"{e}; continuing with the {len(e.instances)} instance(s) that could be "
                "listed. Instances in those places may still be running and have to be "
                "deleted by hand."
            )
            return e.instances
        return instances

    async def _provision_instances(self, count: int) -> list[str]:
        """
        Provision more instances for the job, restarting stopped ones before creating new.

        A stopped instance is quicker and cheaper to bring back than a new one, keeps the
        boot disk it already paid to fill, and can come back in a zone that no longer has
        the capacity to create anything - which is exactly the situation a reclaimed spot
        instance leaves behind. So stopped instances are started again first, and only
        whatever is still missing is created.

        Parameters:
            count: Number of instances to add to the pool

        Returns:
            List of instance IDs, both restarted and newly created
        """
        if count <= 0:
            return []

        if not self._instance_manager:
            raise RuntimeError("Instance manager not initialized. Call start() first.")

        startup_script = self._generate_worker_startup_script()

        async with self._instance_creation_lock:
            if self._keepalive_abort_reason is not None:
                # The keep-alive monitor aborted the job while this was waiting for the
                # lock; anything started now would outlive the job and keep being billed
                self._logger.info("Not provisioning instances: the job has been aborted")
                return []

            # Create a semaphore to limit concurrent instance creations
            semaphore = asyncio.Semaphore(self._start_instance_max_threads)

            restarted_ids, exclude_zones = await self._restart_stopped_instances(count, semaphore)
            created_ids = await self._create_instances(
                count - len(restarted_ids), startup_script, semaphore, exclude_zones
            )
            instance_ids = restarted_ids + created_ids

            self._logger.info(
                f"Successfully provisioned {len(instance_ids)} of {count} requested instances"
                + (f" ({len(restarted_ids)} restarted)" if restarted_ids else "")
            )
            return instance_ids

    async def _restart_stopped_instances(
        self, count: int, semaphore: asyncio.Semaphore
    ) -> tuple[list[str], set[str]]:
        """Start up to `count` of the job's stopped instances again.

        Parameters:
            count: The most instances to restart, being the number the pool is short by
            semaphore: Limits how many provider calls are in flight at once

        Returns:
            tuple[list[str], set[str]]: The IDs of the instances that restarted, and the
            zones that should not have a new instance created in them. A stopped instance
            that will not restart is evidence about its zone: the zone would not give that
            instance type back, so asking it for a brand new one of the same type is asking
            for the same capacity that was just refused.
        """
        assert self._instance_manager is not None

        # The caller listed the instances too, but that was before it worked out how many to
        # add and an instance can stop at any moment. Deciding which ones to restart from a
        # stale list means restarting one that is already back, or missing one that isn't.
        try:
            instances = await self.list_job_instances()
        except Exception as e:
            self._logger.error(
                f"Failed to list instances before provisioning; creating new instances "
                f"without trying to restart any: {e}",
                exc_info=True,
            )
            return [], set()

        # What counts as restartable is the provider's call: "terminated" is a stopped VM on
        # GCP and a deleted one on AWS. Instances this orchestrator terminated itself are
        # never candidates, however the provider still reports them - AWS keeps a deleted
        # instance in its listing for about an hour, and trying to restart one would fail and
        # then, by the rule below, block new instances in that zone for as long as it lingers.
        restartable = self._instance_manager.restartable_states
        stopped = [
            instance
            for instance in instances
            if instance["state"] in restartable and instance["id"] not in self._deleted_instances
        ]
        if not stopped:
            return [], set()

        self._logger.info(
            f"{len(stopped)} instance(s) are stopped rather than gone; restarting up to "
            f"{count} of them before creating anything new"
        )

        async def restart_single_instance(instance: dict[str, Any]) -> str | None:
            async with semaphore:
                instance_id = instance["id"]
                described = f"{instance['type']} in {instance.get('zone') or 'an unknown zone'}"
                try:
                    assert self._instance_manager is not None
                    await self._instance_manager.restart_instance(instance_id, instance.get("zone"))
                except Exception as e:
                    self._logger.warning(
                        f"Could not restart stopped instance '{instance_id}' ({described}): {e}"
                    )
                    return None
                self._logger.info(f"Restarted instance '{instance_id}' ({described})")
                # It is a live instance again, so its keep-alives count once more and its
                # startup clock starts from scratch
                self._terminated_instances.discard(instance_id)
                self._spot_terminated_instances.discard(instance_id)
                self._deleted_instances.discard(instance_id)
                self._keepalive_first_seen.pop(instance_id, None)
                self._keepalive_last_heard.pop(instance_id, None)
                self._startup_credited.discard(instance_id)
                return instance_id

        results = await asyncio.gather(
            *[restart_single_instance(instance) for instance in stopped[:count]]
        )
        restarted_ids = [instance_id for instance_id in results if instance_id is not None]

        optimal_type = self._optimal_instance_info["name"] if self._optimal_instance_info else None
        restarted = set(restarted_ids)
        exclude_zones = {
            instance["zone"]
            for instance in stopped
            if instance["id"] not in restarted
            and instance["type"] == optimal_type
            and instance.get("zone")
        }
        if exclude_zones:
            self._logger.info(
                f"Not creating new {optimal_type} instances in "
                f"{', '.join(sorted(exclude_zones))}: a stopped instance of that type is "
                "already there and did not come back, so the capacity a new one needs is "
                "not there either"
            )
        return restarted_ids, exclude_zones

    async def _create_instances(
        self,
        count: int,
        startup_script: str,
        semaphore: asyncio.Semaphore,
        exclude_zones: set[str],
    ) -> list[str]:
        """Create `count` brand new instances of the job's chosen type.

        Parameters:
            count: Number of instances to create; zero or fewer creates nothing
            startup_script: The script the new instances boot into
            semaphore: Limits how many provider calls are in flight at once
            exclude_zones: Zones not to create anything in

        Returns:
            list[str]: The IDs of the instances that were created
        """
        if count <= 0:
            return []

        instance_manager = self._instance_manager
        optimal = self._optimal_instance_info
        boot_disk_size = self._optimal_instance_boot_disk_size
        image_uri = self._image_uri
        if (
            instance_manager is None
            or optimal is None
            or boot_disk_size is None
            or image_uri is None
        ):
            raise RuntimeError("Orchestrator is not fully initialized. Call start() first.")
        use_spot = bool(self._run_config.use_spot)

        # Define the synchronous function to start a single instance
        async def start_single_instance() -> str | None:
            """Create one instance of the job's chosen type.

            Returns:
                str | None: The new instance's ID, or None if it could not be created.
            """
            async with semaphore:
                try:
                    # Run the async operation
                    instance_id, zone = await instance_manager.start_instance(
                        instance_type=optimal["name"],
                        boot_disk_size=boot_disk_size,
                        boot_disk_type=optimal["boot_disk_type"],
                        boot_disk_iops=optimal["boot_disk_iops"],
                        boot_disk_throughput=optimal["boot_disk_throughput"],
                        startup_script=startup_script,
                        job_id=self._job_id,
                        use_spot=use_spot,
                        image_uri=image_uri,
                        zone=optimal["zone"],
                        exclude_zones=exclude_zones,
                    )
                    self._logger.info(
                        f"Started {'spot' if use_spot else 'on-demand'} "
                        f"instance '{instance_id}' in zone '{zone}'"
                    )
                    return instance_id
                except Exception as e:
                    # Usually a zone with no capacity, which the instance manager has
                    # already reported; the traceback is for debugging only
                    self._logger.error(f"Failed to start instance: {e}")
                    self._logger.debug("Traceback:", exc_info=True)
                    return None

        # Create tasks for all instance creations
        tasks = [start_single_instance() for _ in range(count)]

        # Wait for all tasks to complete
        results = await asyncio.gather(*tasks)

        # Filter out None results (failed instance creations)
        return [instance_id for instance_id in results if instance_id is not None]

    async def terminate_all_instances(self) -> None:
        """Delete every instance associated with this job, running or not.

        A stopped instance is still an instance: the provider keeps its boot disk, and keeps
        charging for it, until something deletes it. Spot reclamation stops instances rather
        than deleting them, and this orchestrator restarts them rather than replacing them,
        so by the end of a long job there can be a good number of them sitting there. Ending
        the job has to take those with it, or it leaves the user paying for the wreckage.
        """
        async with self._instance_creation_lock:
            await self._terminate_all_instances_locked()

    async def _terminate_all_instances_locked(self) -> None:
        """Delete every instance associated with this job, holding the creation lock.

        The caller must hold the instance creation lock; see terminate_all_instances.
        """
        self._logger.info("Terminating all instances")

        instance_manager = self._instance_manager
        if instance_manager is None:
            raise RuntimeError("Instance manager not initialized. Call start() first.")

        # Every instance goes at once, with no concurrency limit. Terminating is what a
        # user waits through at the end of a job, and each one takes the provider the
        # better part of a minute; in batches that is minutes of paying for instances
        # that are already finished with.
        async def terminate_single_instance(instance: dict[str, Any]) -> bool:
            """Terminate one instance.

            Parameters:
                instance: Instance dictionary from list_job_instances

            Returns:
                bool: True if the instance was terminated.
            """
            try:
                self._logger.info(f"Terminating instance: {instance['id']}")
                await instance_manager.terminate_instance(instance["id"], instance.get("zone"))
                self._logger.info(f"Terminated instance: {instance['id']}")
                self._terminated_instances.add(instance["id"])
                self._deleted_instances.add(instance["id"])
                return True
            except Exception as e:
                self._logger.error(
                    f"Failed to terminate instance {instance['id']}: {e}", exc_info=True
                )
                return False

        # Everything the provider still lists for this job, whatever state it is in.
        # Stopped instances cost money for as long as they exist, and an instance that
        # is on its way down has not gone yet.
        current_instances = await self.list_job_instances()
        stopped = [
            i
            for i in current_instances
            if i["state"] in ("stopped", *instance_manager.restartable_states)
        ]
        if stopped:
            self._logger.info(
                f"{len(stopped)} of the {len(current_instances)} instance(s) are stopped "
                "rather than running; deleting them too so their disks stop costing money"
            )

        # Create tasks for all instance terminations
        tasks = [terminate_single_instance(instance) for instance in current_instances]

        # Wait for all tasks to complete
        results = await asyncio.gather(*tasks)

        # An instance that would not terminate is still running and still being billed
        # for, so it is named and tried again rather than lost in a count of the
        # successes. Throttling is the usual reason a large pool sees failures, and it
        # clears by itself, so a short wait between attempts is most of the fix.
        remaining = [
            instance for instance, terminated in zip(current_instances, results) if not terminated
        ]
        for attempt in range(self._TERMINATION_RETRIES):
            if not remaining:
                break
            self._logger.warning(
                f"{len(remaining)} instance(s) did not terminate: "
                f"{', '.join(str(i['id']) for i in remaining)}; retrying in "
                f"{self._TERMINATION_RETRY_DELAY * (attempt + 1):.0f}s"
            )
            await asyncio.sleep(self._TERMINATION_RETRY_DELAY * (attempt + 1))
            retry_results = await asyncio.gather(
                *[terminate_single_instance(instance) for instance in remaining]
            )
            remaining = [
                instance for instance, terminated in zip(remaining, retry_results) if not terminated
            ]

        terminate_count = len(current_instances) - len(remaining)
        self._logger.info(
            f"Successfully terminated {terminate_count} of {len(current_instances)} instances"
        )
        if remaining:
            self._logger.error(
                f"{len(remaining)} instance(s) could not be terminated and are still "
                f"running: {', '.join(str(i['id']) for i in remaining)}. They must be "
                "terminated by hand or they will go on costing money."
            )
