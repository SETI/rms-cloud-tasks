"""
Google Cloud Compute Engine implementation of the InstanceManager interface.
"""

import asyncio
import copy
import json
import logging
import os
import random
import re
import tempfile
import threading
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import Any, cast

import shortuuid
from google.api_core.exceptions import NotFound  # type: ignore[import-not-found, import-untyped]
from google.cloud import billing, compute_v1  # type: ignore[import-not-found, import-untyped]

from ..common.base import IncompleteInstanceListError
from ..common.config import GCPConfig
from ..common.gcp_credentials import load_runner_credentials
from .instance_manager import InstanceManager, NoInstanceTypeError

shortuuid.set_alphabet("abcdefghijklmnopqrstuvwxyz0123456789")

# Notes:
# - If "credentials_file" is not provided, the default application credentials will be
#   used.
# - If "project_id" is not provided, and "credentials_file" is provided, the project ID
#   will be extracted from the credentials file.
# - "project_id" is required if application default credentials are not used.
# - If "region" is not provided, it will be extracted from the zone. If zone is also not
#   provided, it is an error.
# - If "zone" is not provided and is not otherwise specified, a random zone will be chosen.
# - Compute Engine instances are tagged with "rmscr-<job_id>".
# - There are no instance types that have non-SSD storage so the values returned from
#   get_available_instance_types() will always have "boot_disk_gb" set to 0.
# - Compute Engine instance types are per-zone, and if a zone is not specified the default
#   zone for the region will be used. This is the first zone returned by GCP for the region.
# - "service_account" is optional, but if not provided the instance will not have any
#   credentials.
# - Zone names can end with a wildcard "-*" to indicate that the instance can be started
#   in any zone in the region.
# - GCP pricing is per-region for both on-demand and spot pricing; wildcards are returned
#   for the zone.


class GCPComputeInstanceManager(InstanceManager):
    """Google Cloud Compute Engine implementation of the InstanceManager interface."""

    _HOURS_PER_MONTH = 730.5

    _JOB_ID_TAG_PREFIX = "rmscr-"

    _DEFAULT_OPERATION_TIMEOUT = 240  # seconds

    # Map of instance statuses to standardized statuses
    _STATUS_MAP = {
        "PROVISIONING": "starting",
        "STAGING": "starting",
        "RUNNING": "running",
        "STOPPING": "stopping",
        "SUSPENDING": "stopping",
        "SUSPENDED": "stopped",
        "TERMINATED": "terminated",
    }

    #: What the family table says for a machine family whose processor GCP doesn't publish.
    #: It ranks 0 on purpose rather than by omission.
    _UNKNOWN_PROCESSOR = "Unknown"

    _MACHINE_TYPE_FAMILY_TO_PROCESSOR_TYPE = {
        # General purpose
        "c4": "Intel Emerald Rapids",
        "c4a": "Google Axion",
        "c4d": "AMD Turin",
        "c4n": "Intel Emerald Rapids",
        "n4": "Intel Emerald Rapids",
        "n4a": "Google Axion",
        "n4d": "AMD Turin",
        "c3": "Intel Sapphire Rapids",
        "c3d": "AMD Genoa",
        "e2": "Intel Broadwell",
        "n2": "Intel Cascade Lake",
        "n2d": "AMD Milan",
        "t2a": "Ampere Altra",
        "t2d": "AMD Milan",
        "n1": "Intel Haswell",
        "f1": "Intel Haswell",
        "g1": "Intel Haswell",
        # Compute-optimized
        "h3": "Intel Sapphire Rapids",
        "h4d": "AMD Turin",
        "c2": "Intel Cascade Lake",
        "c2d": "AMD Milan",
        # Memory-optimized
        "m4": "Intel Emerald Rapids",
        "m4n": "Intel Emerald Rapids",
        "x4": "Intel Sapphire Rapids",
        "m3": "Intel Ice Lake",
        "m2": "Intel Cascade Lake",
        "m1": "Intel Skylake",
        # Storage-optimized
        "z3": "Intel Sapphire Rapids",
        # Accelerator-optimized
        "a4x": "NVIDIA Grace",  # GB200 superchip: Arm cores, not x86
        "a4": "Intel Emerald Rapids",
        "a3": "Intel Sapphire Rapids",
        "a2": "Intel Cascade Lake",
        "g2": "Intel Cascade Lake",
        # TPU host machine types. Google doesn't publish which CPU hosts a TPU, so these
        # rank 0, which keeps them out of any run that sets min_cpu_rank. They are also
        # priced by the accelerator rather than the vCPU, so a run choosing on price per
        # vCPU will not pick one.
        "ct3": "Unknown",  # TPU v3
        "ct3p": "Unknown",  # TPU v3 pod
        "ct5l": "Unknown",  # TPU v5e
        "ct5lp": "Unknown",  # TPU v5e pod
        "ct5p": "Unknown",  # TPU v5p
        "ct6e": "Unknown",  # TPU v6e
    }

    # hd- is HyperDisk; requires provisioned IOPS and provisioned throughput
    #   hd-balanced
    #       Size is 10 to 524288 GB
    #       Default IOPS = 3120
    #       Default throughput = 170 MB/s
    # pd- is Persistent Disk
    #   pd-standard
    #       Size is 10 to 65536 GB
    #   pd-balanced
    #       Size is 10 to 65536 GB
    #   pd-ssd
    #       Size is 10 to 65536 GB
    #   pd-extreme requires provisioned IOPS
    #       Size is 500 to 65536 GB
    #       Default IOPS = 2,500
    _DISK_TYPES = ["pd-standard", "pd-balanced", "pd-ssd", "pd-extreme", "hd-balanced"]
    _DEFAULT_BOOT_DISK_IOPS = 3120
    _DEFAULT_BOOT_DISK_THROUGHPUT = 170
    _MACHINE_TYPE_FAMILY_TO_DISK_TYPES = {
        # General purpose
        "c3": ["hd-balanced", "pd-balanced", "pd-ssd"],
        "c3d": ["hd-balanced", "pd-balanced", "pd-ssd"],
        "c4": ["hd-balanced"],
        "c4a": ["hd-balanced"],
        # C4D supports only Hyperdisk, and a Hyperdisk-only machine's boot disk has to be
        # Hyperdisk Balanced. An empty list here made every c4d instance type unusable,
        # because a type with no boot disk to put it on is dropped when prices are compared
        "c4d": ["hd-balanced"],
        "c4n": ["hd-balanced"],
        "e2": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd"],
        "f1": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd"],  #
        "g1": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd"],  #
        "n1": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd"],
        "n2": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd"],
        "n2d": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd", "hd-balanced"],
        "n4": ["hd-balanced"],
        "n4a": ["hd-balanced"],
        "n4d": ["hd-balanced"],
        "t2a": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd"],
        "t2d": ["pd-standard", "pd-balanced", "pd-ssd"],
        # Compute-optimized
        "c2": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd"],
        "c2d": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd"],
        "h3": ["pd-balanced", "hd-balanced"],
        "h4d": ["hd-balanced"],
        # Memory-optimized
        "m1": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd", "hd-balanced"],
        "m2": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd", "hd-balanced"],
        "m3": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd", "hd-balanced"],
        "m4": ["hd-balanced"],
        "m4n": ["hd-balanced"],
        "x4": ["hd-balanced"],
        # Storage-optimized
        "z3": ["pd-balanced", "pd-ssd", "hd-balanced"],
        # Accelerator-optimized
        "a2": ["pd-standard", "pd-balanced", "pd-extreme", "pd-ssd"],
        "a3": ["pd-balanced", "pd-ssd", "hd-balanced"],
        "a4": ["hd-balanced"],
        "a4x": ["hd-balanced"],
        # TPU host machine types; Hyperdisk is what the TPU VM documentation shows
        "ct3": ["hd-balanced"],
        "ct3p": ["hd-balanced"],
        "ct5l": ["hd-balanced"],
        "ct5lp": ["hd-balanced"],
        "ct5p": ["hd-balanced"],
        "ct6e": ["hd-balanced"],
        "g2": ["pd-standard", "pd-balanced", "pd-ssd"],
    }

    # This is derived by looking at the pricing tables; beware!
    _ONE_LOCAL_SSD_SIZE = 375  # Size of one local SSD in GB

    def __init__(self, gcp_config: GCPConfig):
        """Initialize the GCP Compute Engine instance manager.

        Args:
            gcp_config: Dictionary with GCP configuration. If credentials_file is not
                provided, the default application credentials from the environment will
                be used.

        Raises:
            RuntimeError: If required configuration is missing
        """
        super().__init__(gcp_config)

        self._logger = logging.getLogger(__name__)
        self._logger.debug("Initializing GCP Compute Engine instance manager")

        self._project_id = gcp_config.project_id

        # Add thread-local storage for compute client
        self._thread_local = threading.local()

        # Credentials for this process's own calls: a credentials file if one is given,
        # the Application Default Credentials otherwise, impersonating
        # runner_service_account if one is named
        runner_credentials = load_runner_credentials(gcp_config)
        self._credentials = runner_credentials.credentials
        self._credentials_are_personal = runner_credentials.source_is_personal
        self._runner_service_account = runner_credentials.impersonated_service_account
        if not self._project_id and runner_credentials.project_id:
            self._project_id = runner_credentials.project_id
            self._logger.info(f"Using project ID from default credentials: {self._project_id}")

        if self._project_id is None:
            raise RuntimeError("Missing required GCP configuration 'project_id'")

        # Initialize region/zone from config if provided; self._zones is normalized to a
        # list by the base class, so one zone and several are the same thing from here on
        self._region = gcp_config.region

        # If zones are provided but not the region, extract the region from them
        region_from_zone = None
        for zone in self._zones:
            # Extract region from zone (e.g., us-central1-a -> us-central1)
            zone_region = zone.rsplit("-", 1)[0]
            if region_from_zone is not None and zone_region != region_from_zone:
                raise ValueError(
                    f"Zones {', '.join(self._zones)} are not all in the same region "
                    f"({region_from_zone} and {zone_region})"
                )
            region_from_zone = zone_region
        if region_from_zone is not None:
            self._logger.debug(
                f"Extracted region {region_from_zone} from zone(s) {', '.join(self._zones)}"
            )
            if self._region is not None and self._region != region_from_zone:
                raise ValueError(
                    f"Region {self._region} does not match region {region_from_zone} extracted "
                    f"from zone(s) {', '.join(self._zones)}"
                )
        if self._region is None and region_from_zone is not None:
            self._region = region_from_zone

        # if not self._region:
        #     raise RuntimeError("Missing required GCP configuration: region")
        # It's OK for there to be no specific zone

        # Service account for authorization on worker instances
        self._worker_service_account = gcp_config.worker_service_account

        # Initialize clients
        self._zones_client = compute_v1.ZonesClient(credentials=self._credentials)
        self._regions_client = compute_v1.RegionsClient(credentials=self._credentials)
        self._machine_type_client = compute_v1.MachineTypesClient(credentials=self._credentials)
        self._disks_client = compute_v1.DisksClient(credentials=self._credentials)
        self._images_client = compute_v1.ImagesClient(credentials=self._credentials)
        self._billing_client = billing.CloudCatalogClient(credentials=self._credentials)
        self._billing_compute_skus: list[billing.Sku] | None = None
        self._instance_pricing_cache: dict[
            tuple[str, bool],
            dict[str, dict[str, dict[str, float | str | None]]] | None,
        ] = {}
        self._pricing_cache_file_loaded = False
        self._pricing_cache_lock = threading.Lock()

        self._logger.debug(
            f"Initialized GCP Compute Engine: project '{self._project_id}', "
            f"region '{self._region}', zone(s) '{', '.join(self._zones) or None}'"
        )

    @property
    def restartable_states(self) -> tuple[str, ...]:
        """The states a Compute Engine instance can be started again from.

        Returns:
            tuple[str, ...]: "stopped" and "terminated". Compute Engine's TERMINATED is a
            stopped VM that still exists, which is what a reclaimed spot instance becomes,
            not a deleted one.
        """
        return ("stopped", "terminated")

    def _get_compute_client(self):
        """Get or create a thread-local compute client."""
        if not hasattr(self._thread_local, "compute_client"):
            self._thread_local.compute_client = compute_v1.InstancesClient(
                credentials=self._credentials
            )
        return self._thread_local.compute_client

    def _job_id_to_tag(self, job_id: str) -> str:
        return f"{self._JOB_ID_TAG_PREFIX}{job_id}"

    def _get_pricing_cache_path(self) -> str:
        """Return path to the file-backed pricing cache (temp dir, keyed by project and region).

        Returns:
            str: Path to the file-backed pricing cache.
        """
        safe_project = re.sub(r"[^\w\-]", "_", self._project_id or "")
        safe_region = re.sub(r"[^\w\-]", "_", self._region or "")
        return os.path.join(
            tempfile.gettempdir(),
            f"cloud_tasks_gcp_pricing_{safe_project}_{safe_region}.json",
        )

    def _load_pricing_cache_from_file(self) -> None:
        """Load pricing cache from file if it exists and is not older than 24 hours.

        Returns:
            None: Loads cache into memory if valid.
        """
        with self._pricing_cache_lock:
            if self._pricing_cache_file_loaded:
                return
            self._pricing_cache_file_loaded = True
        path = self._get_pricing_cache_path()
        if not os.path.isfile(path):
            return
        try:
            # getmtime returns seconds since epoch (UTC); compare as UTC datetimes
            mtime_utc = datetime.fromtimestamp(os.path.getmtime(path), tz=timezone.utc)
            if (datetime.now(timezone.utc) - mtime_utc).total_seconds() > 24 * 3600:
                return
            with open(path) as f:
                data = json.load(f)
            with self._pricing_cache_lock:
                for key_str, value in data.items():
                    part = key_str.rsplit("|", 1)
                    if len(part) != 2:
                        continue
                    family, use_spot_str = part[0], part[1]
                    use_spot = use_spot_str.lower() == "true"
                    self._instance_pricing_cache[(family, use_spot)] = value
            self._logger.debug(f"Loaded GCP pricing cache from {path}")
        except (OSError, json.JSONDecodeError) as e:
            self._logger.debug(f"Could not load pricing cache from {path}: {e}")

    def _save_pricing_cache_to_file(self) -> None:
        """Write current in-memory pricing cache to the file in the temp directory (atomic).

        Returns:
            None: Writes in-memory cache to temp file.
        """
        path = self._get_pricing_cache_path()
        cache_dir = os.path.dirname(path)
        fd = None
        temp_path = None
        try:
            with self._pricing_cache_lock:
                data = {}
                for (family, use_spot), value in self._instance_pricing_cache.items():
                    key_str = f"{family}|{use_spot}"
                    data[key_str] = value
            fd, temp_path = tempfile.mkstemp(
                dir=cache_dir or None, suffix=".json", prefix=".cloud_tasks_gcp_pricing_"
            )
            with os.fdopen(fd, "w") as f:
                json.dump(data, f, indent=2)
                f.flush()
                try:
                    os.fsync(f.fileno())
                except OSError:
                    pass
            os.replace(temp_path, path)
            temp_path = None
            self._logger.debug(f"Saved GCP pricing cache to {path}")
        except OSError as e:
            self._logger.debug(f"Could not save pricing cache to {path}: {e}")
        finally:
            if temp_path is not None and os.path.exists(temp_path):
                try:
                    os.remove(temp_path)
                except OSError:
                    pass

    # What the account running the job has to be allowed to do, and why. Listed in the
    # warning about credentials that won't last a job, since the answer to that warning is
    # to create a service account, and the next question is always what to grant it.
    # Choosing an instance type reads prices from the Cloud Billing Catalog API, which
    # needs no role of any kind: that data is public, and the API only has to be enabled.
    _REQUIRED_ROLES = (
        ("roles/compute.instanceAdmin.v1", "create, list and terminate instances"),
        (
            "roles/iam.serviceAccountUser",
            "on the workers' service account, to attach it to instances",
        ),
        ("roles/pubsub.editor", "create and use the task and event queues"),
        ("roles/monitoring.viewer", "read the task queue depth"),
    )

    def local_credential_warning(self) -> str | None:
        """Warn when this process is running on a person's own Google credentials.

        Returns:
            A warning if the credentials came from "gcloud auth application-default login",
            which expire while a long job is still running; None for a service account,
            which does not.
        """
        if not self._credentials_are_personal:
            return None
        whose = (
            f'the service account "{self._runner_service_account}" it impersonates'
            if self._runner_service_account
            else "a service account"
        )
        roles = "\n".join(f"    {role:<32}{purpose}" for role, purpose in self._REQUIRED_ROLES)
        return (
            "This job is running on your personal Google credentials from "
            f'"gcloud auth application-default login", and refreshes the token for {whose} '
            "with them.\n"
            "Those credentials expire, in many organizations within 16 hours or less. "
            "When they do, this run can no longer start, monitor or TERMINATE its "
            "instances, and instances left running keep costing money until someone "
            "shuts them down by hand.\n"
            "To run unattended, put a service account key in the GCP configuration's "
            '"credentials_file", or start the job from a machine that has one. Naming a '
            '"runner_service_account" to impersonate is not enough on its own, because the '
            "impersonated token is refreshed with the credentials underneath it.\n"
            f"The account this ends up running as needs these roles in project "
            f'"{self._project_id}":\n'
            f"{roles}\n"
            "Instance prices are read from the Cloud Billing Catalog API, which needs no "
            "role because that data is public, but the Cloud Billing API does have to be "
            "enabled on the project."
        )

    async def get_available_instance_types(
        self, constraints: dict[str, Any] | None = None
    ) -> dict[str, dict[str, Any]]:
        """Get available instance types with their specifications.

        Args:
            constraints: Dictionary of constraints to filter instance types by. Constraints
                include::
                    "instance_types": List of regex patterns to filter instance types by name
                    "architecture": Architecture (X86_64 or ARM64)
                    "min_cpu_rank": Minimum acceptable CPU performance rank
                    "max_cpu_rank": Maximum acceptable CPU performance rank
                    "cpus_per_task": Number of vCPUs per task
                    "min_tasks_per_instance": Minimum number of tasks per instance
                    "max_tasks_per_instance": Maximum number of tasks per instance
                    "min_cpu": Minimum number of vCPUs
                    "max_cpu": Maximum number of vCPUs
                    "min_total_memory": Minimum total memory in GB
                    "max_total_memory": Maximum total memory in GB
                    "min_memory_per_cpu": Minimum memory per vCPU in GB
                    "max_memory_per_cpu": Maximum memory per vCPU in GB
                    "min_memory_per_task": Minimum memory per task in GB
                    "max_memory_per_task": Maximum memory per task in GB
                    "min_local_ssd": Minimum amount of local SSD storage in GB
                    "max_local_ssd": Maximum amount of local SSD storage in GB
                    "local_ssd_base_size": Base amount of local SSD storage in GB
                    "min_local_ssd_per_cpu": Minimum amount of local SSD storage per vCPU
                    "max_local_ssd_per_cpu": Maximum amount of local SSD storage per vCPU
                    "min_local_ssd_per_task": Minimum amount of local SSD storage per task
                    "max_local_ssd_per_task": Maximum amount of local SSD storage per task
                    "boot_disk_types": List of boot disk types to use
                    "total_boot_disk_size": Total amount of boot disk storage in GB
                    "boot_disk_base_size": Base amount of boot disk storage in GB
                    "boot_disk_per_cpu": Amount of boot disk storage per vCPU
                    "boot_disk_per_task": Amount of boot disk storage per task
                    "use_spot": Whether to filter for spot-capable instance types

        Returns:
            Dictionary mapping instance type to a dictionary of instance type specifications::
                "name": instance type name
                "cpu_family": processor type
                "cpu_rank": performance rank of the CPU model (higher is better)
                "vcpu": number of vCPUs
                "mem_gb": amount of RAM in GB
                "local_ssd_gb": amount of local SSD storage in GB
                "supported_boot_disk_types": list of boot disk types supported by the instance
                "available_boot_disk_types": list of available boot disk types after applying
                    constraints
                "boot_disk_iops": amount of boot disk IOPS (only applicable for some boot disk
                    types)
                "boot_disk_throughput": amount of boot disk throughput in MB/s (only applicable
                    for some boot disk types)
                "boot_disk_gb": amount of boot disk storage in GB
                "architecture": architecture of the instance type
                "supports_spot": whether the instance type supports spot pricing
                "description": description of the instance type
                "url": URL to the instance type details
        """
        if constraints is None:
            constraints = {}

        # GCP instance types are per-zone, so this is the catalogue of one zone: the first
        # one configured, or the region's default if none is. A type that a later zone in
        # the list doesn't offer simply fails to be created there and the creation moves on.
        zone = await self._get_default_zone()

        self._logger.debug(f"Listing available Compute Engine instance types in zone {zone}")
        self._logger.debug(f"Constraints: {constraints}")

        # List instance types in the zone
        request = compute_v1.ListMachineTypesRequest(project=self._project_id, zone=zone)
        machine_types = self._machine_type_client.list(request=request)

        instance_types = {}
        # Machine families this version has no information for are reported once each,
        # after the loop. A family holds dozens of instance types, and a line per type
        # buries everything else the run has to say
        families_without_processor: dict[str, int] = {}
        families_without_disk_types: dict[str, int] = {}
        unranked_processors: set[str] = set()

        for machine_type in machine_types:
            if constraints.get("instance_types") is not None:
                match_ok = False
                for type_filter in constraints["instance_types"]:
                    if re.match(type_filter, machine_type.name):
                        match_ok = True
                        break
                if not match_ok:
                    continue

            local_ssd_size = 0
            if "local ssd" in machine_type.description.lower():
                # Write a regex to extract the size from the description:
                # "32 vCPUs, 256 GB RAM, 6 local SSD"
                match = re.search(r", (\d+) local ssd", machine_type.description.lower())
                if match:
                    local_ssd_size = int(match.group(1)) * self._ONE_LOCAL_SSD_SIZE

            processor_family = None
            performance_rank = 0
            machine_type_family = machine_type.name.split("-")[0]
            if machine_type_family in self._MACHINE_TYPE_FAMILY_TO_PROCESSOR_TYPE:
                processor_family = self._MACHINE_TYPE_FAMILY_TO_PROCESSOR_TYPE[machine_type_family]
                if processor_family in self._PROCESSOR_FAMILY_TO_PERFORMANCE_RANKING:
                    performance_rank = self._PROCESSOR_FAMILY_TO_PERFORMANCE_RANKING[
                        processor_family
                    ]
                elif processor_family != self._UNKNOWN_PROCESSOR:
                    # "Unknown" is what the table deliberately says for a family whose
                    # processor isn't published, such as the TPU hosts; rank 0 is the
                    # intended answer, so reporting it as a gap in the tables is noise
                    unranked_processors.add(processor_family)
            else:
                families_without_processor[machine_type_family] = (
                    families_without_processor.get(machine_type_family, 0) + 1
                )
                continue

            boot_disk_iops = constraints.get("boot_disk_iops")
            if boot_disk_iops is None:
                boot_disk_iops = self._DEFAULT_BOOT_DISK_IOPS
            boot_disk_throughput = constraints.get("boot_disk_throughput")
            if boot_disk_throughput is None:
                boot_disk_throughput = self._DEFAULT_BOOT_DISK_THROUGHPUT
            if machine_type_family in self._MACHINE_TYPE_FAMILY_TO_DISK_TYPES:
                supported_boot_disk_types = self._MACHINE_TYPE_FAMILY_TO_DISK_TYPES[
                    machine_type_family
                ]
            else:
                families_without_disk_types[machine_type_family] = (
                    families_without_disk_types.get(machine_type_family, 0) + 1
                )
                continue
            boot_disk_types = constraints.get("boot_disk_types")
            if boot_disk_types is None:
                available_boot_disk_types = supported_boot_disk_types
            else:
                available_boot_disk_types = []
                for boot_disk_type in boot_disk_types:
                    if boot_disk_type not in self._DISK_TYPES:
                        raise ValueError(f"Invalid boot disk type: {boot_disk_type}")
                    if boot_disk_type in supported_boot_disk_types:
                        available_boot_disk_types.append(boot_disk_type)

            instance_info = {
                "name": machine_type.name,
                "cpu_family": processor_family,
                "cpu_rank": performance_rank,
                "vcpu": machine_type.guest_cpus,
                "mem_gb": machine_type.memory_mb / 1024.0,
                "architecture": (
                    machine_type.architecture.upper() if machine_type.architecture else "X86_64"
                ),
                "local_ssd_gb": local_ssd_size,  # Except for dedicated SSDs
                "boot_disk_gb": 0,  # Will fill in later
                "supported_boot_disk_types": supported_boot_disk_types,
                "available_boot_disk_types": available_boot_disk_types,
                "boot_disk_iops": boot_disk_iops,
                "boot_disk_throughput": boot_disk_throughput,
                "supports_spot": True,  # There is no other informationa available
                "description": machine_type.description,
                # https://www.googleapis.com/compute/v1/projects/[project]/zones/
                # [zone]/machineTypes/[name]
                "url": machine_type.self_link,
            }

            boot_disk_gb = self._get_boot_disk_size(instance_info, constraints)
            instance_info["boot_disk_gb"] = boot_disk_gb

            if self._instance_matches_constraints(instance_info, constraints):
                instance_types[machine_type.name] = instance_info

        self._log_skipped_machine_families(
            families_without_processor, families_without_disk_types, unranked_processors
        )

        return instance_types

    def _log_skipped_machine_families(
        self,
        families_without_processor: dict[str, int],
        families_without_disk_types: dict[str, int],
        unranked_processors: set[str],
    ) -> None:
        """Report the machine families that were passed over, a line for each reason.

        Google adds machine families faster than this table is updated, and each new one
        arrives with dozens of instance types. Naming the families, with how many instance
        types each cost, says the same thing in one line as a line per instance type did.

        Parameters:
            families_without_processor: Machine family to the number of instance types
                skipped because the family has no entry in the processor table
            families_without_disk_types: Machine family to the number of instance types
                skipped because the family has no entry in the boot disk table
            unranked_processors: Processor families with no performance ranking
        """

        def describe(families: dict[str, int]) -> str:
            """Render the families and their instance type counts for a log line.

            Parameters:
                families: Machine family to the number of instance types it accounted for.

            Returns:
                str: The families in name order as "family (count)", comma-separated.
            """
            return ", ".join(f"{family} ({count})" for family, count in sorted(families.items()))

        if families_without_processor:
            self._logger.warning(
                f"Skipped {sum(families_without_processor.values())} instance type(s) in "
                "machine families this version has no processor information for: "
                f"{describe(families_without_processor)}"
            )
        if families_without_disk_types:
            self._logger.warning(
                f"Skipped {sum(families_without_disk_types.values())} instance type(s) in "
                "machine families this version has no boot disk information for: "
                f"{describe(families_without_disk_types)}"
            )
        for processor_family in sorted(unranked_processors):
            self._logger.warning(
                f"Processor family '{processor_family}' is not in the processor type "
                "ranking; ranking will be 0"
            )

    async def _get_billing_compute_skus(self) -> list[billing.Sku]:
        """Get and cache the billing compute SKUs."""
        if self._billing_compute_skus is not None:
            return self._billing_compute_skus

        # Get pricing from Cloud Billing Catalog API
        service_name = "Compute Engine"

        # Make pricing request
        request = billing.ListServicesRequest()
        services = self._billing_client.list_services(request=request)

        # Find compute service
        compute_service = None
        for service in services:
            if service.display_name == service_name:
                compute_service = service
                break

        if not compute_service:
            raise RuntimeError(
                f"Could not find compute service '{service_name}' in billing catalog"
            )

        # Get SKUs for the service
        self._logger.debug("Retrieving all SKUs for compute service")
        sku_request = billing.ListSkusRequest(parent=compute_service.name)
        self._billing_compute_skus = list(self._billing_client.list_skus(request=sku_request))

        return self._billing_compute_skus

    def _extract_pricing_info(
        self,
        machine_family: str,
        sku: Any,
        expected_units: str | tuple[str, ...],
        component_name: str,
    ) -> Any | None:
        """
        Extract pricing information from a SKU.

        Args:
            sku: The SKU object containing pricing information
            expected_units: Expected usage unit (e.g., 'h', 'GiBy.h', 'GiBy.mo')
            component_name: Name of the component (e.g., 'core', 'ram', 'local SSD')

        Returns:
            Pricing tier information if successful, None if any validation fails
        """
        if isinstance(expected_units, str):
            expected_units = (expected_units,)

        pricing_info = list(sku.pricing_info)
        if len(pricing_info) == 0:
            self._logger.warning(
                f"No pricing info found for {machine_family} {component_name} SKU "
                f'"{sku.description}"; these instance types will be ignored'
            )
            return None
        if len(pricing_info) > 1:
            self._logger.warning(
                f"Multiple pricing info found for {machine_family} {component_name} SKU "
                f'"{sku.description}"; these instance types will be ignored'
            )
            return None

        usage_unit = pricing_info[0].pricing_expression.usage_unit
        if usage_unit not in expected_units:
            self._logger.warning(
                f'{machine_family} {component_name} SKU "{sku.description}" '
                f"has unknown pricing unit: {usage_unit} (expected {expected_units}); "
                "these instance types will be ignored"
            )
            return None

        pricing_tiers = list(pricing_info[0].pricing_expression.tiered_rates)
        if len(pricing_tiers) == 0:
            self._logger.warning(
                f"No tiered rates found for {machine_family} {component_name} SKU "
                f'"{sku.description}"; these instance types will be ignored'
            )
            return None
        good_pricing_tier = None
        first_pricing_tier = None
        for pricing_tier in pricing_tiers:
            if first_pricing_tier is None:
                first_pricing_tier = pricing_tier
            if pricing_tier.unit_price.nanos > 0:  # We really need to handle tiered pricing
                if good_pricing_tier is not None:
                    self._logger.warning(
                        f"Multiple pricing tiers found for {machine_family} {component_name} SKU "
                        f'"{sku.description}"; using first one'
                    )
                else:
                    good_pricing_tier = pricing_tier
        if good_pricing_tier is None:
            good_pricing_tier = first_pricing_tier  # Take the first even if it's zero
        if good_pricing_tier is None:
            self._logger.warning(
                f"No pricing tier found for {machine_family} {component_name} SKU "
                f'"{sku.description}"; these instance types will be ignored'
            )
            return None

        return good_pricing_tier

    def _match_sku(self, match_string, error_string, set_sku, sku, sku_description, machine_family):
        if match_string in sku_description:
            if set_sku is not None:
                self._logger.warning(
                    f"Multiple {error_string} SKUs found for {machine_family} in region "
                    f"{self._region} (choosing first one):"
                )
                self._logger.warning(f"  {set_sku.description}")
                self._logger.warning(f"  {sku.description}")
                return set_sku, True
            else:
                return sku, True
        return set_sku, False

    async def get_instance_pricing(
        self,
        instance_types: dict[str, dict[str, Any]],
        *,
        use_spot: bool = False,
        boot_disk_constraints: dict[str, Any] | None = None,
    ) -> dict[str, dict[str, dict[str, dict[str, float | str | None] | None]]]:
        """
        Get the hourly price for one or more specific instance types.

        Note that GCP pricing is per-region (not per-zone) for both on-demand and spot instances
        so we return the pricing for the region followed by a wildcard for the zone like
        us-central1-*.

        Args:
            instance_types: A dictionary mapping instance type to a dictionary of instance type
                specifications as returned by get_available_instance_types().
            use_spot: Whether to use spot pricing
            boot_disk_constraints: Dictionary of constraints used to determine the boot disk type and
                size. These are from the same config as the instance type constraints but are not
                used to filter instances.

        Returns:
            A dictionary mapping instance type to a dictionary of zones, which contains a dictionary
            of boot disk types, which contains a dictionary of hourly price in USD::
                "cpu_price": Total price of CPU in USD/hour
                "per_cpu_price": Price of CPU in USD/vCPU/hour
                "mem_price": Total price of RAM in USD/hour
                "mem_per_gb_price": Price of RAM in USD/GB/hour
                "boot_disk_type": Type of boot disk being used for pricing
                "boot_disk_price": Total price of boot disk in USD/hour
                "boot_disk_per_gb_price": Price of boot disk in USD/GB/hour
                "boot_disk_per_iops_price": Price of one boot disk IOPS in USD/hour
                "boot_disk_iops_price": Price of provisioned boot disk IOPS in USD/hour
                "boot_disk_per_throughput_price": Price of boot disk throughput in USD/GiBi/hour
                "boot_disk_throughput_price": Price of provisioned boot disk throughput in USD/hour
                "local_ssd_price": Total price of local SSD in USD/hour
                "local_ssd_per_gb_price": Price of local SSD in USD/GB/hour
                "total_price": Total price of instance in USD/hour
                "total_price_per_cpu": Total price of instance in USD/vCPU/hour
                "zone": availability zone
            Plus the original instance type info keyed by availability zone. If any price is not
            available, it is set to None.
        """
        self._logger.debug(
            f"Getting pricing for {len(instance_types)} instance types (spot: {use_spot})"
        )
        self._logger.debug(f"Boot disk constraints: {boot_disk_constraints}")

        self._load_pricing_cache_from_file()

        ret: dict[str, dict[str, dict[str, dict[str, float | str | None]]]] = {}
        cache_modified = False

        if len(instance_types) == 0:
            self._logger.debug("No instance types provided")
            return cast(dict[str, dict[str, dict[str, dict[str, float | str | None] | None]]], ret)

        # Lookup pricing for each instance type
        for machine_type, machine_info in instance_types.items():
            self._logger.debug(
                f"Getting pricing for instance type: {machine_type} (spot: {use_spot})"
            )

            # Extract the machine family from the machine type name
            # This could look like "n1-standard-1" or "c4a-highmem-72-lssd"
            machine_name_parts = machine_type.split("-")
            machine_family = machine_name_parts[0]
            # Normally the size of the machine type (e.g. -64) is at the end of the name, but
            # machine types ending in -lssd are a special case. Here the size is at the second to
            # last position. Also we have to infer the size of the local SSD.
            is_lssd = False
            if machine_name_parts[-1] == "lssd":
                is_lssd = True
                machine_family_for_cache = machine_name_parts[0] + "-" + machine_name_parts[-1]
            else:
                machine_family_for_cache = machine_name_parts[0]
            cache_key = (machine_family_for_cache, use_spot)

            # GCP pricing is specific to a machine family, which is then scaled by the number of
            # vCPUs and memory, so we just cache the pricing for the machine family and use that for
            # all instance types in the family.
            if cache_key in self._instance_pricing_cache:
                # Cache hit!
                ret_val = self._instance_pricing_cache[cache_key]
                if ret_val is None:  # No pricing info available
                    ret[machine_type] = {}
                    continue
                ret_val = copy.deepcopy(ret_val)  # Since we're going to mutate it
                zone_val = ret_val.get(f"{self._region}-*")
                if zone_val is None:  # pragma: no cover
                    raise RuntimeError("Internal error while finding pricing: region has changed")
                for boot_disk_type, zone_boot_val in zone_val.items():
                    # Add the instance type info to the return value
                    zone_boot_val.update(machine_info)
                    # Update the pricing info with the new vCPU and memory info
                    per_cpu_price = cast(float, zone_boot_val["per_cpu_price"])
                    per_gb_ram_price = cast(float, zone_boot_val["mem_per_gb_price"])
                    per_gb_local_ssd_price = cast(float, zone_boot_val["local_ssd_per_gb_price"])
                    per_gb_boot_disk_price = cast(float, zone_boot_val["boot_disk_per_gb_price"])
                    cpu_price = per_cpu_price * machine_info["vcpu"]
                    ram_price = per_gb_ram_price * machine_info["mem_gb"]
                    local_ssd_price = per_gb_local_ssd_price * machine_info["local_ssd_gb"]
                    boot_disk_per_iops_price: float = 0.0
                    boot_disk_iops_price: float = 0.0
                    boot_disk_per_throughput_price: float = 0.0
                    boot_disk_throughput_price: float = 0.0
                    match boot_disk_type:
                        case "pd-extreme":
                            boot_disk_per_iops_price = cast(
                                float, zone_boot_val["boot_disk_per_iops_price"]
                            )
                            boot_disk_iops_price = (
                                boot_disk_per_iops_price * machine_info["boot_disk_iops"]
                            )
                        case "hd-balanced":
                            boot_disk_per_iops_price = cast(
                                float, zone_boot_val["boot_disk_per_iops_price"]
                            )
                            boot_disk_per_throughput_price = cast(
                                float,
                                zone_boot_val["boot_disk_per_throughput_price"],
                            )
                            boot_disk_iops_price = (
                                boot_disk_per_iops_price * machine_info["boot_disk_iops"]
                            )
                            boot_disk_throughput_price = (
                                boot_disk_per_throughput_price
                                * machine_info["boot_disk_throughput"]
                            )
                    boot_disk_price = (
                        per_gb_boot_disk_price * machine_info["boot_disk_gb"]
                        + boot_disk_iops_price
                        + boot_disk_throughput_price
                    )
                    total_price = cpu_price + ram_price + local_ssd_price + boot_disk_price
                    zone_boot_val["cpu_price"] = round(cpu_price, 6)
                    zone_boot_val["mem_price"] = round(ram_price, 6)
                    zone_boot_val["local_ssd_price"] = round(local_ssd_price, 6)
                    zone_boot_val["boot_disk_per_iops_price"] = boot_disk_per_iops_price
                    zone_boot_val["boot_disk_iops_price"] = round(boot_disk_iops_price, 6)
                    zone_boot_val["boot_disk_per_throughput_price"] = boot_disk_per_throughput_price
                    zone_boot_val["boot_disk_throughput_price"] = round(
                        boot_disk_throughput_price, 6
                    )
                    zone_boot_val["boot_disk_price"] = round(boot_disk_price, 6)
                    zone_boot_val["total_price"] = round(total_price, 6)
                    zone_boot_val["total_price_per_cpu"] = round(
                        total_price / machine_info["vcpu"], 6
                    )
                ret[machine_type] = ret_val
                continue

            # Cache miss! Now we search through all the SKUs to find the ones we need.

            core_sku = None
            ram_sku = None
            boot_disk_skus = {
                "pd-standard": None,
                "pd-balanced": None,
                "pd-ssd": None,
                "pd-extreme": None,
                "hd-balanced": None,
            }
            pd_extreme_iops_sku = None
            hd_balanced_iops_sku = None
            hd_balanced_throughput_sku = None
            local_ssd_sku = None

            # Save None to mark we tried, even if we don't eventually find a match
            self._instance_pricing_cache[cache_key] = None
            cache_modified = True

            # Find matching SKU for the instance type in this region.
            # This is kind of a hack because we are figuring out which SKU to use based on
            # its description, but there's nothing else we can do. However, there may be errors
            # here if there are descriptions that we don't parse correctly.
            for sku in await self._get_billing_compute_skus():
                sku_description = sku.description.lower()

                # We don't like SKUs that are for various types of reserved instances
                if (
                    "sole tenancy" in sku_description
                    or "custom" in sku_description
                    or "commitment" in sku_description
                ):
                    continue

                # Skip if this SKU doesn't match our region
                if self._region not in sku.service_regions:
                    continue
                # print(sku)

                # Check if this is the SKU for the boot disk type we want
                if (
                    "regional" in sku_description
                    or "asynchronous" in sku_description
                    or "confidential" in sku_description
                ):
                    continue

                boot_disk_skus["pd-standard"], found = self._match_sku(
                    "storage pd capacity",
                    "PD Standard",
                    boot_disk_skus["pd-standard"],
                    sku,
                    sku_description,
                    machine_family,
                )
                if found:
                    continue

                boot_disk_skus["pd-balanced"], found = self._match_sku(
                    "balanced pd capacity",
                    "PD Balanced",
                    boot_disk_skus["pd-balanced"],
                    sku,
                    sku_description,
                    machine_family,
                )
                if found:
                    continue

                boot_disk_skus["pd-ssd"], found = self._match_sku(
                    "ssd backed pd capacity",
                    "PD SSD",
                    boot_disk_skus["pd-ssd"],
                    sku,
                    sku_description,
                    machine_family,
                )
                if found:
                    continue

                boot_disk_skus["pd-extreme"], found = self._match_sku(
                    "extreme pd capacity",
                    "PD Extreme",
                    boot_disk_skus["pd-extreme"],
                    sku,
                    sku_description,
                    machine_family,
                )
                if found:
                    continue

                boot_disk_skus["hd-balanced"], found = self._match_sku(
                    "hyperdisk balanced capacity",
                    "HD Balanced",
                    boot_disk_skus["hd-balanced"],
                    sku,
                    sku_description,
                    machine_family,
                )
                if found:
                    continue

                pd_extreme_iops_sku, found = self._match_sku(
                    "extreme pd iops",
                    "PD Extreme IOPS",
                    pd_extreme_iops_sku,
                    sku,
                    sku_description,
                    machine_family,
                )
                if found:
                    continue

                hd_balanced_iops_sku, found = self._match_sku(
                    "hyperdisk balanced iops",
                    "HD Balanced IOPS",
                    hd_balanced_iops_sku,
                    sku,
                    sku_description,
                    machine_family,
                )
                if found:
                    continue

                hd_balanced_throughput_sku, found = self._match_sku(
                    "hyperdisk balanced throughput",
                    "HD Balanced Throughput",
                    hd_balanced_throughput_sku,
                    sku,
                    sku_description,
                    machine_family,
                )

                # Skip if this SKU doesn't match our instance type
                if f"{machine_family} " not in sku_description:
                    continue

                # Skip if this SKU is for local SSDs and our instance type doesn't have them
                # This is necessary because there are instance types like "n1-standard-2"
                # and "n1-standard-2-lssd" and we only want to include the LSSD pricing for the
                # -lssd instance type.
                if "local ssd" in sku_description and not is_lssd:
                    continue

                # Skip if this SKU is for preemptible instances and we don't want preemptible
                # instances, or if it's for non-preemptible instances and we do want preemptible
                # instances
                if ("preemptible" in sku_description and not use_spot) or (
                    "preemptible" not in sku_description and use_spot
                ):
                    continue

                # Save the SKU for core, ram, and local SSD
                core_sku, found = self._match_sku(
                    "instance core", "core", core_sku, sku, sku_description, machine_family
                )
                if found:
                    continue

                ram_sku, found = self._match_sku(
                    "instance ram", "ram", ram_sku, sku, sku_description, machine_family
                )
                if found:
                    continue

                local_ssd_sku, found = self._match_sku(
                    "local ssd", "local SSD", local_ssd_sku, sku, sku_description, machine_family
                )
                if found:
                    continue

            # From this point on we at least want the machine type to be in the return value
            ret[machine_type] = {}

            if core_sku is None:
                self._logger.warning(
                    f"No core SKU found for instance family {machine_family} in region "
                    f"{self._region}; ignoring these instance types"
                )
                continue
            if ram_sku is None:
                self._logger.warning(
                    f"No ram SKU found for instance family {machine_family} in region "
                    f"{self._region}; ignoring these instance types"
                )
                continue

            if boot_disk_skus["pd-standard"] is None:
                self._logger.warning(
                    f"No PD Standard boot disk SKU found for instance family {machine_family} "
                    f"in region {self._region}; ignoring these instance types"
                )
                continue
            if boot_disk_skus["pd-balanced"] is None:
                self._logger.warning(
                    f"No PD Balanced boot disk SKU found for instance family {machine_family} "
                    f"in region {self._region}; ignoring these instance types"
                )
                continue
            if boot_disk_skus["pd-ssd"] is None:
                self._logger.warning(
                    f"No PD SSD boot disk SKU found for instance family {machine_family} "
                    f"in region {self._region}; ignoring these instance types"
                )
                continue
            if boot_disk_skus["pd-extreme"] is None:
                self._logger.warning(
                    f"No PD Extreme boot disk SKU found for instance family {machine_family} "
                    f"in region {self._region}; ignoring these instance types"
                )
                continue
            if boot_disk_skus["hd-balanced"] is None:
                self._logger.warning(
                    f"No HD Balanced boot disk SKU found for instance family {machine_family} "
                    f"in region {self._region}; ignoring these instance types"
                )
                continue

            if pd_extreme_iops_sku is None:
                self._logger.warning(
                    f"No PD Extreme IOPS SKU found for instance family {machine_family} "
                    f"in region {self._region}; ignoring these instance types"
                )
                continue
            if hd_balanced_iops_sku is None:
                self._logger.warning(
                    f"No HD Balanced IOPS SKU found for instance family {machine_family} "
                    f"in region {self._region}; ignoring these instance types"
                )
                continue
            if hd_balanced_throughput_sku is None:
                self._logger.warning(
                    f"No HD Balanced Throughput SKU found for instance family {machine_family} "
                    f"in region {self._region}; ignoring these instance types"
                )
                continue

            if is_lssd and local_ssd_sku is None:
                self._logger.warning(
                    f"No local SSD SKU found for instance family {machine_family} "
                    f"in region {self._region}; ignoring these instance types"
                )
                continue

            self._logger.debug(f'Matching        core SKU found: "{core_sku.description}"')
            self._logger.debug(f'Matching         ram SKU found: "{ram_sku.description}"')
            self._logger.debug(
                f'Matching PD Standard SKU found: "{boot_disk_skus["pd-standard"].description}"'
            )
            self._logger.debug(
                f'Matching PD Balanced SKU found: "{boot_disk_skus["pd-balanced"].description}"'
            )
            self._logger.debug(
                f'Matching PD SSD boot SKU found: "{boot_disk_skus["pd-ssd"].description}"'
            )
            self._logger.debug(
                f'Matching PD Extreme  SKU found: "{boot_disk_skus["pd-extreme"].description}"'
            )
            self._logger.debug(
                f'Matching HD Balanced SKU found: "{boot_disk_skus["hd-balanced"].description}"'
            )
            self._logger.debug(
                f'Matching PD Extreme IOPS SKU found: "{pd_extreme_iops_sku.description}"'
            )
            self._logger.debug(
                f'Matching HD Balanced IOPS SKU found: "{hd_balanced_iops_sku.description}"'
            )
            self._logger.debug(
                f'Matching HD Balanced Throughput SKU found: "{hd_balanced_throughput_sku.description}"'
            )

            if local_ssd_sku is not None:
                self._logger.debug(f'Matching LSSD SKU found: "{local_ssd_sku.description}"')

            # Extract price info for CPU
            cpu_pricing_info = self._extract_pricing_info(machine_family, core_sku, "h", "core")
            if cpu_pricing_info is None:
                continue

            # Extract price info for RAM
            # TODO Supporting both GiBy.h and GBy.h is probably wrong because we're dividing
            # by the wrong number, but hopefully it won't make a big difference
            ram_pricing_info = self._extract_pricing_info(
                machine_family, ram_sku, ("GiBy.h", "GBy.h"), "ram"
            )
            if ram_pricing_info is None:
                continue

            # Extract price info for boot disk
            boot_disk_pricing_info = {}
            for boot_disk_type in boot_disk_skus:
                boot_disk_pricing_info[boot_disk_type] = self._extract_pricing_info(
                    machine_family, boot_disk_skus[boot_disk_type], "GiBy.mo", "boot disk"
                )
                if boot_disk_pricing_info[boot_disk_type] is None:
                    continue

            pd_extreme_iops_pricing_info = self._extract_pricing_info(
                machine_family, pd_extreme_iops_sku, "mo", "PD Extreme IOPS"
            )
            if pd_extreme_iops_pricing_info is None:
                continue
            hd_balanced_iops_pricing_info = self._extract_pricing_info(
                machine_family, hd_balanced_iops_sku, "mo", "HD Balanced IOPS"
            )
            if hd_balanced_iops_pricing_info is None:
                continue
            hd_balanced_throughput_pricing_info = self._extract_pricing_info(
                machine_family, hd_balanced_throughput_sku, "mo", "HD Balanced Throughput"
            )
            if hd_balanced_throughput_pricing_info is None:
                continue

            # Extract price info for local SSD if present
            local_ssd_pricing_info = None
            if local_ssd_sku is not None:
                local_ssd_pricing_info = self._extract_pricing_info(
                    machine_family, local_ssd_sku, "GiBy.mo", "local SSD"
                )
                if local_ssd_pricing_info is None:
                    continue

            per_cpu_price = cast(float, cpu_pricing_info.unit_price.nanos / 1e9)
            per_gb_ram_price = cast(float, ram_pricing_info.unit_price.nanos / 1e9)

            cpu_price = per_cpu_price * machine_info["vcpu"]
            ram_price = per_gb_ram_price * machine_info["mem_gb"]
            no_boot_disk_total_price = cpu_price + ram_price

            self._logger.debug(f"Core price: ${per_cpu_price:.6f}/vCPU/hour ({cpu_price:.6f}/hour)")
            self._logger.debug(
                f"Ram price:  ${per_gb_ram_price:.6f}/GB/hour ({ram_price:.6f}/hour)"
            )

            local_ssd_price = 0
            per_gb_local_ssd_price = 0
            if local_ssd_pricing_info is not None:
                if not is_lssd:  # pragma: no cover
                    raise RuntimeError(
                        f"Local SSD SKU found for non-LSSD instance type: {machine_type}"
                    )
                per_gb_local_ssd_price = (
                    local_ssd_pricing_info.unit_price.nanos / 1e9 / self._HOURS_PER_MONTH
                )  # GiBy.mo -> GiBy/hour
                local_ssd_price = per_gb_local_ssd_price * machine_info["local_ssd_gb"]
                no_boot_disk_total_price += local_ssd_price
                self._logger.debug(
                    f"Local SSD price: ${per_gb_local_ssd_price:.6f}/GB/hour "
                    f"({local_ssd_price:.6f}/hour)"
                )

            # Now go through each boot disk type and create a separate pricing entry for
            # it for this instance type

            pricing_by_boot_disk = {}
            ret_val = {f"{self._region}-*": pricing_by_boot_disk}

            # We return pricing for all supported boot disk types, even if they have not been
            # selected by the constraints; the user of the pricing info has to enforce those
            # constraints
            for boot_disk_type in machine_info["supported_boot_disk_types"]:
                self._logger.debug(f"For boot disk type: {boot_disk_type}")
                if (
                    boot_disk_type not in boot_disk_pricing_info
                    or boot_disk_pricing_info[boot_disk_type] is None
                ):
                    self._logger.warning(
                        f"  No pricing info was found for boot disk type {boot_disk_type}; skipping"
                    )
                    continue
                per_gb_boot_disk_price = (
                    boot_disk_pricing_info[boot_disk_type].unit_price.nanos
                    / 1e9
                    / self._HOURS_PER_MONTH
                )  # GiBy.mo -> GiBy/hour
                boot_disk_price = per_gb_boot_disk_price * machine_info["boot_disk_gb"]
                self._logger.debug(
                    f"  Boot disk storage price: ${per_gb_boot_disk_price:.6f}/GB/hour "
                    f"({boot_disk_price:.6f}/hour)"
                )

                per_iops_price = (
                    pd_extreme_iops_pricing_info.unit_price.nanos / 1e9 / self._HOURS_PER_MONTH
                )
                per_throughput_price = (
                    hd_balanced_throughput_pricing_info.unit_price.nanos
                    / 1e9
                    / self._HOURS_PER_MONTH
                )
                boot_disk_per_iops_price = 0
                boot_disk_per_throughput_price = 0
                iops_price = 0
                throughput_price = 0

                match boot_disk_type:
                    case "pd-extreme":
                        boot_disk_per_iops_price = per_iops_price
                        iops_price = per_iops_price * machine_info["boot_disk_iops"]
                        self._logger.debug(
                            f"  Boot disk {machine_info['boot_disk_iops']} IOPS price: "
                            f"${iops_price:.6f}/hour"
                        )
                    case "hd-balanced":
                        boot_disk_per_iops_price = per_iops_price
                        boot_disk_per_throughput_price = per_throughput_price
                        iops_price = per_iops_price * machine_info["boot_disk_iops"]
                        throughput_price = (
                            per_throughput_price * machine_info["boot_disk_throughput"]
                        )
                        self._logger.debug(
                            f"  Boot disk {machine_info['boot_disk_iops']} IOPS price: "
                            f"${iops_price:.6f}/hour"
                        )
                        self._logger.debug(
                            f"  Boot disk {machine_info['boot_disk_throughput']} "
                            f"throughput price: ${throughput_price:.6f}/hour"
                        )

                total_price = (
                    no_boot_disk_total_price + boot_disk_price + iops_price + throughput_price
                )

                # Round off the total price to 6 decimal places to avoid floating point
                # precision issues
                total_price = round(total_price, 6)
                self._logger.debug(f"  Total price: ${total_price:.6f}/hour")

                pricing_by_boot_disk[boot_disk_type] = {
                    "cpu_price": round(cpu_price, 6),  # CPU price
                    "per_cpu_price": round(per_cpu_price, 6),  # Per-CPU price
                    "mem_price": round(ram_price, 6),  # Memory price
                    "mem_per_gb_price": round(per_gb_ram_price, 6),  # Per-GB price
                    "local_ssd_price": round(local_ssd_price, 6),  # Local SSD price
                    "local_ssd_per_gb_price": round(per_gb_local_ssd_price, 6),  # Per-GB price
                    "boot_disk_type": boot_disk_type,
                    "boot_disk_price": round(boot_disk_price, 6),  # Boot disk price
                    "boot_disk_per_gb_price": round(per_gb_boot_disk_price, 6),  # Per-GB price
                    "boot_disk_per_iops_price": boot_disk_per_iops_price,  # Per-IOPS price
                    "boot_disk_iops_price": round(iops_price, 6),  # Boot disk IOPS price
                    "boot_disk_per_throughput_price": boot_disk_per_throughput_price,  # Per-throughput price
                    "boot_disk_throughput_price": round(
                        throughput_price, 6
                    ),  # Boot disk throughput price
                    "total_price": round(total_price, 6),  # Total price
                    "total_price_per_cpu": round(
                        total_price / machine_info["vcpu"], 6
                    ),  # Total price per CPU
                    "zone": f"{self._region}-*",
                    **machine_info,
                }

            # We only cache the pricing info for the machine family
            self._instance_pricing_cache[cache_key] = ret_val
            cache_modified = True

            if pricing_by_boot_disk == {}:
                self._logger.warning(
                    "No pricing info found for any boot disk type for instance type "
                    f"{machine_type}; skipping"
                )
                continue

            # Add the instance type info to the return value
            ret[machine_type] = ret_val

        if cache_modified:
            self._save_pricing_cache_to_file()

        return cast(dict[str, dict[str, dict[str, dict[str, float | str | None] | None]]], ret)

    async def get_optimal_instance_type(
        self, constraints: dict[str, Any] | None = None
    ) -> dict[str, float | str | None]:
        """
        Get the most cost-effective GCP instance type that meets the constraints.

        Args:
            constraints: Dictionary of constraints to filter instance types by. Constraints
                include::
                    "instance_types": List of regex patterns to filter instance types by name
                    "architecture": Architecture (X86_64 or ARM64)
                    "min_cpu_rank": Minimum acceptable CPU performance rank
                    "max_cpu_rank": Maximum acceptable CPU performance rank
                    "cpus_per_task": Number of vCPUs per task
                    "min_tasks_per_instance": Minimum number of tasks per instance
                    "max_tasks_per_instance": Maximum number of tasks per instance
                    "min_cpu": Minimum number of vCPUs
                    "max_cpu": Maximum number of vCPUs
                    "min_total_memory": Minimum total memory in GB
                    "max_total_memory": Maximum total memory in GB
                    "min_memory_per_cpu": Minimum memory per vCPU in GB
                    "max_memory_per_cpu": Maximum memory per vCPU in GB
                    "min_memory_per_task": Minimum memory per task in GB
                    "max_memory_per_task": Maximum memory per task in GB
                    "min_local_ssd": Minimum amount of local SSD storage in GB
                    "max_local_ssd": Maximum amount of local SSD storage in GB
                    "local_ssd_base_size": Base amount of local SSD storage in GB
                    "min_local_ssd_per_cpu": Minimum amount of local SSD storage per vCPU
                    "max_local_ssd_per_cpu": Maximum amount of local SSD storage per vCPU
                    "min_local_ssd_per_task": Minimum amount of local SSD storage per task
                    "max_local_ssd_per_task": Maximum amount of local SSD storage per task
                    "boot_disk_types": List of boot disk types to use
                    "total_boot_disk_size": Total amount of boot disk storage in GB
                    "boot_disk_base_size": Base amount of boot disk storage in GB
                    "boot_disk_per_cpu": Amount of boot disk storage per vCPU
                    "boot_disk_per_task": Amount of boot disk storage per task
                    "use_spot": Whether to filter for spot-capable instance types

        Returns:
            Dictionary of instance type pricing info as would be returned by get_instance_pricing
        """
        if constraints is None:
            constraints = {}

        self._logger.debug(
            f"Getting optimal instance type in region {self._region} and zone(s) "
            f"{', '.join(self._zones) or None}"
        )
        self._logger.debug(f"Constraints: {constraints}")

        if constraints.get("boot_disk_types") is None or constraints.get("boot_disk_types") == []:
            self._logger.warning(
                "No boot disk types specified; this will make all relevant types available and "
                "likely result in the selection of the slowest boot disk available"
            )

        avail_instance_types = await self.get_available_instance_types(constraints)
        self._logger.debug(
            f"Found {len(avail_instance_types)} available instance types in region "
            f"{self._region} and zone(s) {', '.join(self._zones) or None}"
        )

        if not avail_instance_types:
            await self._report_no_instance_types(constraints)
            raise NoInstanceTypeError("No instance type meets requirements")

        use_spot = constraints.get("use_spot")
        if use_spot is None:
            use_spot = False
        pricing_data = await self.get_instance_pricing(
            avail_instance_types,
            use_spot=use_spot,
            boot_disk_constraints=constraints,
        )

        # Rearrange the pricing data into a dictionary of (machine_type, zone, boot_disk_type) ->
        # price info dict
        zone_pricing_data: dict[tuple[str, str, str], dict[str, float | str | None]] = {}
        for machine_type, price in pricing_data.items():
            if price is None:
                self._logger.debug(f"No pricing data found for {machine_type}; ignoring")
                continue
            for zone, price_in_zone in price.items():
                if price_in_zone is None:
                    self._logger.debug(
                        f"No pricing data found for {machine_type} in zone {zone}; ignoring"
                    )
                    continue
                for boot_disk_type, price_info in price_in_zone.items():
                    if price_info is None:
                        continue
                    # Filter out the boot disk types that were not selected by the constraints
                    avail_types = price_info.get("available_boot_disk_types")
                    if not isinstance(avail_types, list):
                        self._logger.warning(
                            "available_boot_disk_types is not a list: type=%s value=%s "
                            "machine_type=%s zone=%s",
                            type(avail_types).__name__,
                            avail_types,
                            machine_type,
                            zone,
                        )
                        continue
                    if boot_disk_type not in avail_types:
                        continue
                    zone_pricing_data[(machine_type, zone, boot_disk_type)] = price_info

        if len(zone_pricing_data) == 0:
            raise NoInstanceTypeError(
                self._describe_unpriced_instance_types(avail_instance_types, constraints)
            )

        # Select instance with the lowest price
        priced_instances = [
            (machine_type, zone, boot_disk_type, price_info)
            for (machine_type, zone, boot_disk_type), price_info in zone_pricing_data.items()
        ]
        # Sort by what it costs to run one task, then by the most tasks and the most vCPUs
        # (this gives us the cheapest instance type that gets the most done per instance).
        # The price of a vCPU is not the price of the work: when a task can't use a whole
        # vCPU's worth of memory, or cpus_per_task doesn't divide the vCPU count, some of
        # the vCPUs are paid for and left idle, and the type with the cheapest vCPUs is the
        # one that wastes the most of them. We use total_price rather than the per-vCPU
        # field so the comparison includes memory and disk. We round the price to 4 decimal
        # places so that small differences in price don't make us choose an instance that
        # runs fewer tasks and would otherwise cost the same.
        priced_instances.sort(
            key=lambda x: (
                round(self.price_per_task(x[3], constraints), 4),
                -self.tasks_per_instance(x[3], constraints),
                -cast(int, x[3]["vcpu"]),
            )
        )

        self._logger.debug("Instance types sorted by price (cheapest and most tasks first):")
        for i, (machine_type, zone, boot_disk_type, price_info) in enumerate(priced_instances):
            total_p = cast(float, price_info["total_price"])
            vcpu = cast(int, price_info["vcpu"])
            num_tasks = self.tasks_per_instance(price_info, constraints)
            self._logger.debug(
                f"  [{i + 1:3d}] {machine_type:20s} ({boot_disk_type:12s}) "
                f"in {zone:15s}: "
                f"${total_p:10.6f}/hour = "
                f"${total_p / vcpu:10.6f}/vCPU/hour = "
                f"${self.price_per_task(price_info, constraints):10.6f}/task/hour "
                f"({num_tasks} task(s))"
            )

        selected_type, selected_zone, selected_boot_disk_type, selected_price_info = (
            priced_instances[0]
        )
        total_price = cast(float, selected_price_info["total_price"])
        self._logger.debug(
            f"Selected {selected_type} ({selected_boot_disk_type:12s}) in "
            f"{selected_zone} at ${total_price:.6f} per hour "
            f"(${self.price_per_task(selected_price_info, constraints):.6f} per task per hour) "
            f"{' (spot)' if use_spot else '(on demand)'}"
        )

        return selected_price_info

    async def start_instance(
        self,
        *,
        instance_type: str,
        startup_script: str,
        job_id: str,
        use_spot: bool,
        image_uri: str,
        boot_disk_type: str,
        boot_disk_size: int,  # GB
        boot_disk_iops: int | None = None,
        boot_disk_throughput: int | None = None,  # MB/s
        zone: str | None = None,
        exclude_zones: Iterable[str] | None = None,
    ) -> tuple[str, str]:
        """
        Start a new GCP Compute Engine instance.

        Every permitted zone is tried in turn until one of them creates the instance. A
        creation failure is nearly always a zone running out of the machine type asked for,
        which says nothing about the zone next door, so moving on is the difference between
        a job that stalls and one that keeps running.

        Args:
            instance_type: GCP instance type (e.g., 'n1-standard-1')
            startup_script: The startup script
            job_id: Job ID to use for the instance
            use_spot: Whether to use a spot instance
            image_uri: Image URI to use
            boot_disk_type: Boot disk type to use
            boot_disk_size: Boot disk size in GB
            provisioned_iops: Number of provisioned IOPS; must be specified for `pd-extreme` and
                `hd-balanced`
            provisioned_throughput: Amount of provisioned throughput (MB/s); must be specified for
                `hd-balanced`
            zone: Preferred zone for the instance; if not specified use the configured
                zones, or if none choose from the zones of the region
            exclude_zones: Zones not to create the instance in, whatever the configuration
                permits

        Returns:
            A tuple containing the ID of the started instance and the zone it was started
            in

        Raises:
            ValueError: If the boot disk type is not valid, or every zone is excluded
            Exception: The failure from the last zone tried, if no zone would create the
                instance
        """
        self._logger.debug(f"Starting new instance with type: {instance_type}, spot: {use_spot}")

        # Get thread-local compute client
        compute_client = self._get_compute_client()

        candidate_zones = await self._zones_for_new_instance(zone, exclude_zones)

        # Encode the startup script as metadata
        # https://cloud.google.com/python/docs/reference/compute/latest/google.cloud.compute_v1.types.Metadata
        metadata = {"items": [{"key": "startup-script", "value": startup_script}]}

        # Prepare the disk configuration
        # https://cloud.google.com/python/docs/reference/compute/latest/google.cloud.compute_v1.types.AttachedDisk

        disk_type_map = {
            "pd-standard": "pd-standard",
            "pd-balanced": "pd-balanced",
            "pd-ssd": "pd-ssd",
            "pd-extreme": "pd-extreme",
            "hd-balanced": "hyperdisk-balanced",
        }

        if boot_disk_type not in disk_type_map:
            raise ValueError(f"Invalid boot disk type: {boot_disk_type}")

        gcp_disk_type = disk_type_map[boot_disk_type]

        # Add IOPS for pd-extreme and hd-balanced
        if boot_disk_type in ["pd-extreme", "hd-balanced"] and boot_disk_iops is None:
            raise ValueError("boot_disk_iops must be specified for pd-extreme and hd-balanced")

        # Add throughput for hd-balanced
        if boot_disk_type == "hd-balanced" and boot_disk_throughput is None:
            raise ValueError("boot_disk_throughput must be specified for hd-balanced")

        # Prepare the network interface configuration
        # https://cloud.google.com/python/docs/reference/compute/latest/google.cloud.compute_v1.types.NetworkInterface
        network_interface = {
            "network": "global/networks/default",
            "access_configs": [{"type": "ONE_TO_ONE_NAT", "name": "External NAT"}],
        }

        # Prepare scheduling configuration for spot instances
        # https://cloud.google.com/python/docs/reference/compute/latest/google.cloud.compute_v1.types.Scheduling
        # These are Spot VMs, not legacy preemptible VMs: the price is the same, but
        # Compute Engine stops a preemptible VM after 24 hours whether or not its capacity
        # is needed, and a Spot VM has no such limit. A reclaimed Spot VM is stopped rather
        # than deleted, so the orchestrator can start it again.
        scheduling = {}
        if use_spot:
            scheduling = {
                "provisioning_model": "SPOT",
                "instance_termination_action": "STOP",
                "automatic_restart": False,
                "on_host_maintenance": "TERMINATE",
            }

        service_accounts = []
        if self._worker_service_account:
            service_accounts.append(
                {
                    "email": self._worker_service_account,
                    # Using the cloud-platform scope allows the instance to access
                    # all GCP services that are available to the service account
                    "scopes": ["https://www.googleapis.com/auth/cloud-platform"],
                }
            )
        else:
            self._logger.warning(
                "While starting instance: No service account specified; "
                "the instance will not have access to any GCP services"
            )

        # Add network tags so we can find these instances later
        tags = {
            "items": [self._job_id_to_tag(job_id)],
        }

        pricing_model = "spot" if use_spot else "on-demand"
        last_error: Exception | None = None
        for zone_num, candidate_zone in enumerate(candidate_zones):
            # A new name each time so that a creation that failed halfway through can't
            # collide with the retry
            instance_id = f"{self._JOB_ID_TAG_PREFIX}{job_id}-{str(shortuuid.uuid())}"

            disk_config: dict[str, Any] = {
                "boot": True,
                "auto_delete": True,
                "initialize_params": {
                    "source_image": image_uri,
                    "disk_size_gb": boot_disk_size,
                    "disk_type": f"zones/{candidate_zone}/diskTypes/{gcp_disk_type}",
                },
            }
            if boot_disk_type in ["pd-extreme", "hd-balanced"]:
                disk_config["initialize_params"]["provisioned_iops"] = boot_disk_iops
            if boot_disk_type == "hd-balanced":
                disk_config["initialize_params"]["provisioned_throughput"] = boot_disk_throughput

            # Prepare the instance configuration
            inst_config = compute_v1.Instance(
                name=instance_id,
                machine_type=f"zones/{candidate_zone}/machineTypes/{instance_type}",
                disks=[disk_config],
                network_interfaces=[network_interface],
                metadata=metadata,
                scheduling=scheduling,
                service_accounts=service_accounts,
                tags=tags,
            )

            self._logger.debug(
                f"Creating {pricing_model} instance {instance_id} ({instance_type}) in zone "
                f"{candidate_zone}"
            )

            # Create the instance
            try:
                operation = await asyncio.to_thread(
                    compute_client.insert,
                    project=self._project_id,
                    zone=candidate_zone,
                    instance_resource=inst_config,
                )

                # Wait for the create operation to complete
                await self._wait_for_operation(operation, f"Creation of instance {instance_id}")
            except Exception as e:
                last_error = e
                self.record_zone_failure(candidate_zone)
                remaining = len(candidate_zones) - zone_num - 1
                if remaining:
                    # The last failure is reported below, once there is nothing left to try
                    self._logger.warning(
                        f"Failed to create {pricing_model} instance ({instance_type}) in zone "
                        f"{candidate_zone}: {e}; trying {remaining} other zone(s)"
                    )
                continue

            self.record_zone_success(candidate_zone)
            self._logger.debug(
                f"Instance {instance_id} created successfully ({instance_type} in zone "
                f"{candidate_zone})"
            )
            return instance_id, candidate_zone

        assert last_error is not None  # candidate_zones is never empty
        where = (
            f"zone {candidate_zones[0]}"
            if len(candidate_zones) == 1
            else f"any of {', '.join(candidate_zones)}"
        )
        # Running out of capacity is routine, and the provider's message says what
        # happened; the traceback is only worth reading when it is a fault of ours
        self._logger.error(
            f"Failed to create {pricing_model} instance ({instance_type}) in {where}: {last_error}"
        )
        self._logger.debug("Traceback of the last failure:", exc_info=last_error)
        raise last_error

    async def restart_instance(self, instance_id: str, zone: str | None = None) -> None:
        """
        Start a Compute Engine instance that exists but is stopped.

        A spot instance that GCP reclaims is left in the TERMINATED state rather than
        deleted, so it can be started again with its disk and its name intact.

        Parameters:
            instance_id: Instance name
            zone: The zone the instance is in; if not specified use the default zone

        Raises:
            ValueError: If no zone is given and none is configured
            Exception: If the instance cannot be started, which for a reclaimed spot
                instance usually means the zone still has no capacity for it
        """
        if zone is None:
            zone = self._zones[0] if self._zones else None

        if zone is None:
            raise ValueError("Zone is required")

        self._logger.debug(f"Restarting instance {instance_id} in zone {zone}")

        # Get thread-local compute client
        compute_client = self._get_compute_client()

        try:
            operation = await asyncio.to_thread(
                compute_client.start, project=self._project_id, zone=zone, instance=instance_id
            )

            # Wait for the operation to complete asynchronously
            await self._wait_for_operation(operation, f"Restart of instance {instance_id}")
        except Exception as e:
            self._logger.warning(f"Failed to restart instance {instance_id} in zone {zone}: {e}")
            raise

        self._logger.debug(f"Instance {instance_id} restarted successfully")

    async def terminate_instance(self, instance_id: str, zone: str | None = None) -> None:
        """
        Terminate a Compute Engine instance by ID.

        Args:
            instance_id: Instance name
            zone: The zone the instance is in; if not specified use the default zone
        """
        if zone is None:
            zone = self._zones[0] if self._zones else None

        if zone is None:
            raise ValueError("Zone is required")

        self._logger.debug(f"Terminating instance {instance_id} in zone {zone}")

        # Get thread-local compute client
        compute_client = self._get_compute_client()

        try:
            operation = await asyncio.to_thread(
                compute_client.delete, project=self._project_id, zone=zone, instance=instance_id
            )

            # Wait for the operation to complete asynchronously
            await self._wait_for_operation(operation, f"Termination of instance {instance_id}")
            self._logger.debug(f"Instance {instance_id} terminated successfully")
        except NotFound:
            self._logger.warning(
                f"Instance {instance_id} not found in project {self._project_id}, zone {zone}"
            )
            raise
        except Exception as e:
            self._logger.error(
                f"Error terminating instance {instance_id} in project {self._project_id}: {e}"
            )
            raise

    async def list_running_instances(
        self, job_id: str | None = None, include_non_job: bool = False
    ) -> list[dict[str, Any]]:
        """
        List currently running Compute Engine instances, optionally filtered by job_id.

        Args:
            job_id: Job ID to filter instances
            include_non_job: Include instances that do not have a job_id tag

        Returns:
            List of instance dictionaries with id, type, state, creation_time, and zone.

        Raises:
            ValueError: If no zone is specified and listing the zones of the region fails
            IncompleteInstanceListError: If the instances of some zones could not be
                listed; it holds the instances of the zones that could be, and each failed
                zone's exception. A zone is never silently left out of the result.
        """
        if job_id:
            self._logger.debug(f"Listing running instances with job_id filter '{job_id}'")
        else:
            self._logger.debug("Listing running instances")

        instances = []

        # If zones are specified, only query those zones
        if self._zones:
            zone_names = list(self._zones)
        else:
            self._logger.debug(f"Listing instances in all zones of region {self._region}")

            # List all zones in the project
            try:
                zones_request = compute_v1.ListZonesRequest(project=self._project_id)
                zones = self._zones_client.list(request=zones_request)

                # Keep the zones in the region (e.g., us-central1-a -> us-central1)
                zone_names = [
                    zone.name
                    for zone in zones
                    if "-".join(zone.name.split("-")[:-1]) == self._region
                ]
            except Exception as e:
                error_msg = f"Error listing zones in project {self._project_id}: {e}"
                if "permission" in str(e).lower():
                    error_msg += "\nYou may not have sufficient permissions to list zones."

                self._logger.error(error_msg)
                raise ValueError(error_msg) from e

            if not zone_names:
                self._logger.warning(f"No zones found in region {self._region}")
                return []  # Return empty list if no zones match the region filter

        # A zone that can't be listed fails the whole listing rather than being left out:
        # a listing that is silently missing a zone reads as instances that don't exist,
        # and the scaling loop would start more to replace them (#63). The other zones are
        # still listed, and the error carries their instances, for a caller such as the
        # end of a job that must act on every instance it can find.
        failures: dict[str, Exception] = {}
        for zone_name in zone_names:
            self._logger.debug(f"Listing instances in zone {zone_name}")
            request = compute_v1.ListInstancesRequest(project=self._project_id, zone=zone_name)

            try:
                instances_list = self._get_compute_client().list(request=request)
                instances.extend(
                    self._standardize_instance_data(instances_list, job_id, include_non_job)
                )
            except Exception as e:
                self._logger.error(
                    f"Error listing instances in zone {zone_name}: {e}", exc_info=True
                )
                failures[zone_name] = e

        if failures:
            raise IncompleteInstanceListError(instances, failures) from next(
                iter(failures.values())
            )
        return instances

    def _get_boot_disk_info(
        self, instance: Any
    ) -> tuple[str | None, int | None, int | None, int | None]:
        """
        Retrieves full information about a running instance's boot disk,
        including its type and provisioned IOPS/throughput if applicable.

        Args:
            instance_name: The name of the running instance.

        Returns:
            Tuple of (boot_disk_type, boot_disk_size, boot_disk_iops, boot_disk_throughput)
        """

        boot_disk = None
        for attached_disk in instance.disks:
            if attached_disk.boot:
                boot_disk = attached_disk
                break

        if not boot_disk:
            self._logger.warning(f"No boot disk found for instance '{instance.name}'.")
            return None, None, None, None

        # The 'source' field of the attached_disk is a URL to the actual disk resource.
        # We need to parse it to get the disk name and zone.
        # Example: https://www.googleapis.com/compute/v1/projects/your-project/zones/your-zone/disks/your-disk-name
        disk_url_parts = (boot_disk.source or "").split("/")
        if (
            len(disk_url_parts) < 4
            or disk_url_parts[-4] != "zones"
            or not disk_url_parts[-3]
            or disk_url_parts[-2] != "disks"
            or not disk_url_parts[-1]
        ):
            # An insert that failed before its disk was made can leave no usable
            # source; there is then no disk to ask about.
            self._logger.warning(
                f"Boot disk of instance '{instance.name}' has no usable source "
                f"({boot_disk.source!r}); reporting its disk details as unknown"
            )
            return None, None, None, None
        disk_name = disk_url_parts[-1]
        # Zone is two parts before the disk name in the URL
        # The URL structure implies: projects/PROJECT_ID/zones/ZONE/disks/DISK_NAME
        disk_zone = disk_url_parts[-3]

        # Get full disk details. A boot disk can be gone by the time it is asked
        # about: an instance deleted between the listing and this call takes its
        # disk with it, and the 404 that follows is about one row of a table. The
        # size and type are descriptive, the caller already renders them as unknown
        # when they are missing, and losing the whole listing over them is what let
        # a routine deletion race stop the orchestrator from seeing its own pool.
        disk_request = compute_v1.GetDiskRequest(
            project=self._project_id,
            zone=disk_zone,
            disk=disk_name,
        )
        try:
            full_disk_details = self._disks_client.get(request=disk_request)
        except NotFound:
            self._logger.warning(
                f"Boot disk '{disk_name}' of instance '{instance.name}' no longer exists; "
                "reporting its disk details as unknown"
            )
            return None, None, None, None

        # Extract human-readable disk type from the URL
        disk_type = full_disk_details.type.split("/")[-1]
        disk_size = full_disk_details.size_gb
        provisioned_iops = full_disk_details.provisioned_iops
        provisioned_throughput = full_disk_details.provisioned_throughput

        return disk_type, disk_size, provisioned_iops, provisioned_throughput

    def _standardize_instance_data(
        self, instances_list, job_id: str | None, include_non_job: bool
    ) -> list[dict[str, Any]]:
        """
        Process the list of GCP instances into a standardized format.

        Args:
            instances_list: List of GCP instance objects

        Returns:
            List of instance dictionaries with standardized fields:
                "id": Instance ID
                "type": Instance type
                "state": Instance state
                "creation_time": Instance creation time
                "zone": Instance zone
                "boot_disk_type": Boot disk type
                "boot_disk_iops": Boot disk IOPS
                "boot_disk_throughput": Boot disk throughput
                "private_ip": Private IP address
                "public_ip": Public IP address
                "job_id": Job ID
        """
        instances = []
        for instance in instances_list:
            # Decide whether the instance belongs in the result before asking anything
            # more about it. Looking up a boot disk is a separate API call per
            # instance, and the zone can hold instances of other jobs whose disks are
            # missing or unreadable (an insert that failed partway leaves exactly
            # that); those must not cost this job its view of its own pool.
            inst_job_id = None
            if instance.tags and instance.tags.items:
                for tag in instance.tags.items:
                    if tag.startswith(self._JOB_ID_TAG_PREFIX):
                        inst_job_id = tag[len(self._JOB_ID_TAG_PREFIX) :]
                        break
            if inst_job_id is not None and job_id and inst_job_id != job_id:
                self._logger.debug(
                    f"Skipping instance {instance.name} because it has job_id {inst_job_id}"
                )
                continue
            if inst_job_id is None and not include_non_job:
                self._logger.debug(
                    f"Skipping instance {instance.name} because it has no job_id tag"
                )
                continue

            # Extract instance type from URL (e.g., ".../machineTypes/n1-standard-1")
            instance_type = instance.machine_type.split("/")[-1]

            instance_info = {
                "id": instance.name,
                "type": instance_type,
                "state": self._STATUS_MAP.get(instance.status, "unknown"),
                "creation_time": instance.creation_timestamp,
                "zone": instance.zone.split("/")[-1],  # Extract zone name from URL
                "boot_disk_type": None,
                "boot_disk_iops": None,
                "boot_disk_throughput": None,
            }

            boot_disk_type, boot_disk_size, boot_disk_iops, boot_disk_throughput = (
                self._get_boot_disk_info(instance)
            )
            disk_type_map = {
                "pd-standard": "pd-standard",
                "pd-balanced": "pd-balanced",
                "pd-ssd": "pd-ssd",
                "pd-extreme": "pd-extreme",
                "hyperdisk-balanced": "hd-balanced",
            }
            if boot_disk_type is None:
                self._logger.warning("Missing boot disk type")
                instance_info["boot_disk_type"] = None
            else:
                instance_info["boot_disk_type"] = disk_type_map.get(boot_disk_type)
                if instance_info["boot_disk_type"] is None:
                    self._logger.warning(f"Unknown boot disk type: {boot_disk_type}")
            instance_info["boot_disk_iops"] = boot_disk_iops
            instance_info["boot_disk_throughput"] = boot_disk_throughput

            if instance_info["state"] == "unknown":
                self._logger.error(
                    f"Unknown instance state for instance {instance.name}: {instance.status}"
                )
            if inst_job_id is not None:
                instance_info["job_id"] = inst_job_id

            # Add IP addresses if available
            if instance.network_interfaces and len(instance.network_interfaces) > 0:
                # Private IP
                if instance.network_interfaces[0].network_i_p:
                    instance_info["private_ip"] = instance.network_interfaces[0].network_i_p

                # Public IP
                if (
                    instance.network_interfaces[0].access_configs
                    and len(instance.network_interfaces[0].access_configs) > 0
                    and instance.network_interfaces[0].access_configs[0].nat_i_p
                ):
                    instance_info["public_ip"] = (
                        instance.network_interfaces[0].access_configs[0].nat_i_p
                    )

            instances.append(instance_info)

        return instances

    async def list_available_images(self) -> list[dict[str, Any]]:
        """
        List available VM images in GCP.
        Returns common public OS images and the user's own custom images.

        Returns:
            List of dictionaries with image information. The dictionaries have the following keys::
                "id": Image ID
                "name": Image name
                "description": Image description
                "family": Image family
                "creation_date": Image creation date
                "source": Source of the image (GCP or User)
                "project": Project the image belongs to
                "self_link": Image self link
                "status": Image status
        """
        self._logger.info("Listing available Compute Engine images")

        # List of common public OS image projects
        public_projects = [
            "cos-cloud",
            "debian-cloud",
            "rocky-linux-cloud",
            "ubuntu-os-cloud",
            "centos-cloud",
            "fedora-coreos-cloud",
            "opensuse-cloud",
            "oracle-linux-cloud",
            "rhel-cloud",
            "rhel-sap-cloud",
            "suse-cloud",
            "suse-sap-cloud",
            "ubuntu-os-pro-cloud",
            # "windows-cloud",
            # "windows-sql-cloud",
        ]

        # Dictionary to store all images
        all_images: list[dict[str, Any]] = []

        # Get public images from standard projects
        for project in public_projects:
            try:
                # Don't use a filter in the API request, as it's causing issues
                # We'll filter the results programmatically instead
                request = compute_v1.ListImagesRequest(project=project)

                self._logger.debug(f"Fetching images from {project}")
                images = list(self._images_client.list(request=request))

                # Filter out deprecated images in the code instead of in the API query
                filtered_images = []
                for image in images:
                    # Include image if it's not deprecated or obsolete
                    if (
                        not hasattr(image, "deprecated")
                        or not image.deprecated
                        or (
                            image.deprecated.state != "DEPRECATED"
                            and image.deprecated.state != "OBSOLETE"
                        )
                    ):
                        filtered_images.append(image)

                # Group filtered images by family
                family_images: dict[str, list[compute_v1.Image]] = {}
                for image in filtered_images:
                    if image.family:
                        if image.family not in family_images:
                            family_images[image.family] = []
                        family_images[image.family].append(image)

                # Get the newest image from each family
                for family, family_imgs in family_images.items():
                    # Sort by creation timestamp (newest first)
                    family_imgs.sort(key=lambda x: x.creation_timestamp, reverse=True)
                    newest_image = family_imgs[0]

                    all_images.append(
                        {
                            "id": newest_image.id,
                            "name": newest_image.name,
                            "description": newest_image.description,
                            "family": newest_image.family,
                            "creation_date": newest_image.creation_timestamp,
                            "source": "GCP",
                            "project": project,
                            "self_link": newest_image.self_link,
                            "status": newest_image.status,
                        }
                    )

            except Exception as e:
                self._logger.warning(f"Error fetching images from {project}: {e}")
                continue

        # Get user's own custom images
        try:
            request = compute_v1.ListImagesRequest(
                project=self._project_id,
            )

            self._logger.debug(f"Fetching custom images from project {self._project_id}")
            image_list = list(self._images_client.list(request=request))

            # Process each image
            for image in image_list:
                all_images.append(
                    {
                        "id": image.id,
                        "name": image.name,
                        "description": image.description,
                        "family": image.family,
                        "creation_date": image.creation_timestamp,
                        "source": "User",
                        "project": self._project_id,
                        "self_link": image.self_link,
                        "status": image.status,
                    }
                )

        except Exception as e:
            self._logger.warning(
                f"Error fetching custom images from project {self._project_id}: {e}"
            )

        # Sort by creation date
        all_images.sort(key=lambda x: str(x.get("creation_date", "")), reverse=True)

        self._logger.debug(f"Found {len(all_images)} available images")

        return all_images

    async def get_image_from_family(self, family_name: str) -> str | None:
        """
        Get the latest image from a specific family.

        Args:
            family_name: Image family name

        Returns:
            Image URI
        """
        self._logger.debug(f"Retrieving latest image from family {family_name}")

        images = await self.list_available_images()
        ret_image = None
        for image in images:
            if image["family"] == family_name:
                if ret_image is not None:
                    raise ValueError(
                        f"Multiple images found for family {family_name}: "
                        f"{ret_image['name']} and {image['name']}"
                    )
                ret_image = image["self_link"]
        return ret_image

    async def get_default_image(self) -> str | None:
        """
        Get the latest Ubuntu 24.04 LTS image for Compute Engine.

        Returns:
            Image URI
        """
        self._logger.debug("Retrieving latest Ubuntu 24.04 LTS image")

        image = self._images_client.get_from_family(
            project="ubuntu-os-cloud", family="ubuntu-2404-lts-amd64"
        )

        if image is None:
            return None

        self._logger.debug(f"Found image: {image.name}, created on {image.creation_timestamp}")
        return image.self_link

    async def _wait_for_operation(self, operation, verbose_name: str) -> Any:
        """
        Wait for a Compute Engine operation to complete.

        Parameters:
            operation: The Compute Engine operation to wait for
            verbose_name: What the operation is doing, for the log messages

        Returns:
            Any: The operation's result.

        Raises:
            Exception: The operation's own error if it failed.
        """
        self._logger.debug(f"Waiting for operation {operation.name} to complete")

        # In a thread, because operation.result() blocks until Compute Engine is done. Called
        # directly it would hold the event loop for the whole operation, which is seconds per
        # instance: creating or terminating a pool of instances is gathered so it happens at
        # once, and a blocking wait here turns all of that back into one instance at a time.
        result = await asyncio.to_thread(operation.result, timeout=self._DEFAULT_OPERATION_TIMEOUT)

        if operation.error_code:
            self._logger.error(
                f"Error during {verbose_name}: [Code: {operation.error_code}]: {operation.error_message}"
            )
            self._logger.error(f"Operation ID: {operation.name}")
            raise operation.exception() or RuntimeError(operation.error_message)

        if operation.warnings:
            self._logger.warning(f"Warnings during {verbose_name}:")
            for warning in operation.warnings:
                self._logger.warning(f" - {warning.code}: {warning.message}")

        self._logger.debug(f"Operation {operation.name} completed with result: {result}")
        return result

    async def get_available_regions(self, prefix: str | None = None) -> dict[str, Any]:
        """
        Return all available GCP regions and their attributes.

        Args:
            prefix: Optional prefix to filter regions by name

        Returns:
            Dictionary of region names mapped to their information:
            - name: Region name (e.g., 'us-central1')
            - description: Region description
            - endpoint: Region endpoint URL
            - status: Region status
            - zones: List of availability zones in the region
        """
        self._logger.debug("Finding available GCP regions")

        # Create the request to list regions
        request = compute_v1.ListRegionsRequest(project=self._project_id)
        regions = self._regions_client.list(request=request)

        region_dict = {}
        for region in regions:
            if prefix and not region.name.startswith(prefix):
                continue

            # Extract zone names from the zone URLs
            zone_names = [zone.split("/")[-1] for zone in region.zones]

            # Construct the endpoint URL for the region
            endpoint = f"https://{region.name}-compute.googleapis.com"

            region_info = {
                "name": region.name,
                "description": region.description,
                "endpoint": endpoint,
                "status": region.status,
                "zones": zone_names,
            }
            region_dict[region.name] = region_info

        self._logger.debug(
            f"Found {len(region_dict)} available regions: {', '.join(sorted(region_dict.keys()))}"
        )
        return region_dict

    async def _list_region_zones(self, region: str | None = None) -> list[str]:
        """
        List every zone in a region.

        Parameters:
            region: Region to list the zones of; if not specified use the default region

        Returns:
            The names of the zones in the region

        Raises:
            RuntimeError: If no region is given and none is configured
            ValueError: If the region has no zones
        """
        if region is None:
            region = self._region

        if region is None:
            raise RuntimeError("Region or zone must be specified")

        self._logger.debug(f"Getting zones for region {region}")

        # Create the request to list zones
        request = compute_v1.ListZonesRequest(
            project=self._project_id, filter=f"name eq {region}-.*"
        )
        zones = [zone.name for zone in self._zones_client.list(request=request)]

        if len(zones) == 0:
            raise ValueError(f"No zones found for region {region}")

        return zones

    async def _get_default_zone(self, region: str | None = None) -> str:
        """
        Get the default zone for the region.

        Parameters:
            region: Region to get the default zone for; if not specified use the default region

        Returns:
            The default zone for the region
        """
        if self._zones:
            self._logger.debug(f"Using specified zone {self._zones[0]}")
            return self._zones[0]

        zones = await self._list_region_zones(region)

        # Get the first zone in the list
        self._logger.debug(f"Default zone is {zones[0]}")
        return zones[0]

    async def _get_random_zone(self, region: str | None = None) -> str:
        """
        Get a random zone for the region.

        Parameters:
            region: Region to get a random zone for; if not specified use the default region

        Returns:
            A random zone for the region
        """
        if self._zones:
            zone = random.choice(self._zones)
            self._logger.debug(f"Using specified zone {zone}")
            return zone

        zones = await self._list_region_zones(region)

        return zones[random.randint(0, len(zones) - 1)]

    async def _zones_for_new_instance(
        self, zone: str | None = None, exclude_zones: Iterable[str] | None = None
    ) -> list[str]:
        """Work out which zones to try creating an instance in, most preferred first.

        Parameters:
            zone: The caller's preferred zone. A wildcard like ``us-central1-*`` means the
                pricing data is per-region and any zone of that region will do.
            exclude_zones: Zones the caller has ruled out

        Returns:
            The zones to try, in order. Zones that have recently failed to create an
            instance come last, or not at all if some zone has not been tried yet.

        Raises:
            ValueError: If nothing is left to try once the exclusions are applied
        """
        region = self._region
        if zone is not None and zone.endswith("-*"):
            # Pricing is per region, so the "zone" of an instance type may name the region
            # and leave the choice of zone to us
            region = zone[: -len("-*")]
            zone = None

        permitted = list(self._zones)
        if not permitted:
            # No zone was configured, so anywhere in the region will do. The order is
            # random so that concurrent runs don't all pile into the same zone.
            permitted = await self._list_region_zones(region)
            random.shuffle(permitted)
        if zone is not None:
            if not self._zones or zone in permitted:
                # Prefer the requested zone, but fall back to whatever else is permitted
                permitted = [zone] + [z for z in permitted if z != zone]
            else:
                self._logger.warning(
                    f"Zone {zone} was requested for a new instance but the configuration "
                    f"only permits {', '.join(permitted)}; ignoring the request"
                )

        excluded = set(exclude_zones or ())
        candidates = [z for z in permitted if z not in excluded]
        if not candidates:
            raise ValueError(
                f"No zone is available to create an instance in: {', '.join(permitted)} "
                f"{'is' if len(permitted) == 1 else 'are'} permitted but "
                f"{'it has' if len(permitted) == 1 else 'they have'} been excluded"
            )

        return self.zones_to_try(candidates)
