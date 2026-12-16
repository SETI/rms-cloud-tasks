"""
The interface every cloud provider's instance manager implements, and the parts of it that
are the same whoever the provider is: matching instance types against the configured
constraints, saying what a task costs to run on one, and choosing zones.
"""

import logging
import re
from abc import ABC, abstractmethod
from collections.abc import Iterable
from typing import Any, NamedTuple

from ..common.config import ProviderConfig
from ..common.logging_config import wrap_log_text


class ConstraintCheck(NamedTuple):
    """The result of testing one configured constraint against one instance type.

    Attributes:
        name: The configuration option the constraint comes from, so a report can name
            the thing the user has to change.
        limit: The value the configuration asks for.
        actual: What this instance type provides.
        satisfied: Whether this instance type meets the constraint.
        prefer_larger: True when a larger `actual` is closer to meeting `limit`, False when
            a smaller one is, None when the constraint is an equality and neither is.
    """

    name: str
    limit: Any
    actual: Any
    satisfied: bool
    prefer_larger: bool | None


#: How many instance type names a message lists before summarizing the rest as a count
_MAX_INSTANCE_TYPES_NAMED = 5


class NoInstanceTypeError(ValueError):
    """No instance type can be used for the job as it is configured.

    This is a problem with the configuration, not a fault in the program, so it is
    reported as a message, not a traceback.
    """


# Type aliases for get_instance_pricing return structure (instance_type -> region -> zone -> pricing_info)
# PricingInfo may contain mixed metadata (prices, strings, etc.) so values are Any.
PricingInfo = dict[str, Any]
ZonePricing = dict[str, PricingInfo | None]
RegionPricing = dict[str, ZonePricing]
InstancePricingResult = dict[str, RegionPricing]


class InstanceManager(ABC):
    """Base interface for instance management operations."""

    #: Replaced by each provider with its own module logger
    _logger: logging.Logger = logging.getLogger(__name__)

    # These rankings are valid across all providers
    _PROCESSOR_FAMILY_TO_PERFORMANCE_RANKING = {
        # Unknown/Other
        "Unknown": 0,
        "Intel": 1,  # Generic/legacy Intel, very low performance
        # Legacy/Oldest
        "Intel Nehalem": 2,  # Xeon 5500, ~2009
        "Intel Westmere": 3,  # Xeon 5600, ~2010
        "Intel Sandy Bridge": 4,  # Xeon E5-2600, ~2012
        "Intel Ivy Bridge": 5,  # Xeon E5 v2, ~2013
        "Intel Haswell": 6,  # Xeon E5 v3, ~2014
        "Intel Broadwell": 7,  # Xeon E5 v4, ~2016
        "Intel Core i7": 8,  # Mac1, ~2017
        # Early cloud ARM
        "AWS Graviton": 9,  # A1, ~2018
        # Early AMD EPYC
        "AMD Naples": 10,  # EPYC 7001, Zen 1, ~2017
        # 1st Gen Xeon Scalable
        "Intel Skylake": 11,  # Xeon Scalable 1st Gen, ~2017
        # 2nd Gen Xeon Scalable
        "Intel Cascade Lake": 12,  # Xeon Scalable 2nd Gen, ~2019
        # 2nd Gen AMD EPYC
        "AMD Rome": 13,  # EPYC 7002, Zen 2, ~2019
        # Early ARM/Apple
        "Apple M1": 14,  # Mac2, ~2020
        "Ampere Altra": 15,  # Arm Neoverse N1, ~2020
        # 3rd Gen Xeon Scalable
        "Intel Ice Lake": 16,  # Xeon Scalable 3rd Gen, ~2021
        # 3rd Gen AMD EPYC
        "AMD Milan": 17,  # EPYC 7003, Zen 3, ~2021
        # AWS Graviton2
        "AWS Graviton2": 18,  # M6g, ~2020
        # AWS Graviton3
        "AWS Graviton3": 19,  # M7g, ~2022
        # AWS Graviton3E
        "AWS Graviton3E": 20,  # HPC, ~2023
        # 4th Gen Xeon Scalable
        "Intel Sapphire Rapids": 21,  # Xeon Scalable 4th Gen, ~2023
        # 4th Gen AMD EPYC
        "AMD Genoa": 22,  # EPYC 9004, Zen 4, ~2022
        # AWS Graviton4
        "AWS Graviton4": 23,  # M8g, ~2024
        # AWS Inferentia2
        "AWS Inferentia2": 24,  # Modern AWS accelerator
        # 5th Gen Xeon Scalable
        "Intel Emerald Rapids": 25,  # Xeon Scalable 5th Gen, ~2024
        # 5th Gen AMD EPYC
        "AMD Turin": 26,  # EPYC 9005, Zen 5, ~2024 (expected)
        # Google Custom ARM
        "Google Axion": 27,  # Custom ARM, 2024 (early results)
        # NVIDIA's Arm CPU, paired with its GPUs in the GB200 superchip
        "NVIDIA Grace": 27,  # Arm Neoverse V2, the same generation as Axion
    }

    def __init__(self, config: ProviderConfig) -> None:
        """Initialize the instance manager with configuration."""
        self.config = config
        # The zones an instance may be created in, in the order they were configured. Empty
        # means the config named none, and every zone in the region is fair game.
        self._zones: list[str] = self.normalize_zones(config.zone)
        # Zones that have already refused to create an instance. Capacity shortages are
        # per-zone and last minutes to hours, so a zone that has just failed is the worst
        # place to send the next instance.
        self._failed_zones: set[str] = set()

    @staticmethod
    def normalize_zones(zone: str | list[str] | None) -> list[str]:
        """Turn a zone configured as a string, a list, or nothing into a list.

        Parameters:
            zone: One zone name, several, or None.

        Returns:
            list[str]: The zones, in configuration order and without duplicates. Empty if
            no zone was configured.
        """
        if zone is None:
            return []
        if isinstance(zone, str):
            zone = [zone]
        # dict.fromkeys keeps the configured order while dropping repeats
        return list(dict.fromkeys(zone))

    def zones_to_try(self, permitted: Iterable[str]) -> list[str]:
        """Which of the permitted zones are worth trying, most preferred first.

        A zone that has already failed to create an instance is left out entirely while any
        other zone has not been tried, since sending the next instance to a zone that just
        refused one is the least promising thing to do. Once every permitted zone has
        failed there is nothing left to prefer: the record is forgotten and they all come
        back, because capacity that was gone a while ago may have returned and trying again
        beats not trying at all.

        Parameters:
            permitted: The zones an instance is allowed to be created in.

        Returns:
            list[str]: The zones to try, in order.
        """
        permitted = list(dict.fromkeys(permitted))
        untried = [zone for zone in permitted if zone not in self._failed_zones]
        if not untried and permitted:
            self._logger.info(
                f"Every permitted zone ({', '.join(permitted)}) has failed to create an "
                "instance; forgetting which ones failed and trying them all again"
            )
            self._failed_zones.clear()
            untried = permitted
        return untried

    def record_zone_failure(self, zone: str) -> None:
        """Note that a zone would not create an instance, so it is passed over from now on.

        Parameters:
            zone: The zone that failed.
        """
        self._failed_zones.add(zone)

    def record_zone_success(self, zone: str) -> None:
        """Note that a zone created an instance, so whatever was wrong with it has cleared.

        Parameters:
            zone: The zone that worked.
        """
        self._failed_zones.discard(zone)

    @property
    def restartable_states(self) -> tuple[str, ...]:
        """The states an instance can be started again from, rather than replaced.

        Providers disagree about what their state names mean, and one of them is a trap:
        GCP leaves a reclaimed spot instance TERMINATED, which is a stopped VM with its disk
        intact, while on AWS "terminated" means the instance has been deleted and is never
        coming back. Treating the two alike would have a job try to restart instances that no
        longer exist, so each provider says for itself.

        Returns:
            tuple[str, ...]: The standardized state names that can be restarted. The base
            implementation names only "stopped", which means the same thing everywhere.
        """
        return ("stopped",)

    def local_credential_warning(self) -> str | None:
        """Describe a problem with the credentials this process is running on, or None.

        A job outlives the command that starts it: instances are created, monitored and
        terminated for as long as there are tasks left, which can be days. Credentials that
        belong to a person rather than to a service account stop working partway through
        that, and the run then cannot even terminate the instances it is paying for.

        Returns:
            A warning to show the user before the job starts, or None if the credentials
            are suitable for a long run. The base implementation returns None; providers
            that can tell the difference override it.
        """
        return None

    def effective_cpus_per_task(
        self, instance_info: dict[str, Any], constraints: dict[str, Any] | None = None
    ) -> float:
        """Return the vCPUs each task gets on this instance type.

        This is normally just cpus_per_task. With allow_cpu_wasting set, a task is given
        more vCPUs than it asked for when that is the only way to give it the memory it
        asked for: an instance type is sized in vCPUs, so the only way to give one task
        more memory is to leave some of the vCPUs it comes with unused. The result is
        capped at the size of the instance, so an instance type too small to run even one
        task still fails the memory constraint rather than appearing to satisfy it.

        Parameters:
            instance_info: Instance type attributes; "vcpu" and "mem_gb" are used
            constraints: Constraint dict; cpus_per_task, min_memory_per_task and
                allow_cpu_wasting are used

        Returns:
            float: vCPUs per task, never more than the instance's vCPU count.
        """
        if constraints is None:
            constraints = {}
        cpus_per_task = constraints.get("cpus_per_task")
        if not cpus_per_task:
            cpus_per_task = 1
        if not constraints.get("allow_cpu_wasting"):
            return float(cpus_per_task)

        min_memory_per_task = constraints.get("min_memory_per_task")
        if not min_memory_per_task:
            return float(cpus_per_task)

        num_cpus = instance_info["vcpu"]
        memory_per_cpu = instance_info["mem_gb"] / num_cpus
        if memory_per_cpu <= 0:
            return float(cpus_per_task)

        cpus_for_memory = min_memory_per_task / memory_per_cpu
        return float(min(max(cpus_per_task, cpus_for_memory), num_cpus))

    def tasks_per_instance(
        self, instance_info: dict[str, Any], constraints: dict[str, Any] | None = None
    ) -> int:
        """How many tasks run at once on one instance of this type.

        This is the instance's vCPUs divided by the vCPUs each task actually gets, which is
        not always what cpus_per_task asks for; see effective_cpus_per_task.
        max_tasks_per_instance caps the result, because tasks above that cap are not run
        however many vCPUs there are. min_tasks_per_instance is not applied: it is a
        constraint on which instance types may be chosen, not a claim about what a machine
        can do, and forcing the count up to it would report a capacity the instance
        hasn't got.

        Parameters:
            instance_info: Instance type attributes; "vcpu" and "mem_gb" are used
            constraints: Constraint dict; cpus_per_task, min_memory_per_task,
                allow_cpu_wasting and max_tasks_per_instance are used

        Returns:
            int: Tasks per instance, 0 if the instance type reports no vCPUs.
        """
        vcpu = instance_info.get("vcpu")
        if not vcpu:
            return 0
        if constraints is None:
            constraints = {}
        cpus_per_task = self.effective_cpus_per_task(instance_info, constraints)
        num_tasks = int(int(vcpu) // cpus_per_task)
        max_tasks_per_instance = constraints.get("max_tasks_per_instance")
        if max_tasks_per_instance is not None:
            num_tasks = min(num_tasks, max_tasks_per_instance)
        return num_tasks

    def price_per_task(
        self, price_info: dict[str, Any], constraints: dict[str, Any] | None = None
    ) -> float:
        """What one task costs per hour on this instance type.

        This, not the price of a vCPU, is what an instance type costs to use: the vCPU is
        what is sold, but the task is what the job needs to run. The two only differ when
        some of an instance's vCPUs can't be put to work - because a task needs more memory
        than one vCPU's share provides, because max_tasks_per_instance caps how many run, or
        simply because the vCPU count isn't a whole multiple of cpus_per_task - and it is
        exactly then that ranking by the price of a vCPU picks the wrong machine. The
        cheapest vCPUs are on the instance type with the least memory per vCPU, which under
        a per-task memory floor is the type that leaves the most of them idle.

        Parameters:
            price_info: Pricing entry for one instance type, which also carries that type's
                attributes ("total_price", "vcpu" and "mem_gb" are used)
            constraints: Constraint dict, as for tasks_per_instance

        Returns:
            float: Price per task per hour, or infinity if this instance type can't run a
            task at all, so that it sorts behind every type that can.
        """
        num_tasks = self.tasks_per_instance(price_info, constraints)
        if num_tasks <= 0:
            return float("inf")
        return float(price_info["total_price"]) / num_tasks

    def _priced_boot_disk_types(self, constraints: dict[str, Any]) -> list[str]:
        """Return the boot disk types that pricing looks up for these constraints.

        Providers that price a single boot disk type, or that fill in a default,
        override this so that messages name the setting pricing actually used.

        Parameters:
            constraints: The constraints given to get_instance_pricing.

        Returns:
            list[str]: The boot disk types, or an empty list if none were asked for.
        """
        boot_disk_types = constraints.get("boot_disk_types")
        if isinstance(boot_disk_types, str):
            return [boot_disk_types]
        return list(boot_disk_types or [])

    def _describe_unpriced_instance_types(
        self, instance_types: dict[str, dict[str, Any]], constraints: dict[str, Any]
    ) -> str:
        """Say that instance types met the requirements but none of them could be priced.

        Parameters:
            instance_types: The instance types that met the requirements
            constraints: The constraints, for the pricing model and boot disk types asked for

        Returns:
            str: A message naming how many instance types there were, a few of them, and
            what they were priced for.
        """
        names = sorted(instance_types)
        shown = ", ".join(names[:_MAX_INSTANCE_TYPES_NAMED])
        if len(names) > _MAX_INSTANCE_TYPES_NAMED:
            shown += f", and {len(names) - _MAX_INSTANCE_TYPES_NAMED} more"
        pricing_model = "spot" if constraints.get("use_spot") else "on-demand"
        boot_disk_types = self._priced_boot_disk_types(constraints)
        disks = f" with boot disk type(s) {', '.join(boot_disk_types)}" if boot_disk_types else ""
        region = getattr(self, "_region", None) or self.config.region
        return (
            f"{len(names)} instance type(s) meet the requirements ({shown}), but no "
            f"{pricing_model} price was found for any of them in region {region}"
            f"{disks}, so none can be chosen. The provider may not offer them on these "
            "terms there; try other instance types or boot disk types, or run with -vv to "
            "see which prices were missing"
        )

    def _check_instance_constraints(
        self, instance_info: dict[str, Any], constraints: dict[str, Any] | None = None
    ) -> list[ConstraintCheck]:
        """Test every configured constraint against one instance type.

        Every constraint is reported, whether or not it is met, so that a caller left with
        no instance types at all can say which constraints did the excluding instead of
        only that nothing was left.

        Parameters:
            instance_info: Dict of instance attributes. Keys used: "name", "vcpu",
                "mem_gb", "local_ssd_gb", "architecture", "cpu_rank", "supports_spot".
            constraints: Optional dict of constraints. Missing keys mean "no constraint".

        Returns:
            list[ConstraintCheck]: One entry per constraint that the configuration
            actually sets. Empty if constraints is None or sets nothing.
        """
        if constraints is None:
            return []

        checks: list[ConstraintCheck] = []

        def check(
            name: str, limit: Any, actual: Any, satisfied: bool, prefer_larger: bool | None
        ) -> None:
            """Record the result of testing one constraint against this instance type.

            Parameters:
                name: The configuration option the constraint comes from.
                limit: The value the configuration asks for.
                actual: What this instance type provides.
                satisfied: Whether this instance type meets the constraint.
                prefer_larger: True when a larger actual is closer to meeting limit, False
                    when a smaller one is, None for an equality constraint.
            """
            checks.append(ConstraintCheck(name, limit, actual, satisfied, prefer_larger))

        def check_min(
            name: str, actual: Any, limit: Any = None, as_name: str | None = None
        ) -> None:
            """Record a lower-bound constraint, skipping it if the config didn't set one.

            Parameters:
                name: The configuration option holding the lower bound.
                actual: What this instance type provides.
                limit: The bound, if it isn't simply constraints[name].
                as_name: The name to report the constraint under, if not `name`.
            """
            if limit is None:
                limit = constraints.get(name)
            if limit is None:
                return
            check(as_name or name, limit, actual, actual >= limit, True)

        def check_max(
            name: str, actual: Any, limit: Any = None, as_name: str | None = None
        ) -> None:
            """Record an upper-bound constraint, skipping it if the config didn't set one.

            Parameters:
                name: The configuration option holding the upper bound.
                actual: What this instance type provides.
                limit: The bound, if it isn't simply constraints[name].
                as_name: The name to report the constraint under, if not `name`.
            """
            if limit is None:
                limit = constraints.get(name)
            if limit is None:
                return
            check(as_name or name, limit, actual, actual <= limit, False)

        instance_types = constraints.get("instance_types")
        if instance_types:
            if isinstance(instance_types, str):
                instance_types = [instance_types]
            name = str(instance_info.get("name", ""))
            matched = any(re.match(pattern, name) for pattern in instance_types)
            check("instance_types", ", ".join(instance_types), name, matched, None)

        cpus_per_task = self.effective_cpus_per_task(instance_info, constraints)
        min_tasks_per_instance = constraints.get("min_tasks_per_instance")
        max_tasks_per_instance = constraints.get("max_tasks_per_instance")

        num_cpus = instance_info["vcpu"]
        memory_per_cpu = instance_info["mem_gb"] / num_cpus
        memory_per_task = memory_per_cpu * cpus_per_task

        local_ssd_base_size = constraints.get("local_ssd_base_size")
        if local_ssd_base_size is None:
            local_ssd_base_size = 0
        local_ssd_per_cpu = (instance_info["local_ssd_gb"] - local_ssd_base_size) / num_cpus
        local_ssd_per_task = local_ssd_per_cpu * cpus_per_task

        if constraints.get("architecture") is not None:
            check(
                "architecture",
                constraints["architecture"],
                instance_info["architecture"],
                instance_info["architecture"] == constraints["architecture"],
                None,
            )

        # cpu_rank is only read when something asks about it, so an instance type that
        # doesn't report one can still be matched against the other constraints
        if constraints.get("min_cpu_rank") is not None:
            check_min("min_cpu_rank", instance_info["cpu_rank"])
        if constraints.get("max_cpu_rank") is not None:
            check_max("max_cpu_rank", instance_info["cpu_rank"])

        check_min("min_cpu", num_cpus)
        check_max("max_cpu", num_cpus)

        # min/max_tasks_per_instance are limits on the tasks an instance runs, so they are
        # compared against the tasks it would actually run. Turning them into vCPU bounds
        # instead rejected an instance for the vCPUs it would leave idle rather than for the
        # tasks it would run: at 3 vCPUs a task and a limit of 2 tasks, an 8-vCPU machine
        # runs exactly 2 and was still turned away because 8 is more than 6. Whether those
        # spare vCPUs are worth paying for is a question about price, and price is what
        # chooses between the instance types that qualify.
        task_capacity = int(num_cpus // cpus_per_task)
        if min_tasks_per_instance is not None:
            check_min("min_tasks_per_instance", task_capacity)
        if max_tasks_per_instance is not None:
            check_max("max_tasks_per_instance", task_capacity)

        check_min("min_total_memory", instance_info["mem_gb"])
        check_max("max_total_memory", instance_info["mem_gb"])
        check_min("min_memory_per_cpu", memory_per_cpu)
        check_max("max_memory_per_cpu", memory_per_cpu)
        check_min("min_memory_per_task", memory_per_task)
        check_max("max_memory_per_task", memory_per_task)
        check_min("min_local_ssd", instance_info["local_ssd_gb"])
        check_max("max_local_ssd", instance_info["local_ssd_gb"])
        check_min("min_local_ssd_per_cpu", local_ssd_per_cpu)
        check_max("max_local_ssd_per_cpu", local_ssd_per_cpu)
        check_min("min_local_ssd_per_task", local_ssd_per_task)
        check_max("max_local_ssd_per_task", local_ssd_per_task)

        # Boot disk types are a constraint only for providers that say which ones each
        # instance type supports. An instance type that supports none of the configured
        # types can't be started, and leaving it in only moves the failure to pricing,
        # which then reports that no prices were found rather than why.
        boot_disk_types = constraints.get("boot_disk_types")
        supported_boot_disk_types = instance_info.get("supported_boot_disk_types")
        if boot_disk_types:
            if isinstance(boot_disk_types, str):
                boot_disk_types = [boot_disk_types]
            if supported_boot_disk_types is None:
                # Support isn't known, so the instance type isn't ruled out; it is still
                # recorded as meeting the constraint, so that a summary over many types
                # doesn't report the constraint as met by none of them
                check("boot_disk_types", ", ".join(boot_disk_types), "unknown", True, None)
            else:
                check(
                    "boot_disk_types",
                    ", ".join(boot_disk_types),
                    ", ".join(supported_boot_disk_types) or "none",
                    any(t in supported_boot_disk_types for t in boot_disk_types),
                    None,
                )

        # Only asking for spot instances requires an instance type that offers them. Asking
        # for on-demand instances says nothing about spot, and requiring spot support for a
        # run that will never use it throws away instance types that would do the job
        if constraints.get("use_spot"):
            supports_spot = bool(instance_info["supports_spot"])
            check(
                "use_spot",
                "an instance type that supports spot",
                "supported" if supports_spot else "not supported",
                supports_spot,
                None,
            )

        return checks

    def _instance_matches_constraints(
        self, instance_info: dict[str, Any], constraints: dict[str, Any] | None = None
    ) -> bool:
        """Check whether instance_info satisfies all provided constraints.

        Matching uses exact equality for scalar constraints (e.g. architecture)
        and numeric comparisons for min/max constraints. instance_info must
        contain keys such as "vcpu", "mem_gb", "local_ssd_gb", "architecture",
        "cpu_rank", "supports_spot". constraints may define optional keys
        (cpus_per_task, min_cpu, max_cpu, architecture, use_spot, etc.); missing
        keys in constraints are treated as "no constraint" (any value matches).

        Parameters:
            instance_info: Dict mapping instance attribute names to values.
                Required keys used by the implementation: "vcpu", "mem_gb",
                "local_ssd_gb", "architecture", "cpu_rank", "supports_spot".
                Constraint-derived values use cpus_per_task, min_cpu, max_cpu
                (from constraints) for comparisons.
            constraints: Optional dict defining expected key->value pairs or
                min/max predicates. None means match all instances.

        Returns:
            True if instance_info satisfies all constraints; False otherwise.
            If constraints is None, returns True.

        Raises:
            TypeError: If instance_info or constraints have wrong types (e.g.
                non-dict). KeyError may be raised if instance_info is missing
                required keys used in the implementation.
        """
        return all(
            check.satisfied
            for check in self._check_instance_constraints(instance_info, constraints)
        )

    def describe_unmet_constraints(
        self,
        instance_infos: Iterable[dict[str, Any]],
        constraints: dict[str, Any] | None = None,
    ) -> list[str]:
        """Describe the constraints that not one of these instance types satisfies.

        Meant for the case where the configuration selects nothing at all: knowing that
        no instance type was left says nothing about which of a dozen constraints to
        relax, and a constraint that some type met is not the one to change.

        Parameters:
            instance_infos: Every instance type that was considered
            constraints: The constraints they were tested against

        Returns:
            list[str]: One line per constraint that every instance type failed, naming the
            configuration option, what it asks for, and the closest any instance type
            came. Empty if no constraint was failed by all of them.
        """
        satisfied_by_any: set[str] = set()
        failures: dict[str, list[ConstraintCheck]] = {}
        for instance_info in instance_infos:
            for check in self._check_instance_constraints(instance_info, constraints):
                if check.satisfied:
                    satisfied_by_any.add(check.name)
                else:
                    failures.setdefault(check.name, []).append(check)

        lines = []
        for name, checks in failures.items():
            if name in satisfied_by_any:
                continue
            first = checks[0]
            if first.prefer_larger is None:
                available = sorted({str(check.actual) for check in checks})
                if len(available) > 4:
                    available = available[:4] + ["..."]
                lines.append(f"{name}: needs {first.limit}, available: {', '.join(available)}")
                continue
            actuals = [check.actual for check in checks]
            closest = max(actuals) if first.prefer_larger else min(actuals)
            comparison = ">=" if first.prefer_larger else "<="
            lines.append(
                f"{name}: needs {comparison} {first.limit:g}, closest available {closest:g}"
            )
        return lines

    def describe_constraint_relaxations(
        self,
        instance_infos: Iterable[dict[str, Any]],
        constraints: dict[str, Any] | None = None,
        limit: int = 3,
    ) -> list[str]:
        """Say which constraints have to give, and by how far, to allow any instance type.

        Every constraint being satisfiable on its own is no help when they are not
        satisfiable together: what the user needs to know is the smallest change that makes
        the configuration workable. Each instance type is scored by the set of constraints
        it fails, and the smallest of those sets are the smallest groups of constraints that
        have to be relaxed together, with the value each would have to reach.

        Parameters:
            instance_infos: Every instance type that was considered
            constraints: The constraints they were tested against
            limit: How many alternatives to describe

        Returns:
            list[str]: One line per alternative, each naming the constraints to relax
            together, the value each would have to reach, and how many instance types would
            then match. Empty if some instance type already matches.
        """
        # The instance types that come closest, grouped by the set of constraints they
        # fail: the smallest of those sets are the smallest groups of constraints that have
        # to give way together
        instance_infos = list(instance_infos)
        failures: dict[frozenset[str], list[list[ConstraintCheck]]] = {}
        for instance_info in instance_infos:
            checks = self._check_instance_constraints(instance_info, constraints)
            failed = [check for check in checks if not check.satisfied]
            if not failed:
                # Something matches after all, so there is nothing to relax
                return []
            failures.setdefault(frozenset(check.name for check in failed), []).append(failed)

        if not failures:
            return []

        def shortfall(check: ConstraintCheck) -> float:
            """How far this instance type is from the constraint, as a ratio of 1 or more.

            Parameters:
                check: A constraint this instance type failed

            Returns:
                float: limit/actual for a minimum, actual/limit for a maximum, and 1 for a
                constraint with no ordering, so that the alternatives can be compared by
                how much of a change they ask for rather than by absolute size.
            """
            if check.prefer_larger is None:
                return 1.0
            try:
                if check.prefer_larger:
                    return (
                        float(check.limit) / float(check.actual) if check.actual else float("inf")
                    )
                return float(check.actual) / float(check.limit) if check.limit else float("inf")
            except (TypeError, ValueError, ZeroDivisionError):  # pragma: no cover - defensive
                return float("inf")

        def closest(group: list[list[ConstraintCheck]]) -> list[ConstraintCheck]:
            """Return the failed checks of the instance type asking for the least change.

            Parameters:
                group: One entry per instance type, each the checks that type failed.

            Returns:
                list[ConstraintCheck]: The failed checks of the nearest instance type.
            """
            return min(group, key=lambda failed: max(shortfall(check) for check in failed))

        def admitted(targets: dict[str, Any]) -> int:
            """Count the instance types that would match with these constraints relaxed.

            Every constraint is tested again under the relaxed configuration, because
            relaxing one can change others: with CPU wasting allowed, a smaller
            min_memory_per_task can fit more tasks on an instance type and so break
            max_tasks_per_instance. instance_types is relaxed to accept the quoted name as
            one more pattern, which can let in other types whose names begin the same way,
            boot_disk_types to accept the types quoted, and use_spot to on-demand.

            Parameters:
                targets: The constraint name mapped to the value it would be relaxed to.

            Returns:
                int: How many instance types would then match.
            """
            relaxed = dict(constraints or {})
            for name, target in targets.items():
                if name == "instance_types":
                    patterns = relaxed[name]
                    if isinstance(patterns, str):
                        patterns = [patterns]
                    relaxed[name] = [*patterns, str(target)]
                elif name == "boot_disk_types":
                    relaxed[name] = [t for t in str(target).split(", ") if t != "none"]
                elif name == "use_spot":
                    # The only way to accept a type without spot is not to use spot
                    relaxed[name] = False
                else:
                    relaxed[name] = target
            return sum(
                all(
                    check.satisfied
                    for check in self._check_instance_constraints(instance_info, relaxed)
                )
                for instance_info in instance_infos
            )

        fewest = min(len(key) for key in failures)
        alternatives = []
        for key in failures:
            if len(key) != fewest:
                continue
            group = failures[key]
            # Quote one instance type's numbers rather than the best of each constraint
            # separately, which can describe a machine that doesn't exist
            reference = {check.name: check for check in closest(group)}
            targets = {name: check.actual for name, check in reference.items()}
            alternatives.append((admitted(targets), key, reference))
        # Prefer the alternatives that let in the most instance types
        alternatives.sort(key=lambda alternative: (-alternative[0], sorted(alternative[1])))

        lines = []
        for count, key, reference in alternatives[:limit]:
            parts = []
            for name in sorted(key):
                check = reference[name]
                if check.prefer_larger is None:
                    parts.append(f"{name} would have to accept {check.actual}")
                elif check.prefer_larger:
                    parts.append(
                        f"{name} would have to come down from {check.limit:g} to {check.actual:g}"
                    )
                else:
                    parts.append(
                        f"{name} would have to go up from {check.limit:g} to {check.actual:g}"
                    )
            lines.append(f"{' and '.join(parts)}, and {count} instance type(s) would match")
        return lines

    def describe_rejected_instance_types(
        self,
        instance_infos: Iterable[dict[str, Any]],
        constraints: dict[str, Any] | None = None,
    ) -> list[str]:
        """Say, for each instance type the constraints rule out, which constraints it fails.

        Parameters:
            instance_infos: The instance types to test
            constraints: The constraints to test them against

        Returns:
            list[str]: One line per instance type that fails at least one constraint,
            naming each failed constraint, what it asks for, and what the instance type
            has. The types that fail the fewest constraints, the nearest to qualifying,
            come first, then by name, so that the top of a long list is the useful part.
        """
        rejected = []
        for instance_info in instance_infos:
            failed = [
                check
                for check in self._check_instance_constraints(instance_info, constraints)
                if not check.satisfied
            ]
            if failed:
                rejected.append((len(failed), str(instance_info.get("name")), failed))

        lines = []
        for _, name, failed in sorted(rejected, key=lambda entry: entry[:2]):
            reasons = []
            for check in failed:
                if check.prefer_larger is None:
                    reasons.append(f"{check.name} needs {check.limit}, has {check.actual}")
                else:
                    comparison = ">=" if check.prefer_larger else "<="
                    reasons.append(
                        f"{check.name} needs {comparison} {check.limit:g}, has {check.actual:g}"
                    )
            lines.append(f"{name}: {'; '.join(reasons)}")
        return lines

    async def explain_no_instance_types(self, constraints: dict[str, Any] | None) -> list[str]:
        """Explain why the constraints leave no instance type to start.

        Every instance type the provider offers is listed again here, without the
        constraints, so the explanation can say which constraints not one of them
        satisfies, and, since constraints that are each met by some instance type can
        still be impossible to meet together, the smallest groups of constraints that
        would have to be relaxed to allow one. Last comes every instance type with the
        constraints it fails, nearest to qualifying first.

        Parameters:
            constraints: The constraints that selected nothing

        Returns:
            list[str]: The explanation, wrapped and indented, one line per element.
            Empty if the instance types could not be listed.
        """
        try:
            all_instance_types = await self.get_available_instance_types()
        except Exception as e:  # pragma: no cover - diagnosis must not mask the real error
            self._logger.debug(f"Could not list unconstrained instance types: {e}")
            return []

        lines: list[str] = []

        def report(text: str, indent: str = "") -> None:
            """Add one paragraph, wrapped, with continuations indented under it.

            Parameters:
                text: The paragraph to add.
                indent: Prefix for every line of it.
            """
            lines.extend(f"{indent}{line}" for line in wrap_log_text(text, indent="  "))

        report(
            f"No instance type meets the requirements. Of the {len(all_instance_types)} "
            "instance types offered here:"
        )
        unmet = self.describe_unmet_constraints(all_instance_types.values(), constraints)
        if unmet:
            report("these constraints are met by none of them:", indent="  ")
            for line in unmet:
                report(line, indent="    ")

        relaxations = self.describe_constraint_relaxations(all_instance_types.values(), constraints)
        if relaxations:
            if unmet:
                report("the fewest changes that would allow an instance type:", indent="  ")
            else:
                report(
                    "every constraint is met by some instance type, but no single instance "
                    "type meets all of them at once. The fewest changes that would allow "
                    "one:",
                    indent="  ",
                )
            for line in relaxations:
                report(line, indent="    ")
        elif not unmet:
            # Every instance type passes every constraint, so the constraints are not what
            # emptied the list: the provider passed these types over for a reason of its
            # own, such as a machine family this version has no information for
            report(
                "no constraint rules them out, so they were passed over for another "
                "reason; see the warnings above about skipped machine families",
                indent="  ",
            )

        # The summary above says what to change; this says why each instance type was
        # ruled out, which is what to look at when the summary doesn't explain it
        rejected = self.describe_rejected_instance_types(all_instance_types.values(), constraints)
        if rejected:
            report(
                "each instance type and the constraints it fails, those nearest to "
                "qualifying first:",
                indent="  ",
            )
            lines.extend(f"    {line}" for line in rejected)
        return lines

    async def _report_no_instance_types(self, constraints: dict[str, Any] | None) -> None:
        """Log why the constraints left no instance type to start.

        Parameters:
            constraints: The constraints that selected nothing
        """
        for line in await self.explain_no_instance_types(constraints):
            self._logger.error(line)

    def _get_boot_disk_size(
        self, instance_info: dict[str, Any], boot_disk_constraints: dict[str, Any]
    ) -> float:
        """Compute boot disk size in GB from instance and constraint settings.

        Missing constraint keys boot_disk_base_size, boot_disk_per_cpu, and
        boot_disk_per_task are treated as 0. total_boot_disk_size (minimum
        floor) defaults to 10 GB if missing. Formula: boot_disk_from_cpus =
        boot_disk_base_size + boot_disk_per_cpu * num_cpus;
        boot_disk_from_tasks = boot_disk_base_size + boot_disk_per_task *
        tasks_per_instance. The returned size is
        max(total_boot_disk_size, boot_disk_from_cpus, boot_disk_from_tasks),
        so the effective minimum is 10 GB. No exception is raised for missing
        keys.

        The per-task term is multiplied by the tasks the instance type will actually run,
        which is not always vcpu // cpus_per_task: a task given extra vCPUs to get the
        memory it needs, or a max_tasks_per_instance cap, means fewer tasks on the instance
        and so less disk for them. Sizing the disk for tasks that will not run buys disk
        that will not be used, and the disk is part of what the instance type costs, so it
        also makes the instance types that waste vCPUs look more expensive than they are.

        Parameters:
            instance_info: dict[str, Any] – instance attributes; "vcpu" and "mem_gb" are
                used for per-cpu/per-task sizing.
            boot_disk_constraints: dict[str, Any] – keys read: boot_disk_base_size
                (numeric, default 0), boot_disk_per_cpu (numeric, default 0),
                boot_disk_per_task (numeric, default 0), total_boot_disk_size
                (numeric, default 10), plus whatever tasks_per_instance reads.

        Returns:
            float: Computed boot disk size in gigabytes (minimum 10 GB). No
            exception is raised for missing keys.
        """
        boot_disk_base_size = boot_disk_constraints.get("boot_disk_base_size")
        if boot_disk_base_size is None:
            boot_disk_base_size = 0
        boot_disk_per_cpu = boot_disk_constraints.get("boot_disk_per_cpu")
        if boot_disk_per_cpu is None:
            boot_disk_per_cpu = 0
        boot_disk_per_task = boot_disk_constraints.get("boot_disk_per_task")
        if boot_disk_per_task is None:
            boot_disk_per_task = 0
        num_cpus = instance_info["vcpu"]
        tasks_per_instance = self.tasks_per_instance(instance_info, boot_disk_constraints)

        boot_disk = boot_disk_constraints.get("total_boot_disk_size")
        if boot_disk is None:
            boot_disk = 10  # TODO Default is for GCP
        boot_disk_from_cpus = boot_disk_base_size + boot_disk_per_cpu * num_cpus
        boot_disk_from_tasks = boot_disk_base_size + boot_disk_per_task * tasks_per_instance

        return max(boot_disk, boot_disk_from_cpus, boot_disk_from_tasks)

    @abstractmethod
    async def get_available_instance_types(
        self, constraints: dict[str, Any] | None = None
    ) -> dict[str, dict[str, Any]]:
        """Get available instance types with their specifications.


        Args:
            constraints: Dictionary of constraints to filter instance types by. Constraints
                include::
                    "instance_types": List of regex patterns to filter instance types by name
                    "architecture": Architecture (X86_64 or ARM64)
                    "min_cpu": Minimum number of vCPUs
                    "max_cpu": Maximum number of vCPUs
                    "min_total_memory": Minimum total memory in GB
                    "max_total_memory": Maximum total memory in GB
                    "min_memory_per_cpu": Minimum memory per vCPU in GB
                    "max_memory_per_cpu": Maximum memory per vCPU in GB
                    "min_local_ssd": Minimum amount of local SSD storage in GB
                    "max_local_ssd": Maximum amount of local SSD storage in GB
                    "min_local_ssd_per_cpu": Minimum amount of local SSD storage per vCPU
                    "max_local_ssd_per_cpu": Maximum amount of local SSD storage per vCPU
                    "min_boot_disk": Minimum amount of boot disk storage in GB
                    "max_boot_disk": Maximum amount of boot disk storage in GB
                    "min_boot_disk_per_cpu": Minimum amount of boot disk storage per vCPU
                    "max_boot_disk_per_cpu": Maximum amount of boot disk storage per vCPU
                    "use_spot": Whether to filter for spot-capable instance types

        Returns:
            Dictionary mapping instance type to a dictionary of instance type specifications::
                "name": instance type name
                "vcpu": number of vCPUs
                "mem_gb": amount of RAM in GB
                "local_ssd_gb": amount of local SSD storage in GB
                "boot_disk_gb": amount of boot disk storage in GB
                "architecture": architecture of the instance type
                "supports_spot": whether the instance type supports spot pricing
                "description": description of the instance type
                "url": URL to the instance type details
        """
        pass  # pragma: no cover

    @abstractmethod
    async def get_instance_pricing(
        self,
        instance_types: dict[str, dict[str, Any]],
        *,
        use_spot: bool = False,
        boot_disk_constraints: dict[str, Any] | None = None,
    ) -> InstancePricingResult:
        """
        Get the hourly price for one or more specific instance types.

        Parameters:
            instance_types: A dictionary mapping instance type to a dictionary of instance type
                specifications as returned by get_available_instance_types().
            use_spot: Whether to use spot pricing.
            boot_disk_constraints: Dictionary of constraints used to determine the boot disk type
                and size. These are from the same config as the instance type constraints but are
                not used to filter instances.

        Returns:
            InstancePricingResult: A mapping of instance_type -> region -> zone -> PricingInfo.
            Each instance_type maps to regions; each region maps to zones; each zone maps to a
            PricingInfo dict with keys such as "cpu_price", "per_cpu_price", "mem_price",
            "mem_per_gb_price", "boot_disk_price", "boot_disk_per_gb_price", "local_ssd_price",
            "local_ssd_per_gb_price", "total_price", "total_price_per_cpu", "zone" (and possibly
            instance type info). All numeric values are in USD per hour (or per GB/hour where
            applicable). If any price is not available, it is set to None.
        """
        pass  # pragma: no cover

    @abstractmethod
    async def get_optimal_instance_type(
        self, constraints: dict[str, Any] | None = None
    ) -> dict[str, float | str | None]:
        """
        Get the most cost-effective instance type that meets the constraints.

        Args:
            constraints: Dictionary of constraints to filter instance types by. Constraints
                include::
                    "instance_types": List of regex patterns to filter instance types by name
                    "architecture": Architecture (X86_64 or ARM64)
                    "min_cpu": Minimum number of vCPUs
                    "max_cpu": Maximum number of vCPUs
                    "min_total_memory": Minimum total memory in GB
                    "max_total_memory": Maximum total memory in GB
                    "min_memory_per_cpu": Minimum memory per vCPU in GB
                    "max_memory_per_cpu": Maximum memory per vCPU in GB
                    "min_local_ssd": Minimum amount of local SSD storage in GB
                    "max_local_ssd": Maximum amount of local SSD storage in GB
                    "min_local_ssd_per_cpu": Minimum amount of local SSD storage per vCPU
                    "max_local_ssd_per_cpu": Maximum amount of local SSD storage per vCPU
                    "min_storage": Minimum amount of other storage in GB
                    "max_storage": Maximum amount of other storage in GB
                    "min_storage_per_cpu": Minimum amount of other storage per vCPU
                    "max_storage_per_cpu": Maximum amount of other storage per vCPU
                    "use_spot": Whether to use spot instances

        Returns:
            Tuple of:
                - GCP instance type name (e.g., 'n1-standard-2')
                - Zone in which the instance type is cheapest
                - Price of the instance type in USD/hour
        """
        pass  # pragma: no cover

    @abstractmethod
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
        Start a new instance and return its ID.

        If more than one zone is permitted, each is tried in turn until one creates the
        instance, because the usual reason a creation fails is that the zone has run out of
        the requested machine type and its neighbours have not.

        Args:
            instance_type: Type of instance to start
            startup_script: The startup script
            job_id: Job ID to use for the instance
            use_spot: Whether to use a spot instance
            image_uri: Image URI to use
            zone: Preferred zone for the instance; if not specified use the configured
                zones, or if none choose from the zones of the region
            exclude_zones: Zones not to create the instance in, whatever the configuration
                permits, because the caller knows something about them that this manager
                does not

        Returns:
            A tuple containing the ID of the started instance and the zone it was started
            in
        """
        pass  # pragma: no cover

    @abstractmethod
    async def restart_instance(self, instance_id: str, zone: str | None = None) -> None:
        """Start an instance that exists but is stopped.

        A spot instance that the provider reclaims is stopped, not deleted: its disk and
        its identity survive, so bringing it back is cheaper and faster than creating a
        replacement, and it works in a zone that no longer has capacity to create one.

        Args:
            instance_id: Instance name
            zone: The zone the instance is in; if not specified use the default zone

        Raises:
            Provider-specific exceptions if the instance cannot be started, which for a
            reclaimed spot instance usually means the zone still has no capacity for it.
        """
        pass  # pragma: no cover

    @abstractmethod
    async def terminate_instance(self, instance_id: str, zone: str | None = None) -> None:
        """Terminate an instance by ID.

        Args:
            instance_id: Instance name
            zone: The zone the instance is in; if not specified use the default zone
        """
        pass  # pragma: no cover

    @abstractmethod
    async def list_running_instances(
        self, job_id: str | None = None, include_non_job: bool = False
    ) -> list[dict[str, Any]]:
        """List currently running instances, optionally filtered by job.

        "Running" means instances that are in a runnable state (e.g. RUNNING
        or equivalent provider status). Filtering: if job_id is set, only
        instances associated with that job are included unless include_non_job
        is True, in which case instances not tied to any job may also be
        included. Ordering of the list is implementation-defined.

        Parameters:
            job_id: Optional str used to filter instances by associated job.
            include_non_job: If True, include instances not tied to any job.

        Returns:
            list[dict[str, Any]]: Each dict has at least: id (str), state (str),
            tags (list[str]), creation_time (str | datetime), zone (str), type
            (str). Optional key job_id (str | None). Additional provider-specific
            metadata keys (e.g. boot_disk_type, private_ip) may be present.

        Raises:
            Provider-specific exceptions on API or credential errors.
        """
        pass  # pragma: no cover

    @abstractmethod
    async def list_available_images(self) -> list[dict[str, Any]]:
        """
        List available VM images.
        Returns common public OS images and the user's own custom images.

        Returns:
            List of dictionaries with image information
        """
        pass  # pragma: no cover

    @abstractmethod
    async def get_image_from_family(self, family_name: str) -> str | None:
        """
        Get the latest image from a specific family.

        Args:
            family_name: Image family name

        Returns:
            Image URI
        """
        pass  # pragma: no cover

    @abstractmethod
    async def get_default_image(self) -> str | None:
        """
        Get the latest Ubuntu 24.04 LTS image for Compute Engine.

        Returns:
            Image URI
        """
        pass  # pragma: no cover

    @abstractmethod
    async def get_available_regions(self, prefix: str | None = None) -> dict[str, Any]:
        """Get all available regions and their attributes.

        Parameters:
            prefix: Optional filter; if given, return only regions whose name or
                identifier starts with this string. None means no filtering.

        Returns:
            dict[str, Any]: Mapping of region identifiers (or names) to their
            attribute dicts (e.g. availability, zones, metadata). Value types
            depend on the provider.
        """
        pass  # pragma: no cover
