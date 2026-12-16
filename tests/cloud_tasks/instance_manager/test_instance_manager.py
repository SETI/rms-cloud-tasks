"""Tests for cloud_tasks.instance_manager: InstanceManager and provider factory."""

import logging
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from cloud_tasks.common.config import AWSConfig, ProviderConfig
from cloud_tasks.instance_manager.aws import AWSEC2InstanceManager
from cloud_tasks.instance_manager.instance_manager import (
    InstanceManager,
    InstancePricingResult,
)


def _concrete_instance_manager(**kwargs) -> InstanceManager:
    """Build an InstanceManager with the abstract methods stubbed out.

    Parameters:
        **kwargs: Fields to set on the ProviderConfig the manager is built with.

    Returns:
        InstanceManager: A concrete subclass whose provider methods do nothing, for
        exercising the constraint logic the base class implements.
    """

    class ConcreteInstanceManager(InstanceManager):
        """An InstanceManager whose provider calls do nothing.

        The signatures match InstanceManager so that static checking notices if the
        interface moves out from under the constraint logic these tests exercise.
        """

        async def get_available_instance_types(
            self, constraints: dict[str, Any] | None = None
        ) -> dict[str, dict[str, Any]]:
            """Never called; these tests don't ask the provider for instance types."""
            raise NotImplementedError

        async def get_instance_pricing(
            self,
            instance_types: dict[str, dict[str, Any]],
            use_spot: bool = False,
            boot_disk_constraints: dict[str, Any] | None = None,
        ) -> InstancePricingResult:
            """Never called; these tests don't ask the provider for prices."""
            raise NotImplementedError

        async def get_optimal_instance_type(
            self, constraints: dict[str, Any] | None = None
        ) -> dict[str, float | str | None]:
            """Never called; these tests don't ask the provider to choose a type."""
            raise NotImplementedError

        async def start_instance(self, **kwargs: Any) -> tuple[str, str]:
            """Never called; these tests don't create instances."""
            raise NotImplementedError

        async def restart_instance(self, instance_id: str, zone: str | None = None) -> None:
            """Never called; these tests don't restart instances."""
            raise NotImplementedError

        async def terminate_instance(self, instance_id: str, zone: str | None = None) -> None:
            """Never called; these tests don't terminate instances."""
            raise NotImplementedError

        async def list_running_instances(
            self, job_id: str | None = None, include_non_job: bool = False
        ) -> list[dict[str, Any]]:
            """Never called; these tests don't list instances."""
            raise NotImplementedError

        async def get_image_from_family(self, family_name: str) -> str | None:
            """Never called; these tests don't look up images."""
            raise NotImplementedError

        async def get_default_image(self) -> str | None:
            """Never called; these tests don't look up images."""
            raise NotImplementedError

        async def list_available_images(self) -> list[dict[str, Any]]:
            """Never called; these tests don't list images."""
            raise NotImplementedError

        async def get_available_regions(self, prefix: str | None = None) -> dict[str, Any]:
            """Never called; these tests don't list regions."""
            raise NotImplementedError

    return ConcreteInstanceManager(ProviderConfig(**kwargs))


class TestInstanceManager:
    """Validates InstanceManager constraint matching and factory behavior."""

    @pytest.fixture
    def base_instance_info(self) -> dict:
        """Base instance info fixture with typical values."""
        return {
            "vcpu": 4,
            "mem_gb": 16,  # 4GB per CPU
            "local_ssd_gb": 40,  # 10GB per CPU
            "architecture": "X86_64",
            "supports_spot": True,
        }

    @pytest.fixture
    def instance_manager(self) -> InstanceManager:
        """Create a concrete instance manager for testing."""
        return _concrete_instance_manager()

    def test_instance_matches_constraints_no_constraints(
        self, instance_manager: InstanceManager, base_instance_info: dict
    ) -> None:
        """Test with no constraints."""
        # Empty dict constraints
        assert instance_manager._instance_matches_constraints(base_instance_info, {})
        # None constraints should be treated the same as empty dict
        assert instance_manager._instance_matches_constraints(base_instance_info, None)
        # Explicit None constraints
        assert instance_manager._instance_matches_constraints(base_instance_info, constraints=None)

    def test_instance_matches_constraints_architecture(
        self, instance_manager: InstanceManager, base_instance_info: dict
    ) -> None:
        """Test architecture matching."""
        # Matching architecture
        assert instance_manager._instance_matches_constraints(
            base_instance_info, {"architecture": "X86_64"}
        )
        # Non-matching architecture
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"architecture": "ARM64"}
        )
        # No architecture constraint
        assert instance_manager._instance_matches_constraints(
            base_instance_info, {"architecture": None}
        )

    def test_instance_matches_constraints_cpu_limits(self, instance_manager, base_instance_info):
        """Test CPU limit constraints"""
        # Within limits
        assert instance_manager._instance_matches_constraints(
            base_instance_info, {"min_cpu": 2, "max_cpu": 8}
        )
        # Below minimum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"min_cpu": 8}
        )
        # Above maximum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"max_cpu": 2}
        )
        # Only min_cpu
        assert instance_manager._instance_matches_constraints(base_instance_info, {"min_cpu": 2})
        # Only max_cpu
        assert instance_manager._instance_matches_constraints(base_instance_info, {"max_cpu": 8})

    def test_instance_matches_constraints_tasks_per_instance(
        self, instance_manager, base_instance_info
    ):
        """Test tasks per instance constraints affecting CPU limits"""
        # Test min_tasks_per_instance affecting min_cpu
        assert not instance_manager._instance_matches_constraints(
            base_instance_info,
            {"cpus_per_task": 2, "min_tasks_per_instance": 3},  # Requires 6 CPUs
        )
        assert instance_manager._instance_matches_constraints(
            base_instance_info,
            {"cpus_per_task": 1, "min_tasks_per_instance": 2},  # Requires 2 CPUs
        )

        # Test max_tasks_per_instance affecting max_cpu
        assert instance_manager._instance_matches_constraints(
            base_instance_info,
            {"cpus_per_task": 1, "max_tasks_per_instance": 6},  # Allows up to 6 CPUs
        )
        assert not instance_manager._instance_matches_constraints(
            base_instance_info,
            {"cpus_per_task": 2, "max_tasks_per_instance": 1},  # Allows only 2 CPUs
        )

        # Test both min and max tasks
        assert instance_manager._instance_matches_constraints(
            base_instance_info,
            {"cpus_per_task": 1, "min_tasks_per_instance": 2, "max_tasks_per_instance": 6},
        )

    def test_instance_matches_constraints_memory_total(self, instance_manager, base_instance_info):
        """Test total memory constraints"""
        # Within limits
        assert instance_manager._instance_matches_constraints(
            base_instance_info, {"min_total_memory": 8, "max_total_memory": 32}
        )
        # Below minimum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"min_total_memory": 32}
        )
        # Above maximum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"max_total_memory": 8}
        )
        # Only min
        assert instance_manager._instance_matches_constraints(
            base_instance_info, {"min_total_memory": 8}
        )
        # Only max
        assert instance_manager._instance_matches_constraints(
            base_instance_info, {"max_total_memory": 32}
        )

    def test_instance_matches_constraints_memory_per_cpu(
        self, instance_manager, base_instance_info
    ):
        """Test memory per CPU constraints"""
        # Within limits (4GB per CPU)
        assert instance_manager._instance_matches_constraints(
            base_instance_info, {"min_memory_per_cpu": 2, "max_memory_per_cpu": 8}
        )
        # Below minimum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"min_memory_per_cpu": 8}
        )
        # Above maximum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"max_memory_per_cpu": 2}
        )

    def test_instance_matches_constraints_memory_per_task(
        self, instance_manager, base_instance_info
    ):
        """Test memory per task constraints"""
        # Within limits (4GB per CPU * cpus_per_task)
        assert instance_manager._instance_matches_constraints(
            base_instance_info,
            {"cpus_per_task": 2, "min_memory_per_task": 4, "max_memory_per_task": 16},
        )
        # Below minimum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"cpus_per_task": 1, "min_memory_per_task": 8}
        )
        # Above maximum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"cpus_per_task": 2, "max_memory_per_task": 4}
        )

    def test_instance_matches_constraints_local_ssd(self, instance_manager, base_instance_info):
        """Test local SSD constraints"""
        # Within limits
        assert instance_manager._instance_matches_constraints(
            base_instance_info, {"min_local_ssd": 20, "max_local_ssd": 80}
        )
        # Below minimum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"min_local_ssd": 80}
        )
        # Above maximum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"max_local_ssd": 20}
        )

    def test_instance_matches_constraints_local_ssd_per_cpu(
        self, instance_manager, base_instance_info
    ):
        """Test local SSD per CPU constraints"""
        # Within limits (10GB per CPU)
        assert instance_manager._instance_matches_constraints(
            base_instance_info,
            {"local_ssd_base_size": 0, "min_local_ssd_per_cpu": 5, "max_local_ssd_per_cpu": 15},
        )
        # Below minimum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"local_ssd_base_size": 0, "min_local_ssd_per_cpu": 15}
        )
        # Above maximum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info, {"local_ssd_base_size": 0, "max_local_ssd_per_cpu": 5}
        )
        # With base size
        assert instance_manager._instance_matches_constraints(
            base_instance_info,
            {"local_ssd_base_size": 10, "min_local_ssd_per_cpu": 5, "max_local_ssd_per_cpu": 15},
        )
        assert not instance_manager._instance_matches_constraints(
            base_instance_info,
            {"local_ssd_base_size": 30, "min_local_ssd_per_cpu": 5, "max_local_ssd_per_cpu": 15},
        )

    def test_instance_matches_constraints_local_ssd_per_task(
        self, instance_manager, base_instance_info
    ):
        """Test local SSD per task constraints"""
        # Within limits (10GB per CPU * cpus_per_task)
        assert instance_manager._instance_matches_constraints(
            base_instance_info,
            {
                "cpus_per_task": 2,
                "local_ssd_base_size": 0,
                "min_local_ssd_per_task": 10,
                "max_local_ssd_per_task": 30,
            },
        )
        # Below minimum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info,
            {"cpus_per_task": 1, "local_ssd_base_size": 0, "min_local_ssd_per_task": 15},
        )
        # Above maximum
        assert not instance_manager._instance_matches_constraints(
            base_instance_info,
            {"cpus_per_task": 2, "local_ssd_base_size": 0, "max_local_ssd_per_task": 10},
        )
        # With base size
        assert instance_manager._instance_matches_constraints(
            base_instance_info,
            {
                "cpus_per_task": 2,
                "local_ssd_base_size": 10,
                "min_local_ssd_per_task": 10,
                "max_local_ssd_per_task": 30,
            },
        )
        assert not instance_manager._instance_matches_constraints(
            base_instance_info,
            {
                "cpus_per_task": 2,
                "local_ssd_base_size": 30,
                "min_local_ssd_per_task": 10,
                "max_local_ssd_per_task": 30,
            },
        )

    def test_instance_matches_constraints_spot(self, instance_manager, base_instance_info):
        """Test spot instance constraints"""
        # Create a copy of base_instance_info to avoid modifying the fixture
        spot_instance = dict(base_instance_info)
        spot_instance["supports_spot"] = True
        non_spot_instance = dict(base_instance_info)
        non_spot_instance["supports_spot"] = False

        # Instance supports spot and spot requested
        assert instance_manager._instance_matches_constraints(spot_instance, {"use_spot": True})
        # Instance supports spot and use_spot is None
        assert instance_manager._instance_matches_constraints(spot_instance, {"use_spot": None})
        # Instance doesn't support spot but spot requested
        assert not instance_manager._instance_matches_constraints(
            non_spot_instance, {"use_spot": True}
        )
        # Instance doesn't support spot but use_spot is None
        assert instance_manager._instance_matches_constraints(non_spot_instance, {"use_spot": None})
        # No spot constraint for spot-supporting instance
        assert instance_manager._instance_matches_constraints(spot_instance, {})
        # No spot constraint for non-spot-supporting instance
        assert instance_manager._instance_matches_constraints(non_spot_instance, {})
        # Asking for on-demand instances says nothing about whether spot is supported
        assert instance_manager._instance_matches_constraints(spot_instance, {"use_spot": False})
        assert instance_manager._instance_matches_constraints(
            non_spot_instance, {"use_spot": False}
        )

    def test_instance_matches_constraints_tasks_per_instance_with_cpu_limits(
        self, instance_manager, base_instance_info
    ):
        """Test tasks per instance constraints when min/max_cpu are specified"""
        # Test min_cpu being set to max of min_cpu and min_tasks * cpus_per_task
        assert instance_manager._instance_matches_constraints(
            base_instance_info,
            {
                "cpus_per_task": 1,
                "min_tasks_per_instance": 2,  # Requires 2 CPUs
                "min_cpu": 3,  # Should take precedence over min_tasks
            },
        )
        assert not instance_manager._instance_matches_constraints(
            base_instance_info,
            {
                "cpus_per_task": 2,
                "min_tasks_per_instance": 3,  # Requires 6 CPUs
                "min_cpu": 2,  # Should be overridden by min_tasks requirement
            },
        )

        # Test max_cpu being set to min of max_cpu and max_tasks * cpus_per_task
        assert instance_manager._instance_matches_constraints(
            base_instance_info,
            {
                "cpus_per_task": 1,
                "max_tasks_per_instance": 6,  # Allows 6 CPUs
                "max_cpu": 5,  # Should take precedence over max_tasks
            },
        )
        assert not instance_manager._instance_matches_constraints(
            base_instance_info,
            {
                "cpus_per_task": 1,
                "max_tasks_per_instance": 2,  # Allows only 2 CPUs
                "max_cpu": 8,  # Should be overridden by max_tasks limit
            },
        )

        # Test both min and max with tasks per instance
        assert instance_manager._instance_matches_constraints(
            base_instance_info,
            {
                "cpus_per_task": 1,
                "min_tasks_per_instance": 2,  # Requires 2 CPUs
                "max_tasks_per_instance": 6,  # Allows 6 CPUs
                "min_cpu": 3,  # Takes precedence over min_tasks
                "max_cpu": 5,  # Takes precedence over max_tasks
            },
        )
        assert not instance_manager._instance_matches_constraints(
            base_instance_info,
            {
                "cpus_per_task": 1,
                "min_tasks_per_instance": 5,  # Requires 5 CPUs
                "max_tasks_per_instance": 8,  # Allows 8 CPUs
                "min_cpu": 2,  # Overridden by min_tasks
                "max_cpu": 6,  # Irrelevant as min_tasks already exceeds instance CPUs
            },
        )


class TestEffectiveCpusPerTask:
    """Validates how allow_cpu_wasting changes the vCPUs a task is given."""

    @pytest.fixture
    def instance_manager(self) -> InstanceManager:
        """A concrete instance manager; only the base class methods are exercised."""
        return _concrete_instance_manager()

    @pytest.fixture
    def low_memory_instance(self) -> dict:
        """An instance type with 1 GB of memory per vCPU."""
        return {
            "name": "c2-highcpu-8",
            "vcpu": 8,
            "mem_gb": 8,
            "local_ssd_gb": 0,
            "architecture": "X86_64",
            "supports_spot": True,
        }

    def test_unset_leaves_cpus_per_task_alone(self, instance_manager, low_memory_instance):
        """Without allow_cpu_wasting a task gets exactly what it asked for."""
        constraints = {"cpus_per_task": 1, "min_memory_per_task": 4}
        assert instance_manager.effective_cpus_per_task(low_memory_instance, constraints) == 1

    def test_raises_cpus_to_supply_the_memory_a_task_needs(
        self, instance_manager, low_memory_instance
    ):
        """A task needing 4 GB on a 1 GB-per-vCPU machine is given 4 vCPUs."""
        constraints = {
            "cpus_per_task": 1,
            "min_memory_per_task": 4,
            "allow_cpu_wasting": True,
        }
        assert instance_manager.effective_cpus_per_task(low_memory_instance, constraints) == 4

    def test_never_lowers_cpus_per_task(self, instance_manager, low_memory_instance):
        """Memory that is already satisfied doesn't take vCPUs away from a task."""
        constraints = {
            "cpus_per_task": 4,
            "min_memory_per_task": 2,
            "allow_cpu_wasting": True,
        }
        assert instance_manager.effective_cpus_per_task(low_memory_instance, constraints) == 4

    def test_capped_at_the_size_of_the_instance(self, instance_manager, low_memory_instance):
        """A task can't be given more vCPUs than the instance has.

        The whole instance still has less memory than the task needs, so the instance type
        has to fail the memory constraint rather than be made to look adequate.
        """
        constraints = {
            "cpus_per_task": 1,
            "min_memory_per_task": 32,
            "allow_cpu_wasting": True,
        }
        assert instance_manager.effective_cpus_per_task(low_memory_instance, constraints) == 8
        assert not instance_manager._instance_matches_constraints(low_memory_instance, constraints)

    def test_memory_constraint_is_satisfied_by_wasting_cpus(
        self, instance_manager, low_memory_instance
    ):
        """An instance type rejected for memory per task is accepted with cpu wasting."""
        constraints = {"cpus_per_task": 1, "min_memory_per_task": 4}
        assert not instance_manager._instance_matches_constraints(low_memory_instance, constraints)

        constraints["allow_cpu_wasting"] = True
        assert instance_manager._instance_matches_constraints(low_memory_instance, constraints)

    def test_tasks_per_instance_constraints_use_the_raised_cpus_per_task(
        self, instance_manager, low_memory_instance
    ):
        """Wasting vCPUs means fewer tasks fit, and min_tasks_per_instance knows it."""
        constraints = {
            "cpus_per_task": 1,
            "min_memory_per_task": 4,
            "allow_cpu_wasting": True,
            # 8 vCPUs at 4 per task is 2 tasks, so 3 is out of reach
            "min_tasks_per_instance": 3,
        }
        assert not instance_manager._instance_matches_constraints(low_memory_instance, constraints)

        constraints["min_tasks_per_instance"] = 2
        assert instance_manager._instance_matches_constraints(low_memory_instance, constraints)


class TestDescribeUnmetConstraints:
    """Validates the report produced when the constraints select no instance type."""

    @pytest.fixture
    def instance_manager(self) -> InstanceManager:
        """A concrete instance manager; only the base class methods are exercised."""
        return _concrete_instance_manager()

    @pytest.fixture
    def instance_types(self) -> list[dict]:
        """Two instance types with different amounts of memory."""
        return [
            {
                "name": "small",
                "vcpu": 2,
                "mem_gb": 4,
                "local_ssd_gb": 0,
                "architecture": "X86_64",
                "supports_spot": True,
            },
            {
                "name": "large",
                "vcpu": 8,
                "mem_gb": 32,
                "local_ssd_gb": 0,
                "architecture": "X86_64",
                "supports_spot": False,
            },
        ]

    def test_reports_only_constraints_no_instance_type_meets(
        self, instance_manager, instance_types
    ):
        """A constraint some instance type satisfies is not the one to change."""
        lines = instance_manager.describe_unmet_constraints(
            instance_types, {"min_cpu": 4, "min_total_memory": 64}
        )
        # min_cpu is met by "large", so only the memory constraint is reported
        assert lines == ["min_total_memory: needs >= 64, closest available 32"]

    def test_reports_the_closest_value_available(self, instance_manager, instance_types):
        """The report says how close the best instance type came, in its own units."""
        lines = instance_manager.describe_unmet_constraints(instance_types, {"max_total_memory": 2})
        assert lines == ["max_total_memory: needs <= 2, closest available 4"]

    def test_reports_the_values_available_for_an_equality_constraint(
        self, instance_manager, instance_types
    ):
        """For architecture there is no 'closest', so the available values are listed."""
        lines = instance_manager.describe_unmet_constraints(
            instance_types, {"architecture": "ARM64"}
        )
        assert lines == ["architecture: needs ARM64, available: X86_64"]

    def test_reports_an_instance_type_name_filter_that_matches_nothing(
        self, instance_manager, instance_types
    ):
        """A name filter that excludes everything is itself a constraint to relax."""
        lines = instance_manager.describe_unmet_constraints(
            instance_types, {"instance_types": ["^n2-"]}
        )
        assert lines[0].startswith("instance_types: needs ^n2-, available: ")

    def test_no_report_when_every_constraint_is_met_by_something(
        self, instance_manager, instance_types
    ):
        """Constraints that conflict only in combination leave nothing to single out."""
        lines = instance_manager.describe_unmet_constraints(
            instance_types, {"min_cpu": 8, "max_total_memory": 4}
        )
        assert lines == []


class TestSpotConstraint:
    """Validates that spot support is only required by a run that asks for spot."""

    @pytest.fixture
    def instance_manager(self) -> InstanceManager:
        """A concrete instance manager; only the base class methods are exercised."""
        return _concrete_instance_manager()

    @pytest.fixture
    def on_demand_only(self) -> dict:
        """An instance type the provider does not offer as spot capacity."""
        return {
            "name": "m5.large",
            "vcpu": 2,
            "mem_gb": 8,
            "local_ssd_gb": 0,
            "architecture": "X86_64",
            "supports_spot": False,
        }

    def test_on_demand_run_accepts_a_type_without_spot(self, instance_manager, on_demand_only):
        """use_spot=False must not throw away instance types that never offer spot.

        AWS reports which usage classes an instance type supports, so requiring spot
        support for a run that will never buy spot capacity excludes instance types that
        would do the job perfectly well.
        """
        assert instance_manager._instance_matches_constraints(on_demand_only, {"use_spot": False})

    def test_spot_run_still_requires_spot(self, instance_manager, on_demand_only):
        """A run that asks for spot instances can only use types that offer them."""
        assert not instance_manager._instance_matches_constraints(
            on_demand_only, {"use_spot": True}
        )

    def test_unmet_spot_constraint_is_reported(self, instance_manager, on_demand_only):
        """A spot run with nothing spot-capable to run on is told that's the problem."""
        lines = instance_manager.describe_unmet_constraints([on_demand_only], {"use_spot": True})
        assert lines == [
            "use_spot: needs an instance type that supports spot, available: not supported"
        ]


class TestDescribeConstraintRelaxations:
    """Validates the advice given when the constraints conflict with each other."""

    @pytest.fixture
    def instance_manager(self) -> InstanceManager:
        """A concrete instance manager; only the base class methods are exercised."""
        return _concrete_instance_manager()

    @pytest.fixture
    def instance_types(self) -> list[dict]:
        """Instance types with opposite strengths: one big, one small, one in between."""
        return [
            {
                "name": "small",
                "vcpu": 2,
                "mem_gb": 4,
                "local_ssd_gb": 0,
                "architecture": "X86_64",
                "supports_spot": True,
            },
            {
                "name": "large",
                "vcpu": 32,
                "mem_gb": 128,
                "local_ssd_gb": 0,
                "architecture": "X86_64",
                "supports_spot": True,
            },
        ]

    def test_nothing_to_relax_when_something_matches(self, instance_manager, instance_types):
        """Advice is only given when the configuration really does select nothing."""
        assert (
            instance_manager.describe_constraint_relaxations(instance_types, {"min_cpu": 2}) == []
        )

    def test_names_the_single_constraint_and_the_value_it_must_reach(
        self, instance_manager, instance_types
    ):
        """One constraint too tight is reported with the value that would let a type in."""
        lines = instance_manager.describe_constraint_relaxations(instance_types, {"min_cpu": 64})
        assert lines == [
            "min_cpu would have to come down from 64 to 32, and 1 instance type(s) would match"
        ]

    def test_reports_each_way_out_when_types_fail_different_constraints(
        self, instance_manager, instance_types
    ):
        """Constraints that are only satisfiable apart give one alternative each.

        Each of these is met by one of the two instance types and neither type meets both,
        which is exactly the case where "the constraints conflict" helps nobody.
        """
        lines = instance_manager.describe_constraint_relaxations(
            instance_types, {"min_cpu": 32, "max_total_memory": 8}
        )
        assert sorted(lines) == [
            "max_total_memory would have to go up from 8 to 128, and 1 instance type(s) would match",
            "min_cpu would have to come down from 32 to 2, and 1 instance type(s) would match",
        ]

    def test_reports_constraints_that_have_to_be_relaxed_together(
        self, instance_manager, instance_types
    ):
        """When the closest type falls short on two counts, both are named together."""
        lines = instance_manager.describe_constraint_relaxations(
            instance_types, {"min_cpu": 64, "min_total_memory": 256}
        )
        assert lines == [
            "min_cpu would have to come down from 64 to 32 and min_total_memory would have to "
            "come down from 256 to 128, and 1 instance type(s) would match"
        ]

    def test_puts_the_most_useful_relaxation_first(self, instance_manager, instance_types):
        """The alternative that admits the most instance types is reported first."""
        instance_types.append(dict(instance_types[1], name="large-2"))
        instance_types.append(dict(instance_types[0], name="arm", architecture="ARM64"))

        lines = instance_manager.describe_constraint_relaxations(
            instance_types, {"architecture": "ARM64", "min_cpu": 32}
        )

        # Two x86 types fail only the architecture; one ARM type fails only min_cpu
        assert "architecture" in lines[0]
        assert "2 instance type(s)" in lines[0]
        assert "min_cpu" in lines[1]

    def test_orders_alternatives_by_the_types_they_admit(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """Alternatives are ordered by how many types they admit, not how many fail them.

        Three types fail only min_cpu, but relaxing it to the nearest one's 16 CPUs admits
        that one alone; the two ARM types that fail only the architecture are both admitted.
        """
        x86 = [
            dict(instance_types[0], name=f"x86-{vcpu}-{index}", vcpu=vcpu)
            for index, vcpu in enumerate([16, 2, 2])
        ]
        arm = [
            dict(instance_types[1], name=f"arm-{vcpu}", vcpu=vcpu, architecture="ARM64")
            for vcpu in [32, 64]
        ]
        lines = instance_manager.describe_constraint_relaxations(
            x86 + arm, {"architecture": "X86_64", "min_cpu": 32}
        )
        assert lines == [
            "architecture would have to accept ARM64, and 2 instance type(s) would match",
            "min_cpu would have to come down from 32 to 16, and 1 instance type(s) would match",
        ]

    def test_instance_types_relaxation_counts_every_type_the_pattern_matches(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """A quoted name becomes one more pattern, which matches as the constraint does."""
        n2 = [dict(instance_types[0], name=name) for name in ["n2-standard-4", "n2-standard-48"]]
        lines = instance_manager.describe_constraint_relaxations(n2, {"instance_types": ["^c4-"]})
        assert lines == [
            "instance_types would have to accept n2-standard-4, and 2 instance type(s) would match"
        ]

    def test_counts_types_against_every_constraint_once_relaxed(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """A relaxation is counted against every constraint, not only those it relaxes.

        With CPU wasting allowed, lowering min_memory_per_task to 8 GB fits two tasks on
        each 16-GB ARM type, which then breaks max_tasks_per_instance, so only the 8-GB
        type is admitted and the architecture alternative, which admits two, comes first.
        """
        base = instance_types[0]
        x86 = [
            dict(base, name=f"x86-{vcpu}-{index}", vcpu=vcpu, mem_gb=32)
            for vcpu in [2, 1]
            for index in range(2)
        ]
        arm = [
            dict(base, name=f"arm-{index}", vcpu=2, mem_gb=mem_gb, architecture="ARM64")
            for index, mem_gb in enumerate([8, 16, 16])
        ]
        constraints = {
            "architecture": "ARM64",
            "min_cpu": 8,
            "min_memory_per_task": 32,
            "max_tasks_per_instance": 1,
            "cpus_per_task": 1,
            "allow_cpu_wasting": True,
        }
        lines = instance_manager.describe_constraint_relaxations(x86 + arm, constraints)
        assert lines == [
            "architecture would have to accept X86_64 and min_cpu would have to come down "
            "from 8 to 2, and 2 instance type(s) would match",
            "min_cpu would have to come down from 8 to 2 and min_memory_per_task would have "
            "to come down from 32 to 8, and 1 instance type(s) would match",
        ]

    def test_use_spot_relaxation_counts_types_without_spot(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """Relaxing use_spot means running on demand, which every type allows."""
        no_spot = [dict(info, supports_spot=False) for info in instance_types]
        lines = instance_manager.describe_constraint_relaxations(no_spot, {"use_spot": True})
        assert lines == [
            "use_spot would have to accept not supported, and 2 instance type(s) would match"
        ]

    def test_equality_constraints_say_what_is_available(self, instance_manager, instance_types):
        """There is no "closer" architecture, so the report says what there is instead."""
        lines = instance_manager.describe_constraint_relaxations(
            instance_types, {"architecture": "ARM64"}
        )
        assert lines == [
            "architecture would have to accept X86_64, and 2 instance type(s) would match"
        ]


class TestExplainInstanceTypeSelection:
    """Validates the per-type and boot disk explanations of what the constraints rule out."""

    @pytest.fixture
    def instance_manager(self) -> InstanceManager:
        """A concrete instance manager; only the base class methods are exercised."""
        return _concrete_instance_manager()

    @pytest.fixture
    def instance_types(self) -> list[dict[str, Any]]:
        """Two GCP-style instance types with different boot disk support."""
        return [
            {
                "name": "n2-standard-4",
                "vcpu": 4,
                "mem_gb": 16,
                "local_ssd_gb": 0,
                "architecture": "X86_64",
                "supports_spot": True,
                "supported_boot_disk_types": ["pd-standard", "pd-balanced"],
            },
            {
                "name": "c4-standard-4",
                "vcpu": 4,
                "mem_gb": 15,
                "local_ssd_gb": 0,
                "architecture": "X86_64",
                "supports_spot": True,
                "supported_boot_disk_types": ["hd-balanced"],
            },
        ]

    def test_boot_disk_types_rule_out_types_that_support_none_of_them(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """An instance type that can't use any configured boot disk type can't be started."""
        n2, c4 = instance_types
        constraints = {"boot_disk_types": ["pd-balanced"]}
        assert instance_manager._instance_matches_constraints(n2, constraints)
        assert not instance_manager._instance_matches_constraints(c4, constraints)

    def test_boot_disk_types_only_apply_when_the_provider_says_what_is_supported(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """A provider that doesn't report boot disk support isn't filtered on it."""
        n2 = dict(instance_types[0])
        del n2["supported_boot_disk_types"]
        assert instance_manager._instance_matches_constraints(
            n2, {"boot_disk_types": ["hd-balanced"]}
        )

    def test_unmet_boot_disk_types_are_reported(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """Boot disk types that no instance type supports are named, with what is supported."""
        lines = instance_manager.describe_unmet_constraints(
            instance_types, {"boot_disk_types": "pd-extreme"}
        )
        assert lines == [
            "boot_disk_types: needs pd-extreme, available: hd-balanced, pd-standard, pd-balanced"
        ]

    def test_describe_rejected_instance_types_names_each_failed_constraint(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """Each rejected type gets one line naming every constraint it fails."""
        lines = instance_manager.describe_rejected_instance_types(
            instance_types,
            {"boot_disk_types": ["pd-balanced"], "min_total_memory": 16, "max_cpu": 8},
        )
        assert lines == [
            "c4-standard-4: min_total_memory needs >= 16, has 15; "
            "boot_disk_types needs pd-balanced, has hd-balanced"
        ]

    def test_describe_rejected_instance_types_is_empty_when_all_match(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """Nothing is listed when nothing is ruled out."""
        assert instance_manager.describe_rejected_instance_types(instance_types, {}) == []

    @pytest.mark.asyncio
    async def test_explain_no_instance_types_returns_the_explanation(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """The explanation names the constraint no type meets and what would allow one."""
        instance_manager.get_available_instance_types = AsyncMock(  # type: ignore[method-assign]
            return_value={info["name"]: info for info in instance_types}
        )

        lines = await instance_manager.explain_no_instance_types({"min_cpu": 8})

        assert lines[0] == (
            "No instance type meets the requirements. Of the 2 instance types offered here:"
        )
        assert "    min_cpu: needs >= 8, closest available 4" in lines
        assert any("min_cpu would have to come down from 8 to 4" in line for line in lines)

    @pytest.mark.asyncio
    async def test_report_no_instance_types_logs_the_explanation_and_each_type(
        self,
        instance_manager: InstanceManager,
        instance_types: list[dict[str, Any]],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A run that can't choose a type logs the summary and each type's reasons as errors.

        The run is where the answer is needed, so the per-type reasons are not held back
        for -vv.
        """
        instance_manager.get_available_instance_types = AsyncMock(  # type: ignore[method-assign]
            return_value={info["name"]: info for info in instance_types}
        )

        with caplog.at_level(logging.WARNING):
            await instance_manager._report_no_instance_types({"min_cpu": 8})

        errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
        assert errors[0].startswith("No instance type meets the requirements")
        assert "    c4-standard-4: min_cpu needs >= 8, has 4" in errors
        assert "    n2-standard-4: min_cpu needs >= 8, has 4" in errors

    def test_rejected_types_nearest_to_qualifying_come_first(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """Types that fail fewer constraints are listed first, whatever their names."""
        lines = instance_manager.describe_rejected_instance_types(
            instance_types, {"min_cpu": 8, "min_total_memory": 16}
        )
        # c4 fails both, n2 only min_cpu, so n2 comes first despite its name
        assert [line.split(":")[0] for line in lines] == ["n2-standard-4", "c4-standard-4"]

    def test_unknown_boot_disk_support_counts_as_meeting_the_constraint(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """A type that doesn't report disk support isn't counted against boot_disk_types.

        Otherwise a summary over many types could say no type meets boot_disk_types when
        one of them, whose support isn't known, was only ruled out by something else.
        """
        unknown = dict(instance_types[0], name="unknown-disks", vcpu=2)
        del unknown["supported_boot_disk_types"]
        c4 = instance_types[1]
        lines = instance_manager.describe_unmet_constraints(
            [unknown, c4], {"boot_disk_types": ["pd-balanced"], "min_cpu": 4}
        )
        assert lines == []

    def test_boot_disk_relaxation_counts_types_supporting_any_quoted_type(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """Accepting the quoted boot disk types lets in every type that supports one of them."""
        both = dict(
            instance_types[1],
            name="c4-mixed",
            supported_boot_disk_types=["pd-balanced", "hd-balanced"],
        )
        lines = instance_manager.describe_constraint_relaxations(
            [*instance_types, both], {"boot_disk_types": ["pd-extreme"]}
        )
        # n2 and c4-mixed support pd-balanced; c4 supports only hd-balanced
        assert lines == [
            "boot_disk_types would have to accept pd-standard, pd-balanced, and 2 instance "
            "type(s) would match"
        ]

    def test_architecture_relaxation_counts_only_the_quoted_architecture(
        self, instance_manager: InstanceManager, instance_types: list[dict[str, Any]]
    ) -> None:
        """A single quoted value lets in only the types that have exactly that value."""
        arm = dict(instance_types[0], name="arm-4", architecture="ARM64")
        lines = instance_manager.describe_constraint_relaxations(
            [instance_types[0], arm], {"architecture": "RISCV"}
        )
        assert lines == [
            "architecture would have to accept X86_64, and 1 instance type(s) would match"
        ]


@pytest.mark.asyncio
async def test_aws_available_instance_types_without_constraints() -> None:
    """The AWS catalogue can be listed with no constraints, as the no-match explanation does."""
    page = {
        "InstanceTypes": [
            {
                "InstanceType": "m8g.large",
                "BareMetal": False,
                "SupportedUsageClasses": ["on-demand", "spot"],
                "VCpuInfo": {"DefaultVCpus": 2},
                "ProcessorInfo": {"SupportedArchitectures": ["arm64"]},
                "MemoryInfo": {"SizeInMiB": 8192},
            }
        ]
    }
    ec2 = MagicMock()
    ec2.get_paginator.return_value.paginate.return_value = [page]
    with patch("cloud_tasks.instance_manager.aws.boto3.client", return_value=ec2):
        manager = AWSEC2InstanceManager(AWSConfig(region="us-west-2"))
        instance_types = await manager.get_available_instance_types()

    assert list(instance_types) == ["m8g.large"]
    m8g = instance_types["m8g.large"]
    # min_cpu_rank and max_cpu_rank read cpu_rank, which is the performance rank
    assert m8g["cpu_rank"] == m8g["performance_rank"]
    rank = m8g["cpu_rank"]
    assert manager.describe_constraint_relaxations([m8g], {"min_cpu_rank": rank + 1}) == [
        f"min_cpu_rank would have to come down from {rank + 1} to {rank}, and 1 instance "
        "type(s) would match"
    ]


class TestZoneSelection:
    """Validates how the permitted zones are recorded and rotated through."""

    @pytest.fixture
    def instance_manager(self) -> InstanceManager:
        """Create a concrete instance manager for testing."""
        return _concrete_instance_manager()

    def test_no_zone_configured_is_an_empty_list(self):
        """Nothing configured means nothing is ruled out, not one nameless zone."""
        assert InstanceManager.normalize_zones(None) == []

    def test_one_zone_becomes_a_list_of_one(self):
        """A config that names a single zone as a string still works."""
        assert InstanceManager.normalize_zones("us-central1-a") == ["us-central1-a"]

    def test_several_zones_keep_their_order_without_repeats(self):
        """The configured order is the preference order, and saying one twice changes nothing."""
        zones = ["us-central1-c", "us-central1-a", "us-central1-c"]
        assert InstanceManager.normalize_zones(zones) == ["us-central1-c", "us-central1-a"]

    def test_zones_configured_on_the_provider_are_picked_up(self):
        """The manager takes its permitted zones from the config it was built with."""
        manager = _concrete_instance_manager(zone=["us-central1-a", "us-central1-b"])

        assert manager._zones == ["us-central1-a", "us-central1-b"]

    def test_a_failed_zone_is_skipped_while_others_are_untried(self, instance_manager):
        """A zone that just refused an instance is the worst place to send the next one."""
        instance_manager.record_zone_failure("us-central1-a")

        assert instance_manager.zones_to_try(["us-central1-a", "us-central1-b"]) == [
            "us-central1-b"
        ]

    def test_all_zones_come_back_once_every_one_has_failed(self, instance_manager):
        """With nothing left to prefer, the record is forgotten and they are all tried again."""
        zones = ["us-central1-a", "us-central1-b"]
        for zone in zones:
            instance_manager.record_zone_failure(zone)

        assert instance_manager.zones_to_try(zones) == zones
        # The record really is cleared, not just ignored for this one call
        assert instance_manager._failed_zones == set()

    def test_a_zone_that_works_again_is_forgiven(self, instance_manager):
        """Capacity comes back, and a zone that has just created an instance is fine again."""
        instance_manager.record_zone_failure("us-central1-a")
        instance_manager.record_zone_success("us-central1-a")

        assert instance_manager.zones_to_try(["us-central1-a", "us-central1-b"]) == [
            "us-central1-a",
            "us-central1-b",
        ]

    def test_failures_in_zones_that_are_no_longer_permitted_dont_force_a_reset(
        self, instance_manager
    ):
        """A zone dropped from the config has no say in whether the others are exhausted."""
        instance_manager.record_zone_failure("us-central1-a")

        assert instance_manager.zones_to_try(["us-central1-b"]) == ["us-central1-b"]
        assert instance_manager._failed_zones == {"us-central1-a"}


class TestTasksPerInstance:
    """Validates the capacity figure the table reports and the selection is ranked by."""

    @pytest.fixture
    def instance_manager(self) -> InstanceManager:
        """Create a concrete instance manager for testing."""
        return _concrete_instance_manager()

    def test_vcpus_divided_by_cpus_per_task(self, instance_manager):
        """With no memory floor, capacity is just how many tasks the vCPUs divide into."""
        assert instance_manager.tasks_per_instance({"vcpu": 32, "mem_gb": 128}, {}) == 32
        assert (
            instance_manager.tasks_per_instance({"vcpu": 32, "mem_gb": 128}, {"cpus_per_task": 4})
            == 8
        )

    def test_leftover_vcpus_do_not_make_a_task(self, instance_manager):
        """Three vCPUs left over from a task that needs four run nothing."""
        assert (
            instance_manager.tasks_per_instance({"vcpu": 31, "mem_gb": 128}, {"cpus_per_task": 4})
            == 7
        )

    def test_max_tasks_per_instance_caps_it(self, instance_manager):
        """Tasks above the cap aren't run, however many vCPUs there are."""
        assert (
            instance_manager.tasks_per_instance(
                {"vcpu": 32, "mem_gb": 128}, {"cpus_per_task": 1, "max_tasks_per_instance": 3}
            )
            == 3
        )

    def test_min_tasks_per_instance_does_not_inflate_it(self, instance_manager):
        """A machine that can only run two tasks runs two, whatever the config demands."""
        assert (
            instance_manager.tasks_per_instance(
                {"vcpu": 4, "mem_gb": 16}, {"cpus_per_task": 2, "min_tasks_per_instance": 8}
            )
            == 2
        )

    def test_a_memory_floor_costs_vcpus(self, instance_manager):
        """Wasting vCPUs to give each task its memory means fewer tasks fit."""
        constraints = {
            "cpus_per_task": 1,
            "min_memory_per_task": 16,
            "allow_cpu_wasting": True,
        }
        # 1 GB per vCPU, so a 16 GB task needs 16 of them
        assert instance_manager.tasks_per_instance({"vcpu": 32, "mem_gb": 32}, constraints) == 2

    def test_no_vcpus_means_no_tasks(self, instance_manager):
        """An instance type the provider gave us nothing about carries nothing."""
        assert instance_manager.tasks_per_instance({}, {}) == 0


class TestPricePerTask:
    """Validates ranking instance types by what the work costs rather than what a vCPU costs."""

    @pytest.fixture
    def instance_manager(self) -> InstanceManager:
        """Create a concrete instance manager for testing."""
        return _concrete_instance_manager()

    def test_price_divided_by_the_tasks_that_fit(self, instance_manager):
        """The whole instance price, including memory and disk, spread over its tasks."""
        price_info = {"vcpu": 32, "mem_gb": 128, "total_price": 0.64}
        assert instance_manager.price_per_task(price_info, {"cpus_per_task": 4}) == pytest.approx(
            0.08
        )

    def test_a_type_that_cannot_run_a_task_sorts_last(self, instance_manager):
        """Infinity rather than a division error, so it goes behind everything usable."""
        price_info = {"vcpu": 2, "mem_gb": 8, "total_price": 0.10}
        assert instance_manager.price_per_task(price_info, {"cpus_per_task": 4}) == float("inf")

    def test_cheap_vcpus_can_be_the_expensive_way_to_run_a_task(self, instance_manager):
        """The type with the cheapest vCPUs is the one a memory floor wastes the most of.

        Both machines have 32 vCPUs, and the high-CPU one is cheaper outright and cheaper
        per vCPU. But a 16 GB task needs 16 of its 1 GB-per-vCPU cores and only 2 of the
        high-memory machine's, so it runs 2 tasks against 16 and costs far more per task.
        """
        constraints = {
            "cpus_per_task": 1,
            "min_memory_per_task": 16,
            "allow_cpu_wasting": True,
        }
        highcpu = {"vcpu": 32, "mem_gb": 32, "total_price": 0.69}
        highmem = {"vcpu": 32, "mem_gb": 256, "total_price": 1.55}

        assert instance_manager.tasks_per_instance(highcpu, constraints) == 2
        assert instance_manager.tasks_per_instance(highmem, constraints) == 16

        # The high-CPU machine wins on both of the figures the old ranking used
        assert highcpu["total_price"] < highmem["total_price"]
        assert highcpu["total_price"] / highcpu["vcpu"] < highmem["total_price"] / highmem["vcpu"]
        # ... and loses badly on the one that decides what the job costs
        assert instance_manager.price_per_task(highcpu, constraints) == pytest.approx(0.345)
        assert instance_manager.price_per_task(highmem, constraints) == pytest.approx(0.096875)

    def test_doubling_the_vcpus_a_task_needs_doubles_what_it_costs(
        self, instance_manager: InstanceManager
    ) -> None:
        """Two machines at the same price, one of which has to spend two vCPUs on a task.

        Both cost the same and have the same vCPUs, so the old per-vCPU ranking called them
        equal. One has 2 GB per vCPU and so needs two of them to give a 4 GB task its
        memory; the other has 4 GB per vCPU and needs one. Half as many tasks for the same
        money is twice the price for each of them.
        """
        constraints = {"cpus_per_task": 1, "min_memory_per_task": 4, "allow_cpu_wasting": True}
        lean = {"vcpu": 8, "mem_gb": 16, "total_price": 0.80}
        ample = {"vcpu": 8, "mem_gb": 32, "total_price": 0.80}

        assert instance_manager.effective_cpus_per_task(lean, constraints) == 2
        assert instance_manager.effective_cpus_per_task(ample, constraints) == 1
        assert instance_manager.price_per_task(lean, constraints) == pytest.approx(
            2 * instance_manager.price_per_task(ample, constraints)
        )

    def test_ranking_is_unchanged_when_no_vcpus_are_wasted(self, instance_manager):
        """Where cpus_per_task divides the vCPUs evenly, this ranks exactly as before."""
        constraints = {"cpus_per_task": 2}
        types = [
            {"name": "a", "vcpu": 8, "mem_gb": 32, "total_price": 0.40},
            {"name": "b", "vcpu": 16, "mem_gb": 64, "total_price": 0.64},
            {"name": "c", "vcpu": 4, "mem_gb": 16, "total_price": 0.24},
        ]
        by_task = sorted(types, key=lambda t: instance_manager.price_per_task(t, constraints))
        by_vcpu = sorted(types, key=lambda t: t["total_price"] / t["vcpu"])
        assert [t["name"] for t in by_task] == [t["name"] for t in by_vcpu]


class TestTasksPerInstanceConstraints:
    """Validates that the task limits are tested against tasks, not against vCPUs."""

    @pytest.fixture
    def instance_manager(self) -> InstanceManager:
        """Create a concrete instance manager for testing.

        Returns:
            InstanceManager: A manager whose provider calls do nothing.
        """
        return _concrete_instance_manager()

    def test_spare_vcpus_do_not_disqualify_an_instance(self, instance_manager: InstanceManager):
        """An instance that runs exactly the allowed number of tasks qualifies.

        At 3 vCPUs a task with a limit of 2 tasks, an 8-vCPU machine runs exactly 2 and has
        2 vCPUs left over. Whether those are worth paying for is a question about price, and
        price is what chooses among the instance types that qualify.
        """
        instance_info = {
            "vcpu": 8,
            "mem_gb": 32,
            "local_ssd_gb": 0,
            "architecture": "X86_64",
            "supports_spot": True,
        }
        constraints = {"cpus_per_task": 3, "max_tasks_per_instance": 2}

        assert instance_manager._instance_matches_constraints(instance_info, constraints)
        assert instance_manager.tasks_per_instance(instance_info, constraints) == 2

    def test_an_instance_that_would_run_too_many_tasks_is_still_rejected(
        self, instance_manager: InstanceManager
    ):
        """The limit still does its job: 4 tasks fit where only 2 are allowed."""
        instance_info = {
            "vcpu": 12,
            "mem_gb": 48,
            "local_ssd_gb": 0,
            "architecture": "X86_64",
            "supports_spot": True,
        }
        constraints = {"cpus_per_task": 3, "max_tasks_per_instance": 2}

        assert not instance_manager._instance_matches_constraints(instance_info, constraints)

    def test_the_minimum_is_counted_in_tasks_too(self, instance_manager: InstanceManager):
        """An instance has to be able to run the minimum, and 2 tasks is not 3."""
        instance_info = {
            "vcpu": 8,
            "mem_gb": 32,
            "local_ssd_gb": 0,
            "architecture": "X86_64",
            "supports_spot": True,
        }

        assert instance_manager._instance_matches_constraints(
            instance_info, {"cpus_per_task": 3, "min_tasks_per_instance": 2}
        )
        assert not instance_manager._instance_matches_constraints(
            instance_info, {"cpus_per_task": 3, "min_tasks_per_instance": 3}
        )

    def test_the_report_names_tasks_rather_than_translating_to_vcpus(
        self, instance_manager: InstanceManager
    ):
        """A user who set a task limit should read about tasks when nothing matches."""
        instance_types = [
            {
                "name": "small",
                "vcpu": 4,
                "mem_gb": 16,
                "local_ssd_gb": 0,
                "architecture": "X86_64",
                "supports_spot": True,
            }
        ]

        lines = instance_manager.describe_unmet_constraints(
            instance_types, {"cpus_per_task": 1, "min_tasks_per_instance": 16}
        )

        assert any("min_tasks_per_instance" in line for line in lines)
        assert not any("vCPUs needed" in line for line in lines)


class TestBootDiskSizePerTask:
    """Validates that per-task boot disk is sized for the tasks that will actually run."""

    @pytest.fixture
    def instance_manager(self) -> InstanceManager:
        """Create a concrete instance manager for testing.

        Returns:
            InstanceManager: A manager whose provider calls do nothing.
        """
        return _concrete_instance_manager()

    def test_disk_follows_the_tasks_the_instance_will_run(
        self, instance_manager: InstanceManager
    ) -> None:
        """A task given extra vCPUs for its memory means fewer tasks, and so less disk.

        At 2 GB per vCPU a 4 GB task takes 2 vCPUs, so 8 vCPUs run 4 tasks and not 8. Disk
        bought for the 4 tasks that will not run is disk that will never be written to, and
        because the disk is part of what the instance costs it also makes the instance types
        that waste vCPUs look more expensive than they are.
        """
        instance_info = {"vcpu": 8, "mem_gb": 16}
        constraints = {
            "cpus_per_task": 1,
            "min_memory_per_task": 4,
            "allow_cpu_wasting": True,
            "boot_disk_per_task": 10,
        }

        assert instance_manager._get_boot_disk_size(instance_info, constraints) == 40

    def test_disk_is_sized_for_every_task_when_none_are_wasted(
        self, instance_manager: InstanceManager
    ) -> None:
        """An instance with the memory to run a task per vCPU gets the disk for them."""
        instance_info = {"vcpu": 8, "mem_gb": 64}
        constraints = {
            "cpus_per_task": 1,
            "min_memory_per_task": 4,
            "allow_cpu_wasting": True,
            "boot_disk_per_task": 10,
        }

        assert instance_manager._get_boot_disk_size(instance_info, constraints) == 80

    def test_a_task_limit_also_limits_the_disk(self, instance_manager: InstanceManager) -> None:
        """Tasks above max_tasks_per_instance don't run, so they don't need disk either."""
        instance_info = {"vcpu": 8, "mem_gb": 32}
        constraints = {
            "cpus_per_task": 1,
            "max_tasks_per_instance": 2,
            "boot_disk_per_task": 10,
        }

        assert instance_manager._get_boot_disk_size(instance_info, constraints) == 20

    def test_per_cpu_and_total_sizing_are_unaffected(
        self, instance_manager: InstanceManager
    ) -> None:
        """The per-vCPU and floor terms are about the instance, not about its tasks."""
        instance_info = {"vcpu": 8, "mem_gb": 16}
        constraints = {
            "cpus_per_task": 1,
            "min_memory_per_task": 4,
            "allow_cpu_wasting": True,
            "boot_disk_per_cpu": 10,
            "boot_disk_per_task": 10,
        }

        # 8 vCPUs at 10 GB each is more than the 4 tasks at 10 GB each
        assert instance_manager._get_boot_disk_size(instance_info, constraints) == 80
        assert instance_manager._get_boot_disk_size(instance_info, {}) == 10


class TestDescribeUnpricedInstanceTypes:
    """Validates the message for instance types that qualify but have no price."""

    def test_names_the_types_the_pricing_model_and_the_boot_disks(self) -> None:
        """The message says how many types qualified, a few of them, and what was asked for."""
        manager = _concrete_instance_manager()
        manager._region = "us-central1"
        types: dict[str, dict[str, Any]] = {f"c4-standard-{n}": {} for n in (2, 4, 8, 16, 32, 48)}

        message = manager._describe_unpriced_instance_types(
            types, {"use_spot": True, "boot_disk_types": "pd-balanced"}
        )

        assert message.startswith(
            "6 instance type(s) meet the requirements (c4-standard-16, c4-standard-2, "
            "c4-standard-32, c4-standard-4, c4-standard-48, and 1 more), but no spot price "
            "was found for any of them in region us-central1 with boot disk type(s) "
            "pd-balanced, so none can be chosen."
        )

    def test_on_demand_without_boot_disk_types(self) -> None:
        """Without boot disk types, the message doesn't mention them."""
        manager = _concrete_instance_manager()
        manager._region = "us-east-1"

        message = manager._describe_unpriced_instance_types({"m5.large": {}}, {})

        assert "(m5.large), but no on-demand price was found" in message
        assert "boot disk type(s)" not in message

    def test_names_the_boot_disk_type_aws_pricing_used(self) -> None:
        """For AWS the message names boot_disk_type, or the gp3 default, which pricing uses.

        AWS pricing ignores boot_disk_types, so naming it would describe a setting that
        had no effect.
        """
        from cloud_tasks.instance_manager.aws import AWSEC2InstanceManager

        manager = AWSEC2InstanceManager.__new__(AWSEC2InstanceManager)
        manager._region = "us-east-1"

        set_type = manager._describe_unpriced_instance_types(
            {"m5.large": {}}, {"boot_disk_type": "GP2", "boot_disk_types": ["io1"]}
        )
        default_type = manager._describe_unpriced_instance_types(
            {"m5.large": {}}, {"boot_disk_types": ["io1"]}
        )

        assert "in region us-east-1 with boot disk type(s) gp2," in set_type
        assert "in region us-east-1 with boot disk type(s) gp3," in default_type
