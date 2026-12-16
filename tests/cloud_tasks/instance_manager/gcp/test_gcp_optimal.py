"""Unit tests for the GCP Compute Engine instance manager."""

import copy
import logging
from typing import Any
from unittest.mock import MagicMock

import pytest

from cloud_tasks.instance_manager.gcp import GCPComputeInstanceManager
from cloud_tasks.instance_manager.instance_manager import NoInstanceTypeError

from .conftest import (
    LSSD_PREEMPTIBLE_PRICE,
    LSSD_PRICE,
    N1_2_CPU_PRICE,
    N1_2_RAM_PRICE,
    N1_4_CPU_PRICE,
    N1_4_RAM_PRICE,
    N2_CPU_PRICE,
    N2_PREEMPTIBLE_CPU_PRICE,
    N2_PREEMPTIBLE_RAM_PRICE,
    N2_RAM_PRICE,
    PD_BALANCED_PRICE,
    PD_STANDARD_PRICE,
    deepcopy_gcp_instance_manager,
)


@pytest.mark.asyncio
async def test_get_optimal_instance_type_basic(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
    mock_instance_types_n1_n2: dict[str, dict[str, Any]],
    cpu_pricing_n1_sku: MagicMock,
    ram_pricing_n1_sku: MagicMock,
    cpu_pricing_n2_sku: MagicMock,
    ram_pricing_n2_sku: MagicMock,
    local_ssd_pricing_n2_sku: MagicMock,
    boot_disk_pricing_default_skus: list[MagicMock],
) -> None:
    """Test getting optimal instance type with minimal constraints."""
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_instance_types_n1_n2 = copy.deepcopy(mock_instance_types_n1_n2)
    # Arrange
    constraints = {"boot_disk_types": ["pd-standard"]}

    # Set up pricing SKUs
    gcp_instance_manager_n1_n2._billing_compute_skus = [
        cpu_pricing_n1_sku,
        ram_pricing_n1_sku,
        cpu_pricing_n2_sku,
        ram_pricing_n2_sku,
        local_ssd_pricing_n2_sku,
    ] + boot_disk_pricing_default_skus

    # Act
    selected_price_info = await gcp_instance_manager_n1_n2.get_optimal_instance_type(constraints)

    # Assert
    # n1-standard-2 should be chosen as it's cheaper
    assert selected_price_info["name"] == "n1-standard-2"
    assert selected_price_info["zone"] == f"{gcp_instance_manager_n1_n2._region}-*"
    assert selected_price_info["total_price"] == pytest.approx(
        N1_2_CPU_PRICE * 2 + N1_2_RAM_PRICE * 7.5 + PD_STANDARD_PRICE * 10, rel=1e-6
    )


@pytest.mark.asyncio
async def test_get_optimal_instance_type_no_matches(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
    mock_instance_types_n1_n2: dict[str, dict[str, Any]],
    cpu_pricing_n1_sku: MagicMock,
    ram_pricing_n1_sku: MagicMock,
    cpu_pricing_n2_sku: MagicMock,
    ram_pricing_n2_sku: MagicMock,
    boot_disk_pricing_default_skus: list[MagicMock],
) -> None:
    """Test getting optimal instance type when no instances match constraints."""
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_instance_types_n1_n2 = copy.deepcopy(mock_instance_types_n1_n2)

    # Set up pricing SKUs
    gcp_instance_manager_n1_n2._billing_compute_skus = [
        cpu_pricing_n1_sku,
        ram_pricing_n1_sku,
        cpu_pricing_n2_sku,
        ram_pricing_n2_sku,
    ] + boot_disk_pricing_default_skus

    constraints = {
        "min_cpu": 8,  # Higher than any available instance
        "use_spot": False,
    }

    # Act & Assert
    with pytest.raises(NoInstanceTypeError, match="No instance type meets requirements"):
        await gcp_instance_manager_n1_n2.get_optimal_instance_type(constraints)


@pytest.mark.asyncio
async def test_get_optimal_instance_type_spot_instance(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
    mock_instance_types_n1_n2: dict[str, dict[str, Any]],
    cpu_pricing_n1_preemptible_sku: MagicMock,
    ram_pricing_n1_preemptible_sku: MagicMock,
    cpu_pricing_n2_preemptible_sku: MagicMock,
    ram_pricing_n2_preemptible_sku: MagicMock,
    local_ssd_pricing_n2_preemptible_sku: MagicMock,
    boot_disk_pricing_default_skus: list[MagicMock],
) -> None:
    """Test getting optimal instance type with spot instance requirement."""
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_instance_types_n1_n2 = copy.deepcopy(mock_instance_types_n1_n2)
    # Arrange
    constraints = {
        "boot_disk_types": ["pd-standard"],
        "use_spot": True,
    }

    gcp_instance_manager_n1_n2._billing_compute_skus = [
        cpu_pricing_n1_preemptible_sku,
        ram_pricing_n1_preemptible_sku,
        cpu_pricing_n2_preemptible_sku,
        ram_pricing_n2_preemptible_sku,
        local_ssd_pricing_n2_preemptible_sku,
    ] + boot_disk_pricing_default_skus

    # Act
    selected_price_info = await gcp_instance_manager_n1_n2.get_optimal_instance_type(constraints)

    # Assert
    print(f"Selected price info: {selected_price_info}")
    assert selected_price_info["name"] == "n2-standard-4-lssd"
    assert selected_price_info["zone"] == f"{gcp_instance_manager_n1_n2._region}-*"
    assert selected_price_info["total_price"] == pytest.approx(
        N2_PREEMPTIBLE_CPU_PRICE * 4
        + N2_PREEMPTIBLE_RAM_PRICE * 16
        + LSSD_PREEMPTIBLE_PRICE * GCPComputeInstanceManager._ONE_LOCAL_SSD_SIZE * 2
        + PD_STANDARD_PRICE * 10,
        rel=1e-6,
    )


@pytest.mark.asyncio
async def test_get_optimal_instance_type_with_memory_constraints(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
    mock_instance_types_n1_n2: dict[str, dict[str, Any]],
    cpu_pricing_n2_sku: MagicMock,
    ram_pricing_n2_sku: MagicMock,
    local_ssd_pricing_n2_sku: MagicMock,
    boot_disk_pricing_default_skus: list[MagicMock],
) -> None:
    """Test getting optimal instance type with memory constraints."""
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_instance_types_n1_n2 = copy.deepcopy(mock_instance_types_n1_n2)
    # Arrange
    constraints = {
        "min_total_memory": 10,  # Only n2-standard-4-lssd meets this
        "boot_disk_types": ["pd-balanced"],
        "use_spot": False,
    }

    gcp_instance_manager_n1_n2._billing_compute_skus = [
        cpu_pricing_n2_sku,
        ram_pricing_n2_sku,
        local_ssd_pricing_n2_sku,
    ] + boot_disk_pricing_default_skus

    # Act
    selected_price_info = await gcp_instance_manager_n1_n2.get_optimal_instance_type(constraints)

    # Assert
    assert selected_price_info["name"] == "n2-standard-4-lssd"
    assert selected_price_info["zone"] == f"{gcp_instance_manager_n1_n2._region}-*"
    assert selected_price_info["total_price"] == pytest.approx(
        N2_CPU_PRICE * 4
        + N2_RAM_PRICE * 16
        + LSSD_PRICE * GCPComputeInstanceManager._ONE_LOCAL_SSD_SIZE * 2
        + PD_BALANCED_PRICE * 10,
        rel=1e-6,
    )


@pytest.mark.asyncio
async def test_get_optimal_instance_type_with_local_ssd_constraint(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
    mock_instance_types_n1_n2: dict[str, dict[str, Any]],
    cpu_pricing_n2_sku: MagicMock,
    ram_pricing_n2_sku: MagicMock,
    local_ssd_pricing_n2_sku: MagicMock,
    boot_disk_pricing_default_skus: list[MagicMock],
) -> None:
    """Test getting optimal instance type with local SSD requirement."""
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_instance_types_n1_n2 = copy.deepcopy(mock_instance_types_n1_n2)
    # Arrange
    constraints = {
        "min_local_ssd": 500,  # Only n2-standard-4-lssd meets this
        "boot_disk_types": ["pd-balanced"],
        "use_spot": False,
    }

    gcp_instance_manager_n1_n2._billing_compute_skus = [
        cpu_pricing_n2_sku,
        ram_pricing_n2_sku,
        local_ssd_pricing_n2_sku,
    ] + boot_disk_pricing_default_skus

    # Act
    selected_price_info = await gcp_instance_manager_n1_n2.get_optimal_instance_type(constraints)

    # Assert
    assert selected_price_info["name"] == "n2-standard-4-lssd"
    assert selected_price_info["zone"] == f"{gcp_instance_manager_n1_n2._region}-*"
    assert selected_price_info["total_price"] == pytest.approx(
        N2_CPU_PRICE * 4
        + N2_RAM_PRICE * 16
        + LSSD_PRICE * GCPComputeInstanceManager._ONE_LOCAL_SSD_SIZE * 2
        + PD_BALANCED_PRICE * 10,
        rel=1e-6,
    )


@pytest.mark.asyncio
async def test_get_optimal_instance_type_prefer_more_cpus(
    gcp_instance_manager_n1_2_4: GCPComputeInstanceManager,
    mock_instance_types_n1_2_4: dict[str, dict[str, Any]],
    cpu_pricing_n1_sku: MagicMock,
    ram_pricing_n1_sku: MagicMock,
    boot_disk_pricing_default_skus: list[MagicMock],
) -> None:
    """Test that among equally priced instances, one with more CPUs is preferred."""
    gcp_instance_manager_n1_2_4 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_2_4)
    mock_instance_types_n1_2_4 = copy.deepcopy(mock_instance_types_n1_2_4)
    # Arrange
    constraints = {
        "boot_disk_types": ["pd-standard"],
        "use_spot": False,
    }

    gcp_instance_manager_n1_2_4._billing_compute_skus = [
        cpu_pricing_n1_sku,
        ram_pricing_n1_sku,
    ] + boot_disk_pricing_default_skus

    # Act
    selected_price_info = await gcp_instance_manager_n1_2_4.get_optimal_instance_type(constraints)

    # Assert
    # n1-standard-4 should be chosen because it has more CPUs (4 vs 2)
    # even though it has the same price
    assert selected_price_info["name"] == "n1-standard-4"
    assert selected_price_info["zone"] == f"{gcp_instance_manager_n1_2_4._region}-*"
    assert selected_price_info["total_price"] == pytest.approx(
        N1_4_CPU_PRICE * 4 + N1_4_RAM_PRICE * 15 + PD_STANDARD_PRICE * 10, rel=1e-6
    )


@pytest.mark.asyncio
async def test_get_optimal_instance_type_no_pricing_data(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
    mocker,
) -> None:
    """Test get_optimal_instance_type raises ValueError if no pricing data is found for any instance types (line 705)."""
    # Arrange: available instance types, but get_instance_pricing returns empty dict
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    constraints = {
        "use_spot": False,
    }
    mocker.patch.object(gcp_instance_manager_n1_n2, "get_instance_pricing", return_value={})
    # Act & Assert
    with pytest.raises(NoInstanceTypeError, match="no on-demand price was found for any of them"):
        await gcp_instance_manager_n1_n2.get_optimal_instance_type(constraints)


@pytest.mark.asyncio
async def test_get_optimal_instance_type_logs_sorted_instances(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
    cpu_pricing_n1_sku: MagicMock,
    ram_pricing_n1_sku: MagicMock,
    cpu_pricing_n2_sku: MagicMock,
    ram_pricing_n2_sku: MagicMock,
    local_ssd_pricing_n2_sku: MagicMock,
    boot_disk_pricing_default_skus: list[MagicMock],
    caplog,
) -> None:
    """Test get_optimal_instance_type logs sorted instance types by price (line 712)."""
    # Arrange: Use two instance types with different prices
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    constraints = {
        "boot_disk_types": ["pd-standard", "pd-balanced"],
        "use_spot": False,
    }

    gcp_instance_manager_n1_n2._billing_compute_skus = [
        cpu_pricing_n1_sku,
        ram_pricing_n1_sku,
        cpu_pricing_n2_sku,
        ram_pricing_n2_sku,
        local_ssd_pricing_n2_sku,
    ] + boot_disk_pricing_default_skus

    with caplog.at_level("DEBUG"):
        await gcp_instance_manager_n1_n2.get_optimal_instance_type(constraints)
    # Assert: log should contain the sorted instance types by price
    assert any(
        "Instance types sorted by price (cheapest and most tasks first):" in record.message
        for record in caplog.records
    )
    # Also check that the log contains the expected instance type names
    assert any(
        "[  1] n1-standard-2        (pd-standard )" in record.message for record in caplog.records
    )
    assert any(
        "[  2] n1-standard-2        (pd-balanced )" in record.message for record in caplog.records
    )
    assert any(
        "[  3] n2-standard-4-lssd   (pd-standard )" in record.message for record in caplog.records
    )
    assert any(
        "[  4] n2-standard-4-lssd   (pd-balanced )" in record.message for record in caplog.records
    )


@pytest.mark.asyncio
async def test_get_optimal_instance_type_partial_pricing(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
    mock_instance_types_n1_n2: dict[str, dict[str, Any]],
    cpu_pricing_n2_sku: MagicMock,
    ram_pricing_n2_sku: MagicMock,
    local_ssd_pricing_n2_sku: MagicMock,
    boot_disk_pricing_default_skus: list[MagicMock],
) -> None:
    """Test get_optimal_instance_type returns the valid instance if only one has pricing."""
    # Arrange: two instance types, one with valid pricing, one with None
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_instance_types_n1_n2 = copy.deepcopy(mock_instance_types_n1_n2)
    constraints = {
        "boot_disk_types": ["pd-balanced"],
        "use_spot": False,
    }

    gcp_instance_manager_n1_n2._billing_compute_skus = [
        cpu_pricing_n2_sku,
        ram_pricing_n2_sku,
        local_ssd_pricing_n2_sku,
    ] + boot_disk_pricing_default_skus

    # Act
    selected_price_info = await gcp_instance_manager_n1_n2.get_optimal_instance_type(constraints)
    # Assert: should not raise, should return the valid instance
    assert isinstance(selected_price_info, dict)
    assert selected_price_info["name"] == "n2-standard-4-lssd"


@pytest.mark.asyncio
async def test_get_optimal_instance_type_all_missing_pricing(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
    mock_instance_types_n1_n2: dict[str, dict[str, Any]],
    ram_pricing_n1_sku: MagicMock,
    ram_pricing_n2_sku: MagicMock,
    local_ssd_pricing_n2_sku: MagicMock,
    boot_disk_pricing_default_skus: list[MagicMock],
) -> None:
    """Test get_optimal_instance_type raises ValueError if all pricing data is missing."""
    # Arrange: two instance types, both with None pricing
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_instance_types_n1_n2 = copy.deepcopy(mock_instance_types_n1_n2)
    constraints = {
        "boot_disk_types": ["pd-balanced"],
        "use_spot": False,
    }

    gcp_instance_manager_n1_n2._billing_compute_skus = [
        ram_pricing_n1_sku,
        ram_pricing_n2_sku,
        local_ssd_pricing_n2_sku,
    ] + boot_disk_pricing_default_skus

    # Act & Assert
    with pytest.raises(NoInstanceTypeError, match="no on-demand price was found for any of them"):
        await gcp_instance_manager_n1_n2.get_optimal_instance_type(constraints)


@pytest.mark.asyncio
async def test_get_optimal_instance_type_reports_the_constraints_that_excluded_everything(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
    mock_instance_types_n1_n2: dict[str, dict[str, Any]],
    caplog,
) -> None:
    """Being left with nothing says which constraint to relax, not just that nothing fits."""
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)

    constraints = {
        # No instance type in the fixture has this many vCPUs, and none is ARM
        "min_cpu": 64,
        "architecture": "ARM64",
        # This one every instance type satisfies, so it must not be reported
        "min_total_memory": 1,
        "use_spot": False,
    }

    with caplog.at_level(logging.ERROR, logger="cloud_tasks.instance_manager.gcp"):
        with pytest.raises(NoInstanceTypeError, match="No instance type meets requirements"):
            await gcp_instance_manager_n1_n2.get_optimal_instance_type(constraints)

    reported = " ".join(" ".join(record.getMessage().split()) for record in caplog.records)
    assert "min_cpu: needs >= 64" in reported
    assert "architecture: needs ARM64" in reported
    assert "min_total_memory" not in reported


@pytest.mark.asyncio
async def test_get_optimal_instance_type_reports_conflicting_constraints(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
    mock_instance_types_n1_n2: dict[str, dict[str, Any]],
    caplog,
) -> None:
    """Constraints that only conflict in combination are called out as such."""
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)

    # Each of these is satisfied by some instance type, but not by the same one
    constraints = {"min_cpu": 4, "max_total_memory": 8, "use_spot": False}

    with caplog.at_level(logging.ERROR, logger="cloud_tasks.instance_manager.gcp"):
        with pytest.raises(NoInstanceTypeError, match="No instance type meets requirements"):
            await gcp_instance_manager_n1_n2.get_optimal_instance_type(constraints)

    # The report is wrapped for the log, so compare against it as one run of text
    reported = " ".join(" ".join(record.getMessage().split()) for record in caplog.records)
    assert "no single instance type meets all of them" in reported
    # Saying that they conflict is no help on its own; it has to say what to change
    assert "would have to" in reported
    assert "instance type(s) would match" in reported


def _priced(name: str, vcpu: int, mem_gb: float, total_price: float) -> dict[str, Any]:
    """Build the pricing entry get_optimal_instance_type ranks instance types from.

    Parameters:
        name: Machine type name.
        vcpu: vCPU count.
        mem_gb: Memory in GB.
        total_price: Whole-instance price per hour.

    Returns:
        dict[str, Any]: A price_info dict carrying the attributes the ranking reads.
    """
    return {
        "name": name,
        "vcpu": vcpu,
        "mem_gb": mem_gb,
        "local_ssd_gb": 0,
        "total_price": total_price,
        "total_price_per_cpu": total_price / vcpu,
        "boot_disk_gb": 10,
        "boot_disk_type": "pd-balanced",
        "boot_disk_iops": None,
        "boot_disk_throughput": None,
        "available_boot_disk_types": ["pd-balanced"],
        "zone": "us-central1-*",
    }


@pytest.mark.asyncio
async def test_get_optimal_instance_type_ranks_by_the_cost_of_a_task(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mocker
) -> None:
    """The cheapest vCPUs are no bargain when a memory floor leaves most of them idle.

    Both types have 32 vCPUs and the high-CPU one is cheaper outright and per vCPU, but a
    16 GB task needs 16 of its cores and only 2 of the high-memory machine's, so it runs 2
    tasks where the other runs 16.
    """
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    constraints = {
        "boot_disk_types": ["pd-balanced"],
        "use_spot": False,
        "cpus_per_task": 1,
        "min_memory_per_task": 16,
        "allow_cpu_wasting": True,
    }
    highcpu = _priced("n2-highcpu-32", 32, 32, 0.69)
    highmem = _priced("n2-highmem-32", 32, 256, 1.55)
    mocker.patch.object(
        manager,
        "get_available_instance_types",
        return_value={"n2-highcpu-32": highcpu, "n2-highmem-32": highmem},
    )
    mocker.patch.object(
        manager,
        "get_instance_pricing",
        return_value={
            "n2-highcpu-32": {"us-central1-*": {"pd-balanced": highcpu}},
            "n2-highmem-32": {"us-central1-*": {"pd-balanced": highmem}},
        },
    )

    selected = await manager.get_optimal_instance_type(constraints)

    assert selected["name"] == "n2-highmem-32"


@pytest.mark.asyncio
async def test_get_optimal_instance_type_still_takes_the_cheaper_type_without_a_memory_floor(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mocker
) -> None:
    """With every vCPU usable, the cheapest vCPU is the cheapest task and nothing changes."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    constraints = {
        "boot_disk_types": ["pd-balanced"],
        "use_spot": False,
        "cpus_per_task": 1,
    }
    highcpu = _priced("n2-highcpu-32", 32, 32, 0.69)
    highmem = _priced("n2-highmem-32", 32, 256, 1.55)
    mocker.patch.object(
        manager,
        "get_available_instance_types",
        return_value={"n2-highcpu-32": highcpu, "n2-highmem-32": highmem},
    )
    mocker.patch.object(
        manager,
        "get_instance_pricing",
        return_value={
            "n2-highcpu-32": {"us-central1-*": {"pd-balanced": highcpu}},
            "n2-highmem-32": {"us-central1-*": {"pd-balanced": highmem}},
        },
    )

    selected = await manager.get_optimal_instance_type(constraints)

    assert selected["name"] == "n2-highcpu-32"
