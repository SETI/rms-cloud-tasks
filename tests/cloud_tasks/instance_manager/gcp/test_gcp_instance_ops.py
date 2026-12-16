"""Unit tests for the GCP Compute Engine instance manager."""

import asyncio
import copy
import time
import uuid as _uuid
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from google.api_core.exceptions import NotFound  # type: ignore[import-not-found, import-untyped]

from cloud_tasks.common.base import IncompleteInstanceListError
from cloud_tasks.instance_manager.gcp import GCPComputeInstanceManager

from .conftest import deepcopy_gcp_instance_manager


@pytest.mark.asyncio
async def test_start_instance_basic(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test starting a basic instance with minimal parameters."""
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    # Arrange
    instance_type = "n1-standard-2"
    boot_disk_type = "pd-balanced"
    startup_script = "#!/bin/bash\necho 'Hello World'"
    job_id = "test-job-123"
    use_spot = False
    image = "ubuntu-2404-lts"

    # Mock the UUID generation to have a predictable instance ID
    mock_uuid = _uuid.UUID("12345678-1234-5678-1234-567812345678")
    with patch("uuid.uuid4", return_value=mock_uuid):
        # Mock get_image_from_family to return a predictable image path
        with patch.object(
            gcp_instance_manager_n1_n2, "get_image_from_family", new=AsyncMock()
        ) as mock_get_image:
            mock_get_image.return_value = "https://compute.googleapis.com/compute/v1/projects/ubuntu-os-cloud/global/images/ubuntu-2404-lts"

            # Mock the insert operation and its result
            mock_operation = MagicMock()
            mock_operation.name = "mock-operation-name"
            mock_operation.error_code = None
            mock_operation.warnings = None
            mock_result = MagicMock()
            mock_operation.result.return_value = mock_result

            mock_compute_client = MagicMock()
            mock_compute_client.insert = MagicMock(return_value=mock_operation)

            with patch("google.cloud.compute_v1.InstancesClient", return_value=mock_compute_client):
                # Mock _wait_for_operation to return successfully
                with patch.object(
                    gcp_instance_manager_n1_n2, "_wait_for_operation", new=AsyncMock()
                ) as mock_wait:
                    mock_wait.return_value = mock_result

                    # Act
                    instance_id, zone = await gcp_instance_manager_n1_n2.start_instance(
                        instance_type=instance_type,
                        boot_disk_size=20,
                        boot_disk_type=boot_disk_type,
                        startup_script=startup_script,
                        job_id=job_id,
                        use_spot=use_spot,
                        image_uri=image,
                        zone=gcp_instance_manager_n1_n2._zones[0],
                    )

                    # Assert
                    assert instance_id.startswith(
                        f"{gcp_instance_manager_n1_n2._JOB_ID_TAG_PREFIX}{job_id}-"
                    )
                    assert zone == gcp_instance_manager_n1_n2._zones[0]

                    # Check that the compute client was called with the correct parameters
                    mock_compute_client.insert.assert_called_once()
                    call_args = mock_compute_client.insert.call_args
                    assert call_args[1]["project"] == gcp_instance_manager_n1_n2._project_id
                    assert call_args[1]["zone"] == gcp_instance_manager_n1_n2._zones[0]

                    # Check instance resource configuration
                    instance_config = call_args[1]["instance_resource"]
                    assert instance_config.name == instance_id
                    assert (
                        instance_config.machine_type
                        == f"zones/{gcp_instance_manager_n1_n2._zones[0]}/machineTypes/{instance_type}"
                    )

                    # Check metadata (startup script)
                    assert instance_config.metadata.items[0].key == "startup-script"
                    assert instance_config.metadata.items[0].value == startup_script

                    # Check scheduling (not preemptible)
                    assert not instance_config.scheduling.preemptible

                    # Verify tags for job identification
                    assert instance_config.tags.items == [
                        gcp_instance_manager_n1_n2._job_id_to_tag(job_id)
                    ]

                    # Verify wait_for_operation was called
                    mock_wait.assert_called_once()


@pytest.mark.asyncio
async def test_start_instance_spot(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test starting a spot instance."""
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    # Arrange
    instance_type = "n1-standard-2"
    boot_disk_type = "pd-balanced"
    startup_script = "#!/bin/bash\necho 'Hello World'"
    job_id = "test-job-123"
    use_spot = True
    image = "ubuntu-2404-lts"

    # Mock the UUID generation to have a predictable instance ID
    mock_uuid = _uuid.UUID("12345678-1234-5678-1234-567812345678")
    with patch("uuid.uuid4", return_value=mock_uuid):
        # Mock get_image_from_family to return a predictable image path
        with patch.object(
            gcp_instance_manager_n1_n2, "get_image_from_family", new=AsyncMock()
        ) as mock_get_image:
            mock_get_image.return_value = "https://compute.googleapis.com/compute/v1/projects/ubuntu-os-cloud/global/images/ubuntu-2404-lts"

            # Mock the insert operation and its result
            mock_operation = MagicMock()
            mock_operation.name = "mock-operation-name"
            mock_operation.error_code = None
            mock_operation.warnings = None
            mock_result = MagicMock()
            mock_operation.result.return_value = mock_result

            mock_compute_client = MagicMock()
            mock_compute_client.insert = MagicMock(return_value=mock_operation)
            gcp_instance_manager_n1_n2._get_compute_client = MagicMock(
                return_value=mock_compute_client
            )

            # Mock _wait_for_operation to return successfully
            with patch.object(
                gcp_instance_manager_n1_n2, "_wait_for_operation", new=AsyncMock()
            ) as mock_wait:
                mock_wait.return_value = mock_result

                # Act
                instance_id, zone = await gcp_instance_manager_n1_n2.start_instance(
                    instance_type=instance_type,
                    boot_disk_size=20,
                    boot_disk_type=boot_disk_type,
                    startup_script=startup_script,
                    job_id=job_id,
                    use_spot=use_spot,
                    image_uri=image,
                    zone=gcp_instance_manager_n1_n2._zones[0],
                )

                # Assert
                assert instance_id.startswith(
                    f"{gcp_instance_manager_n1_n2._JOB_ID_TAG_PREFIX}{job_id}-"
                )
                assert zone == gcp_instance_manager_n1_n2._zones[0]

                # Check that the compute client was called with the correct parameters
                mock_compute_client.insert.assert_called_once()
                call_args = mock_compute_client.insert.call_args

                # Check that spot scheduling was used
                instance_config = call_args[1]["instance_resource"]
                # A Spot VM, not a legacy preemptible VM, which GCP stops after 24 hours
                assert instance_config.scheduling.provisioning_model == "SPOT"
                assert instance_config.scheduling.instance_termination_action == "STOP"
                assert not instance_config.scheduling.preemptible
                assert instance_config.scheduling.automatic_restart is False
                assert instance_config.scheduling.on_host_maintenance == "TERMINATE"


@pytest.mark.asyncio
async def test_start_instance_with_service_account(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test starting an instance with a service account."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    instance_type = "n1-standard-2"
    boot_disk_type = "pd-balanced"
    startup_script = "#!/bin/bash\necho 'Hello World'"
    job_id = "test-job-123"
    use_spot = False
    image = "ubuntu-2404-lts"

    # Set a service account for the instance
    service_account = "test-service-account@test-project.iam.gserviceaccount.com"
    gcp_instance_manager_n1_n2._worker_service_account = service_account

    # Mock the UUID generation to have a predictable instance ID
    mock_uuid = _uuid.UUID("12345678-1234-5678-1234-567812345678")
    with patch("uuid.uuid4", return_value=mock_uuid):
        # Mock get_image_from_family to return a predictable image path
        with patch.object(
            gcp_instance_manager_n1_n2, "get_image_from_family", new=AsyncMock()
        ) as mock_get_image:
            mock_get_image.return_value = "https://compute.googleapis.com/compute/v1/projects/ubuntu-os-cloud/global/images/ubuntu-2404-lts"

            # Mock the insert operation and its result
            mock_operation = MagicMock()
            mock_operation.name = "mock-operation-name"
            mock_operation.error_code = None
            mock_operation.warnings = None
            mock_result = MagicMock()
            mock_operation.result.return_value = mock_result

            mock_compute_client = MagicMock()
            mock_compute_client.insert = MagicMock(return_value=mock_operation)
            gcp_instance_manager_n1_n2._get_compute_client = MagicMock(
                return_value=mock_compute_client
            )

            # Mock _wait_for_operation to return successfully
            with patch.object(
                gcp_instance_manager_n1_n2, "_wait_for_operation", new=AsyncMock()
            ) as mock_wait:
                mock_wait.return_value = mock_result

                # Act
                instance_id, zone = await gcp_instance_manager_n1_n2.start_instance(
                    instance_type=instance_type,
                    boot_disk_size=20,
                    boot_disk_type=boot_disk_type,
                    startup_script=startup_script,
                    job_id=job_id,
                    use_spot=use_spot,
                    image_uri=image,
                    zone=gcp_instance_manager_n1_n2._zones[0],
                )

                # Assert
                assert instance_id.startswith(
                    f"{gcp_instance_manager_n1_n2._JOB_ID_TAG_PREFIX}{job_id}-"
                )
                assert zone == gcp_instance_manager_n1_n2._zones[0]

                # Check that the service account was included in the instance configuration
                call_args = mock_compute_client.insert.call_args
                instance_config = call_args[1]["instance_resource"]

                assert len(instance_config.service_accounts) == 1
                assert instance_config.service_accounts[0].email == service_account
                assert instance_config.service_accounts[0].scopes == [
                    "https://www.googleapis.com/auth/cloud-platform"
                ]


@pytest.mark.asyncio
async def test_start_instance_with_custom_image_uri(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test starting an instance with a custom image URI."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    instance_type = "n1-standard-2"
    boot_disk_type = "pd-balanced"
    startup_script = "#!/bin/bash\necho 'Hello World'"
    job_id = "test-job-123"
    use_spot = False
    custom_image = "https://compute.googleapis.com/compute/v1/projects/my-project/global/images/my-custom-image"

    # Mock the UUID generation to have a predictable instance ID
    mock_uuid = _uuid.UUID("12345678-1234-5678-1234-567812345678")
    with patch("uuid.uuid4", return_value=mock_uuid):
        # Mock the insert operation and its result
        mock_operation = MagicMock()
        mock_operation.name = "mock-operation-name"
        mock_operation.error_code = None
        mock_operation.warnings = None
        mock_result = MagicMock()
        mock_operation.result.return_value = mock_result

        mock_compute_client = MagicMock()
        mock_compute_client.insert = MagicMock(return_value=mock_operation)
        gcp_instance_manager_n1_n2._get_compute_client = MagicMock(return_value=mock_compute_client)

        # Mock _wait_for_operation to return successfully
        with patch.object(
            gcp_instance_manager_n1_n2, "_wait_for_operation", new=AsyncMock()
        ) as mock_wait:
            mock_wait.return_value = mock_result

            # Act
            instance_id, zone = await gcp_instance_manager_n1_n2.start_instance(
                instance_type=instance_type,
                boot_disk_size=20,
                boot_disk_type=boot_disk_type,
                startup_script=startup_script,
                job_id=job_id,
                use_spot=use_spot,
                image_uri=custom_image,
                zone=gcp_instance_manager_n1_n2._zones[0],
            )

            # Assert
            assert instance_id.startswith(
                f"{gcp_instance_manager_n1_n2._JOB_ID_TAG_PREFIX}{job_id}-"
            )
            assert zone == gcp_instance_manager_n1_n2._zones[0]

            # Check that the image was set correctly in the instance configuration
            call_args = mock_compute_client.insert.call_args
            instance_config = call_args[1]["instance_resource"]

            assert instance_config.disks[0].initialize_params.source_image == custom_image
            # get_image_from_family should not have been called since we provided a full image URI


@pytest.mark.asyncio
async def test_start_instance_with_random_zone(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test starting an instance with a wildcard zone that needs to be randomly selected."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    instance_type = "n1-standard-2"
    boot_disk_type = "pd-balanced"
    startup_script = "#!/bin/bash\necho 'Hello World'"
    job_id = "test-job-123"
    use_spot = False
    image = "ubuntu-2404-lts"
    wildcard_zone = "us-central1-*"  # Wildcard zone

    # No zone is configured, so the whole region is fair game
    gcp_instance_manager_n1_n2._zones = []
    region_zones = ["us-central1-a", "us-central1-b", "us-central1-c"]
    with patch.object(
        gcp_instance_manager_n1_n2, "_list_region_zones", new=AsyncMock()
    ) as mock_list_region_zones:
        mock_list_region_zones.return_value = list(region_zones)

        # Mock the UUID generation to have a predictable instance ID
        mock_uuid = _uuid.UUID("12345678-1234-5678-1234-567812345678")
        with patch("uuid.uuid4", return_value=mock_uuid):
            # Mock get_image_from_family to return a predictable image path
            with patch.object(
                gcp_instance_manager_n1_n2, "get_image_from_family", new=AsyncMock()
            ) as mock_get_image:
                mock_get_image.return_value = "https://compute.googleapis.com/compute/v1/projects/ubuntu-os-cloud/global/images/ubuntu-2404-lts"

                # Mock the insert operation and its result
                mock_operation = MagicMock()
                mock_operation.name = "mock-operation-name"
                mock_operation.error_code = None
                mock_operation.warnings = None
                mock_result = MagicMock()
                mock_operation.result.return_value = mock_result

                mock_compute_client = MagicMock()
                mock_compute_client.insert = MagicMock(return_value=mock_operation)
                gcp_instance_manager_n1_n2._get_compute_client = MagicMock(
                    return_value=mock_compute_client
                )

                # Mock _wait_for_operation to return successfully
                with patch.object(
                    gcp_instance_manager_n1_n2, "_wait_for_operation", new=AsyncMock()
                ) as mock_wait:
                    mock_wait.return_value = mock_result

                    # Act
                    instance_id, zone = await gcp_instance_manager_n1_n2.start_instance(
                        instance_type=instance_type,
                        boot_disk_size=20,
                        boot_disk_type=boot_disk_type,
                        startup_script=startup_script,
                        job_id=job_id,
                        use_spot=use_spot,
                        image_uri=image,
                        zone=wildcard_zone,
                    )

                    # Assert
                    assert instance_id.startswith(
                        f"{gcp_instance_manager_n1_n2._JOB_ID_TAG_PREFIX}{job_id}-"
                    )
                    assert zone in region_zones

                    # Verify that the region's zones were listed to resolve the wildcard
                    mock_list_region_zones.assert_called_once_with("us-central1")

                    # Check that the resolved zone was used
                    call_args = mock_compute_client.insert.call_args
                    assert call_args[1]["zone"] == zone


@pytest.mark.asyncio
async def test_start_instance_error_handling(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test error handling when starting an instance fails."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    instance_type = "n1-standard-2"
    boot_disk_type = "pd-balanced"
    startup_script = "#!/bin/bash\necho 'Hello World'"
    job_id = "test-job-123"
    use_spot = False
    image = "ubuntu-2404-lts"

    # Mock the UUID generation to have a predictable instance ID
    mock_uuid = _uuid.UUID("12345678-1234-5678-1234-567812345678")
    with patch("uuid.uuid4", return_value=mock_uuid):
        # Mock get_image_from_family to return a predictable image path
        with patch.object(
            gcp_instance_manager_n1_n2, "get_image_from_family", new=AsyncMock()
        ) as mock_get_image:
            mock_get_image.return_value = "https://compute.googleapis.com/compute/v1/projects/ubuntu-os-cloud/global/images/ubuntu-2404-lts"

            # Mock the insert operation to raise an exception
            error_message = "Failed to create instance"
            mock_compute_client = MagicMock()
            mock_compute_client.insert = MagicMock(side_effect=RuntimeError(error_message))
            gcp_instance_manager_n1_n2._get_compute_client = MagicMock(
                return_value=mock_compute_client
            )

            # Act & Assert
            with pytest.raises(RuntimeError, match=error_message):
                await gcp_instance_manager_n1_n2.start_instance(
                    instance_type=instance_type,
                    boot_disk_size=20,
                    boot_disk_type=boot_disk_type,
                    startup_script=startup_script,
                    job_id=job_id,
                    use_spot=use_spot,
                    image_uri=image,
                    zone=gcp_instance_manager_n1_n2._zones[0],
                )


@pytest.mark.asyncio
async def test_terminate_instance_basic(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test terminating an instance with successful operation."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    instance_id = "test-instance-123"

    # Mock the delete operation and its result
    mock_operation = MagicMock()
    mock_operation.name = "mock-operation-name"
    mock_operation.error_code = None
    mock_operation.warnings = None
    mock_result = MagicMock()
    mock_operation.result.return_value = mock_result

    mock_compute_client = MagicMock()
    mock_compute_client.delete = MagicMock(return_value=mock_operation)
    gcp_instance_manager_n1_n2._get_compute_client = MagicMock(return_value=mock_compute_client)

    # Mock _wait_for_operation to return successfully
    with patch.object(
        gcp_instance_manager_n1_n2, "_wait_for_operation", new=AsyncMock()
    ) as mock_wait:
        mock_wait.return_value = mock_result

        # Act
        await gcp_instance_manager_n1_n2.terminate_instance(instance_id)

        # Assert
        # Check that the compute client was called with the correct parameters
        mock_compute_client.delete.assert_called_once_with(
            project=gcp_instance_manager_n1_n2._project_id,
            zone=gcp_instance_manager_n1_n2._zones[0],
            instance=instance_id,
        )

        # Verify _wait_for_operation was called with the correct arguments
        mock_wait.assert_called_once_with(
            mock_operation,  # Pass the operation object, not just its name
            f"Termination of instance {instance_id}",
        )


@pytest.mark.asyncio
async def test_terminate_instance_not_found(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test terminating an instance that doesn't exist."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    instance_id = "nonexistent-instance"

    # Mock the delete method to raise NotFound exception
    mock_compute_client = MagicMock()
    mock_compute_client.delete = MagicMock(side_effect=NotFound("Instance not found"))
    gcp_instance_manager_n1_n2._get_compute_client = MagicMock(return_value=mock_compute_client)

    # Act
    try:
        await gcp_instance_manager_n1_n2.terminate_instance(instance_id)
    except NotFound:
        pass
    except Exception as e:
        raise e

    # Assert
    # Check that the compute client was called with the correct parameters
    mock_compute_client.delete.assert_called_once_with(
        project=gcp_instance_manager_n1_n2._project_id,
        zone=gcp_instance_manager_n1_n2._zones[0],
        instance=instance_id,
    )
    # Note: No exception should be raised as the method handles NotFound gracefully


@pytest.mark.asyncio
async def test_terminate_instance_error_handling(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test error handling when terminating an instance fails."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    instance_id = "test-instance-123"

    # Mock the delete method to raise an exception
    error_message = "Failed to terminate instance"
    mock_compute_client = MagicMock()
    mock_compute_client.delete = MagicMock(side_effect=RuntimeError(error_message))
    gcp_instance_manager_n1_n2._get_compute_client = MagicMock(return_value=mock_compute_client)

    # Act & Assert
    with pytest.raises(RuntimeError, match=error_message):
        await gcp_instance_manager_n1_n2.terminate_instance(instance_id)

    # Verify the method was called with correct parameters
    mock_compute_client.delete.assert_called_once_with(
        project=gcp_instance_manager_n1_n2._project_id,
        zone=gcp_instance_manager_n1_n2._zones[0],
        instance=instance_id,
    )


@pytest.mark.asyncio
async def test_list_running_instances_basic(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test listing running instances with no filters."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    mock_instance1 = MagicMock()
    mock_instance1.name = "instance-1"
    mock_instance1.machine_type = "zones/us-central1-a/machineTypes/n1-standard-2"
    mock_instance1.status = "RUNNING"
    mock_instance1.creation_timestamp = "2024-03-20T10:00:00.000-07:00"
    mock_instance1.zone = "zones/us-central1-a"
    mock_instance1.tags = MagicMock()
    mock_instance1.tags.items = ["rmscr-job-123"]
    mock_instance1.network_interfaces = [
        MagicMock(network_i_p="10.0.0.2", access_configs=[MagicMock(nat_i_p="34.123.123.123")])
    ]

    mock_instance2 = MagicMock()
    mock_instance2.name = "instance-2"
    mock_instance2.machine_type = "zones/us-central1-a/machineTypes/n2-standard-4"
    mock_instance2.status = "RUNNING"
    mock_instance2.creation_timestamp = "2024-03-20T11:00:00.000-07:00"
    mock_instance2.zone = "zones/us-central1-a"
    mock_instance2.tags = MagicMock()
    mock_instance2.tags.items = ["rmscr-job-456"]
    mock_instance2.network_interfaces = [
        MagicMock(network_i_p="10.0.0.3", access_configs=[MagicMock(nat_i_p="34.123.123.124")])
    ]

    # Mock the compute client's list method
    mock_compute_client = MagicMock()
    mock_compute_client.list.return_value = [mock_instance1, mock_instance2]
    gcp_instance_manager_n1_n2._get_compute_client = MagicMock(return_value=mock_compute_client)

    # Act
    instances = await gcp_instance_manager_n1_n2.list_running_instances()

    # Assert
    assert len(instances) == 2

    # Check first instance
    assert instances[0]["id"] == "instance-1"
    assert instances[0]["type"] == "n1-standard-2"
    assert instances[0]["state"] == "running"
    assert instances[0]["zone"] == "us-central1-a"
    assert instances[0]["job_id"] == "job-123"
    assert instances[0]["private_ip"] == "10.0.0.2"
    assert instances[0]["public_ip"] == "34.123.123.123"

    # Check second instance
    assert instances[1]["id"] == "instance-2"
    assert instances[1]["type"] == "n2-standard-4"
    assert instances[1]["state"] == "running"
    assert instances[1]["zone"] == "us-central1-a"
    assert instances[1]["job_id"] == "job-456"
    assert instances[1]["private_ip"] == "10.0.0.3"
    assert instances[1]["public_ip"] == "34.123.123.124"


@pytest.mark.asyncio
async def test_list_running_instances_with_job_id(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test listing instances filtered by job ID."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    mock_instance1 = MagicMock()
    mock_instance1.name = "instance-1"
    mock_instance1.machine_type = "zones/us-central1-a/machineTypes/n1-standard-2"
    mock_instance1.status = "RUNNING"
    mock_instance1.creation_timestamp = "2024-03-20T10:00:00.000-07:00"
    mock_instance1.zone = "zones/us-central1-a"
    mock_instance1.tags = MagicMock()
    mock_instance1.tags.items = ["rmscr-job-123"]
    mock_instance1.network_interfaces = [
        MagicMock(network_i_p="10.0.0.2", access_configs=[MagicMock(nat_i_p="34.123.123.123")])
    ]

    mock_instance2 = MagicMock()
    mock_instance2.name = "instance-2"
    mock_instance2.machine_type = "zones/us-central1-a/machineTypes/n2-standard-4"
    mock_instance2.status = "RUNNING"
    mock_instance2.creation_timestamp = "2024-03-20T11:00:00.000-07:00"
    mock_instance2.zone = "zones/us-central1-a"
    mock_instance2.tags = MagicMock()
    mock_instance2.tags.items = ["rmscr-job-456"]
    mock_instance2.network_interfaces = [
        MagicMock(network_i_p="10.0.0.3", access_configs=[MagicMock(nat_i_p="34.123.123.124")])
    ]

    # Mock the compute client's list method
    mock_compute_client = MagicMock()
    mock_compute_client.list.return_value = [mock_instance1, mock_instance2]
    gcp_instance_manager_n1_n2._get_compute_client = MagicMock(return_value=mock_compute_client)

    # Act
    instances = await gcp_instance_manager_n1_n2.list_running_instances(job_id="job-123")

    # Assert
    assert len(instances) == 1
    assert instances[0]["id"] == "instance-1"
    assert instances[0]["job_id"] == "job-123"


@pytest.mark.asyncio
async def test_list_running_instances_include_non_job(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test listing instances including non-job instances."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    mock_instance1 = MagicMock()
    mock_instance1.name = "instance-1"
    mock_instance1.machine_type = "zones/us-central1-a/machineTypes/n1-standard-2"
    mock_instance1.status = "RUNNING"
    mock_instance1.creation_timestamp = "2024-03-20T10:00:00.000-07:00"
    mock_instance1.zone = "zones/us-central1-a"
    mock_instance1.tags = MagicMock()
    mock_instance1.tags.items = ["rmscr-job-123"]
    mock_instance1.network_interfaces = [
        MagicMock(network_i_p="10.0.0.2", access_configs=[MagicMock(nat_i_p="34.123.123.123")])
    ]

    mock_instance2 = MagicMock()
    mock_instance2.name = "instance-2"
    mock_instance2.machine_type = "zones/us-central1-a/machineTypes/n2-standard-4"
    mock_instance2.status = "RUNNING"
    mock_instance2.creation_timestamp = "2024-03-20T11:00:00.000-07:00"
    mock_instance2.zone = "zones/us-central1-a"
    mock_instance2.tags = MagicMock()
    mock_instance2.tags.items = []  # No job tag
    mock_instance2.network_interfaces = [
        MagicMock(network_i_p="10.0.0.3", access_configs=[MagicMock(nat_i_p="34.123.123.124")])
    ]

    # Mock the compute client's list method
    mock_compute_client = MagicMock()
    mock_compute_client.list.return_value = [mock_instance1, mock_instance2]
    gcp_instance_manager_n1_n2._get_compute_client = MagicMock(return_value=mock_compute_client)

    # Act
    instances = await gcp_instance_manager_n1_n2.list_running_instances(include_non_job=True)

    # Assert
    assert len(instances) == 2
    assert instances[0]["id"] == "instance-1"
    assert instances[0]["job_id"] == "job-123"
    assert "job_id" not in instances[1]
    assert instances[1]["id"] == "instance-2"


@pytest.mark.asyncio
async def test_list_running_instances_region_based(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test listing instances across all zones in a region when no specific zone is set."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    # Clear the zone to force region-based listing
    gcp_instance_manager_n1_n2._zones = []

    # Mock zones in the region
    mock_zone1 = MagicMock()
    mock_zone1.name = "us-central1-a"
    mock_zone2 = MagicMock()
    mock_zone2.name = "us-central1-b"

    # Mock the zones client to return our mock zones
    gcp_instance_manager_n1_n2._zones_client.list.return_value = [mock_zone1, mock_zone2]

    # Create mock instances for each zone
    mock_instance1 = MagicMock()
    mock_instance1.name = "instance-1"
    mock_instance1.machine_type = "zones/us-central1-a/machineTypes/n1-standard-2"
    mock_instance1.status = "RUNNING"
    mock_instance1.creation_timestamp = "2024-03-20T10:00:00.000-07:00"
    mock_instance1.zone = "zones/us-central1-a"
    mock_instance1.tags = MagicMock()
    mock_instance1.tags.items = ["rmscr-job-123"]
    mock_instance1.network_interfaces = [
        MagicMock(network_i_p="10.0.0.2", access_configs=[MagicMock(nat_i_p="34.123.123.123")])
    ]

    mock_instance2 = MagicMock()
    mock_instance2.name = "instance-2"
    mock_instance2.machine_type = "zones/us-central1-b/machineTypes/n2-standard-4"
    mock_instance2.status = "RUNNING"
    mock_instance2.creation_timestamp = "2024-03-20T11:00:00.000-07:00"
    mock_instance2.zone = "zones/us-central1-b"
    mock_instance2.tags = MagicMock()
    mock_instance2.tags.items = ["rmscr-job-456"]
    mock_instance2.network_interfaces = [
        MagicMock(network_i_p="10.0.0.3", access_configs=[MagicMock(nat_i_p="34.123.123.124")])
    ]

    # Mock the compute client to return different instances for each zone
    mock_compute_client = MagicMock()
    mock_compute_client.list = MagicMock(side_effect=[[mock_instance1], [mock_instance2]])
    gcp_instance_manager_n1_n2._get_compute_client = MagicMock(return_value=mock_compute_client)

    # Act
    instances = await gcp_instance_manager_n1_n2.list_running_instances()

    # Assert
    assert len(instances) == 2
    assert instances[0]["id"] == "instance-1"
    assert instances[0]["zone"] == "us-central1-a"
    assert instances[1]["id"] == "instance-2"
    assert instances[1]["zone"] == "us-central1-b"

    # Verify that zones were listed
    gcp_instance_manager_n1_n2._zones_client.list.assert_called_once()
    # Verify that instances were listed in each zone
    assert mock_compute_client.list.call_count == 2


@pytest.mark.asyncio
async def test_list_running_instances_zone_listing_error(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test error handling when listing zones fails."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    gcp_instance_manager_n1_n2._zones = []  # Force region-based listing
    error_msg = "Permission denied"
    gcp_instance_manager_n1_n2._zones_client.list = MagicMock(side_effect=RuntimeError(error_msg))

    # Act & Assert
    with pytest.raises(ValueError, match=f"Error listing zones.*{error_msg}"):
        await gcp_instance_manager_n1_n2.list_running_instances()


@pytest.mark.asyncio
async def test_list_running_instances_instance_listing_error(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """A zone of the region that can't be listed fails the whole listing."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    gcp_instance_manager_n1_n2._zones = []  # Force region-based listing

    # Mock zones in the region
    mock_zone1 = MagicMock()
    mock_zone1.name = "us-central1-a"
    mock_zone2 = MagicMock()
    mock_zone2.name = "us-central1-b"
    gcp_instance_manager_n1_n2._zones_client.list.return_value = [mock_zone1, mock_zone2]

    # Mock instance in first zone
    mock_instance1 = MagicMock()
    mock_instance1.name = "instance-1"
    mock_instance1.machine_type = "zones/us-central1-a/machineTypes/n1-standard-2"
    mock_instance1.status = "RUNNING"
    mock_instance1.creation_timestamp = "2024-03-20T10:00:00.000-07:00"
    mock_instance1.zone = "zones/us-central1-a"
    mock_instance1.tags = MagicMock()
    mock_instance1.tags.items = ["rmscr-job-123"]
    mock_instance1.network_interfaces = [
        MagicMock(network_i_p="10.0.0.2", access_configs=[MagicMock(nat_i_p="34.123.123.123")])
    ]

    # Mock the compute client to succeed for first zone but fail for second
    mock_compute_client = MagicMock()
    mock_compute_client.list = MagicMock(
        side_effect=[[mock_instance1], RuntimeError("Failed to list instances")]
    )
    gcp_instance_manager_n1_n2._get_compute_client = MagicMock(return_value=mock_compute_client)

    # A zone that can't be listed fails the listing, as it does when zones are
    # configured; a partial listing would look like a pool missing its instances. The
    # error still carries what the other zones held.
    with pytest.raises(IncompleteInstanceListError, match="Failed to list instances") as info:
        await gcp_instance_manager_n1_n2.list_running_instances()
    assert [i["id"] for i in info.value.instances] == ["instance-1"]
    assert list(info.value.failures) == ["us-central1-b"]
    assert mock_compute_client.list.call_count == 2


@pytest.mark.asyncio
async def test_list_running_instances_unknown_status(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test handling instances with unknown status."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    mock_instance = MagicMock()
    mock_instance.name = "instance-1"
    mock_instance.machine_type = "zones/us-central1-a/machineTypes/n1-standard-2"
    mock_instance.status = "UNKNOWN_STATUS"  # Status not in _STATUS_MAP
    mock_instance.creation_timestamp = "2024-03-20T10:00:00.000-07:00"
    mock_instance.zone = "zones/us-central1-a"
    mock_instance.tags = MagicMock()
    mock_instance.tags.items = ["rmscr-job-123"]
    mock_instance.network_interfaces = [
        MagicMock(network_i_p="10.0.0.2", access_configs=[MagicMock(nat_i_p="34.123.123.123")])
    ]

    # Mock the compute client
    mock_compute_client = MagicMock()
    mock_compute_client.list.return_value = [mock_instance]
    gcp_instance_manager_n1_n2._get_compute_client = MagicMock(return_value=mock_compute_client)

    # Act
    instances = await gcp_instance_manager_n1_n2.list_running_instances()

    # Assert
    assert len(instances) == 1
    assert instances[0]["id"] == "instance-1"
    assert instances[0]["state"] == "unknown"


@pytest.mark.asyncio
async def test_list_running_instances_no_network_interfaces(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test handling instances with no network interfaces."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    mock_instance = MagicMock()
    mock_instance.name = "instance-1"
    mock_instance.machine_type = "zones/us-central1-a/machineTypes/n1-standard-2"
    mock_instance.status = "RUNNING"
    mock_instance.creation_timestamp = "2024-03-20T10:00:00.000-07:00"
    mock_instance.zone = "zones/us-central1-a"
    mock_instance.tags = MagicMock()
    mock_instance.tags.items = ["rmscr-job-123"]
    mock_instance.network_interfaces = []  # No network interfaces

    # Mock the compute client
    mock_compute_client = MagicMock()
    mock_compute_client.list.return_value = [mock_instance]
    gcp_instance_manager_n1_n2._get_compute_client = MagicMock(return_value=mock_compute_client)

    # Act
    instances = await gcp_instance_manager_n1_n2.list_running_instances()

    # Assert
    assert len(instances) == 1
    assert instances[0]["id"] == "instance-1"
    assert "private_ip" not in instances[0]
    assert "public_ip" not in instances[0]


@pytest.mark.asyncio
async def test_wait_for_operation_success(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test successful operation completion."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    mock_operation = MagicMock()
    mock_operation.name = "mock-operation-name"
    mock_operation.error_code = None
    mock_operation.warnings = None
    mock_result = MagicMock()
    mock_operation.result.return_value = mock_result

    # Act
    result = await gcp_instance_manager_n1_n2._wait_for_operation(mock_operation, "Test operation")

    # Assert
    assert result == mock_result
    mock_operation.result.assert_called_once_with(
        timeout=gcp_instance_manager_n1_n2._DEFAULT_OPERATION_TIMEOUT
    )


@pytest.mark.asyncio
async def test_wait_for_operation_with_error(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test operation that fails with an error."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    mock_operation = MagicMock()
    mock_operation.name = "mock-operation-name"
    mock_operation.error_code = "RESOURCE_NOT_FOUND"
    mock_operation.error_message = "The resource was not found"
    mock_operation.exception = MagicMock(return_value=RuntimeError("Resource not found"))

    # Act & Assert
    with pytest.raises(RuntimeError, match="Resource not found"):
        await gcp_instance_manager_n1_n2._wait_for_operation(mock_operation, "Test operation")

    mock_operation.result.assert_called_once_with(
        timeout=gcp_instance_manager_n1_n2._DEFAULT_OPERATION_TIMEOUT
    )


@pytest.mark.asyncio
async def test_wait_for_operation_with_warnings(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test operation that completes with warnings."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    mock_operation = MagicMock()
    mock_operation.name = "mock-operation-name"
    mock_operation.error_code = None

    # Create mock warnings
    mock_warning1 = MagicMock()
    mock_warning1.code = "QUOTA_WARNING"
    mock_warning1.message = "Approaching quota limit"

    mock_warning2 = MagicMock()
    mock_warning2.code = "PERFORMANCE_WARNING"
    mock_warning2.message = "Instance may experience degraded performance"

    mock_operation.warnings = [mock_warning1, mock_warning2]

    mock_result = MagicMock()
    mock_operation.result.return_value = mock_result

    # Act
    result = await gcp_instance_manager_n1_n2._wait_for_operation(mock_operation, "Test operation")

    # Assert
    assert result == mock_result
    mock_operation.result.assert_called_once_with(
        timeout=gcp_instance_manager_n1_n2._DEFAULT_OPERATION_TIMEOUT
    )


@pytest.mark.asyncio
async def test_wait_for_operation_timeout(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test operation that times out."""
    # Arrange
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    mock_operation = MagicMock()
    mock_operation.name = "mock-operation-name"
    mock_operation.result = MagicMock(side_effect=TimeoutError("Operation timed out"))

    # Act & Assert
    with pytest.raises(TimeoutError, match="Operation timed out"):
        await gcp_instance_manager_n1_n2._wait_for_operation(mock_operation, "Test operation")

    mock_operation.result.assert_called_once_with(
        timeout=gcp_instance_manager_n1_n2._DEFAULT_OPERATION_TIMEOUT
    )


@pytest.mark.asyncio
async def test_wait_for_operation_cancellation(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager, mock_credentials: MagicMock
) -> None:
    """Test operation that gets cancelled."""
    gcp_instance_manager_n1_n2 = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    mock_credentials = copy.deepcopy(mock_credentials)
    # Arrange
    mock_operation = MagicMock()
    mock_operation.name = "mock-operation-name"
    mock_operation.result = MagicMock(side_effect=asyncio.CancelledError())

    # Act & Assert
    with pytest.raises(asyncio.CancelledError):
        await gcp_instance_manager_n1_n2._wait_for_operation(mock_operation, "Test operation")

    mock_operation.result.assert_called_once_with(
        timeout=gcp_instance_manager_n1_n2._DEFAULT_OPERATION_TIMEOUT
    )


def _start_instance_kwargs(**overrides: Any) -> dict[str, Any]:
    """Build the keyword arguments a plain instance creation needs.

    Parameters:
        **overrides: Values to change or add.

    Returns:
        dict: Keyword arguments for start_instance.
    """
    kwargs = {
        "instance_type": "n1-standard-2",
        "boot_disk_size": 20,
        "boot_disk_type": "pd-balanced",
        "startup_script": "#!/bin/bash\necho 'Hello World'",
        "job_id": "test-job-123",
        "use_spot": False,
        "image_uri": "ubuntu-2404-lts",
    }
    kwargs.update(overrides)
    return kwargs


def _mock_compute_client(
    manager: GCPComputeInstanceManager, insert_side_effect: Any = None
) -> MagicMock:
    """Point the manager at a compute client whose insert can be made to fail.

    Parameters:
        manager: The instance manager to attach the client to.
        insert_side_effect: Passed to the insert mock, so a test can fail some zones.

    Returns:
        MagicMock: The compute client the manager will use.
    """
    operation = MagicMock()
    operation.name = "mock-operation-name"
    operation.error_code = None
    operation.warnings = None
    operation.result.return_value = MagicMock()

    compute_client = MagicMock()
    if insert_side_effect is None:
        compute_client.insert = MagicMock(return_value=operation)
    else:
        compute_client.insert = MagicMock(side_effect=insert_side_effect)
    manager._get_compute_client = MagicMock(return_value=compute_client)
    return compute_client


@pytest.mark.asyncio
async def test_start_instance_moves_to_the_next_zone_when_one_has_no_capacity(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """A zone that is out of capacity is not the end of the attempt; the next one is tried."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = ["us-central1-a", "us-central1-b", "us-central1-c"]

    def insert(**kwargs):
        if kwargs["zone"] != "us-central1-c":
            raise RuntimeError(f"ZONE_RESOURCE_POOL_EXHAUSTED in {kwargs['zone']}")
        operation = MagicMock()
        operation.name = "mock-operation-name"
        operation.error_code = None
        operation.warnings = None
        return operation

    compute_client = _mock_compute_client(manager, insert_side_effect=insert)
    with patch.object(manager, "_wait_for_operation", new=AsyncMock()):
        instance_id, zone = await manager.start_instance(**_start_instance_kwargs())

    assert zone == "us-central1-c"
    assert instance_id.startswith(f"{manager._JOB_ID_TAG_PREFIX}test-job-123-")
    assert [call[1]["zone"] for call in compute_client.insert.call_args_list] == [
        "us-central1-a",
        "us-central1-b",
        "us-central1-c",
    ]


@pytest.mark.asyncio
async def test_start_instance_skips_zones_that_just_failed(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """The zone that refused the last instance is not asked again while others are untried."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = ["us-central1-a", "us-central1-b"]
    manager.record_zone_failure("us-central1-a")

    compute_client = _mock_compute_client(manager)
    with patch.object(manager, "_wait_for_operation", new=AsyncMock()):
        _, zone = await manager.start_instance(**_start_instance_kwargs())

    assert zone == "us-central1-b"
    assert [call[1]["zone"] for call in compute_client.insert.call_args_list] == ["us-central1-b"]


@pytest.mark.asyncio
async def test_start_instance_starts_over_when_every_zone_has_failed(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """Once every zone has been tried, the record is forgotten and they come round again."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = ["us-central1-a", "us-central1-b"]
    manager.record_zone_failure("us-central1-a")
    manager.record_zone_failure("us-central1-b")

    compute_client = _mock_compute_client(manager)
    with patch.object(manager, "_wait_for_operation", new=AsyncMock()):
        _, zone = await manager.start_instance(**_start_instance_kwargs())

    assert zone == "us-central1-a"
    assert compute_client.insert.call_args_list[0][1]["zone"] == "us-central1-a"
    # The creation worked, so nothing is being held against any zone now
    assert manager._failed_zones == set()


@pytest.mark.asyncio
async def test_start_instance_raises_the_last_failure_when_no_zone_works(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """When every permitted zone refuses, the caller hears about it rather than getting None."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = ["us-central1-a", "us-central1-b"]

    compute_client = _mock_compute_client(
        manager, insert_side_effect=RuntimeError("ZONE_RESOURCE_POOL_EXHAUSTED")
    )
    with patch.object(manager, "_wait_for_operation", new=AsyncMock()):
        with pytest.raises(RuntimeError, match="ZONE_RESOURCE_POOL_EXHAUSTED"):
            await manager.start_instance(**_start_instance_kwargs())

    assert compute_client.insert.call_count == 2
    assert manager._failed_zones == {"us-central1-a", "us-central1-b"}


@pytest.mark.asyncio
async def test_start_instance_honours_zones_the_caller_excludes(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """A zone the orchestrator has ruled out is not used even though the config permits it."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = ["us-central1-a", "us-central1-b"]

    compute_client = _mock_compute_client(manager)
    with patch.object(manager, "_wait_for_operation", new=AsyncMock()):
        _, zone = await manager.start_instance(
            **_start_instance_kwargs(exclude_zones={"us-central1-a"})
        )

    assert zone == "us-central1-b"
    assert [call[1]["zone"] for call in compute_client.insert.call_args_list] == ["us-central1-b"]


@pytest.mark.asyncio
async def test_start_instance_refuses_when_every_zone_is_excluded(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """Excluding everything leaves nowhere to go, which is an error rather than a silent no-op."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = ["us-central1-a"]

    compute_client = _mock_compute_client(manager)
    with pytest.raises(ValueError, match="No zone is available"):
        await manager.start_instance(**_start_instance_kwargs(exclude_zones={"us-central1-a"}))

    compute_client.insert.assert_not_called()


@pytest.mark.asyncio
async def test_start_instance_prefers_the_requested_zone_then_the_rest_of_the_region(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """With no zone configured, the priced zone is tried first and the region backs it up."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = []

    compute_client = _mock_compute_client(
        manager, insert_side_effect=RuntimeError("ZONE_RESOURCE_POOL_EXHAUSTED")
    )
    with (
        patch.object(manager, "_list_region_zones", new=AsyncMock()) as mock_list_region_zones,
        patch.object(manager, "_wait_for_operation", new=AsyncMock()),
    ):
        mock_list_region_zones.return_value = ["us-central1-a", "us-central1-b", "us-central1-c"]
        with pytest.raises(RuntimeError, match="ZONE_RESOURCE_POOL_EXHAUSTED"):
            await manager.start_instance(**_start_instance_kwargs(zone="us-central1-c"))

    tried = [call[1]["zone"] for call in compute_client.insert.call_args_list]
    assert tried[0] == "us-central1-c"
    assert sorted(tried) == ["us-central1-a", "us-central1-b", "us-central1-c"]


@pytest.mark.asyncio
async def test_start_instance_ignores_a_requested_zone_the_config_does_not_permit(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """The config is the authority on where instances may go, not the pricing data."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = ["us-central1-b"]

    compute_client = _mock_compute_client(manager)
    with patch.object(manager, "_wait_for_operation", new=AsyncMock()):
        _, zone = await manager.start_instance(**_start_instance_kwargs(zone="us-central1-f"))

    assert zone == "us-central1-b"
    assert [call[1]["zone"] for call in compute_client.insert.call_args_list] == ["us-central1-b"]


@pytest.mark.asyncio
async def test_restart_instance_starts_a_stopped_vm(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """A reclaimed spot instance is stopped, not deleted, so it can simply be started."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)

    operation = MagicMock()
    operation.name = "mock-operation-name"
    compute_client = MagicMock()
    compute_client.start = MagicMock(return_value=operation)
    manager._get_compute_client = MagicMock(return_value=compute_client)

    with patch.object(manager, "_wait_for_operation", new=AsyncMock()) as mock_wait:
        await manager.restart_instance("worker-1", "us-central1-b")

    compute_client.start.assert_called_once_with(
        project=manager._project_id, zone="us-central1-b", instance="worker-1"
    )
    mock_wait.assert_called_once()


@pytest.mark.asyncio
async def test_restart_instance_falls_back_to_the_configured_zone(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """An instance listing without a zone still restarts if the config names one."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = ["us-central1-a"]

    compute_client = MagicMock()
    compute_client.start = MagicMock(return_value=MagicMock())
    manager._get_compute_client = MagicMock(return_value=compute_client)

    with patch.object(manager, "_wait_for_operation", new=AsyncMock()):
        await manager.restart_instance("worker-1")

    assert compute_client.start.call_args[1]["zone"] == "us-central1-a"


@pytest.mark.asyncio
async def test_restart_instance_needs_a_zone(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """With no zone from either the instance or the config there is nothing to address."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = []

    with pytest.raises(ValueError, match="Zone is required"):
        await manager.restart_instance("worker-1")


@pytest.mark.asyncio
async def test_restart_instance_reports_a_zone_that_will_not_give_the_instance_back(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """A restart that fails is the caller's signal that the zone has no capacity."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)

    compute_client = MagicMock()
    compute_client.start = MagicMock(side_effect=RuntimeError("ZONE_RESOURCE_POOL_EXHAUSTED"))
    manager._get_compute_client = MagicMock(return_value=compute_client)

    with pytest.raises(RuntimeError, match="ZONE_RESOURCE_POOL_EXHAUSTED"):
        await manager.restart_instance("worker-1", "us-central1-a")


@pytest.mark.asyncio
async def test_list_running_instances_covers_every_configured_zone(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """A job spread over several zones is listed from all of them, not just the first."""
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = ["us-central1-a", "us-central1-b"]

    compute_client = MagicMock()
    compute_client.list = MagicMock(return_value=[])
    manager._get_compute_client = MagicMock(return_value=compute_client)

    await manager.list_running_instances(job_id="test-job")

    listed = [call[1]["request"].zone for call in compute_client.list.call_args_list]
    assert listed == ["us-central1-a", "us-central1-b"]


@pytest.mark.asyncio
async def test_wait_for_operation_leaves_the_event_loop_free(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """Waiting on Compute Engine must not hold the event loop for the whole operation.

    Creating and terminating a pool of instances gathers the calls so they happen at once.
    Each one ends in a wait on an operation that takes the provider seconds to finish, so a
    wait that blocks turns all of that concurrency back into one instance at a time.
    """
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)

    other_work_ran = False
    other_work_ran_first = False

    def blocking_result(timeout=None):
        """Stand in for the provider taking its time, without holding the loop itself."""
        nonlocal other_work_ran_first
        deadline = time.time() + 5.0
        while not other_work_ran and time.time() < deadline:
            time.sleep(0.01)
        other_work_ran_first = other_work_ran
        return "operation result"

    operation = MagicMock()
    operation.name = "mock-operation-name"
    operation.error_code = None
    operation.warnings = None
    operation.result = blocking_result

    async def other_work() -> None:
        """Something else the run needs to get on with while the operation completes."""
        nonlocal other_work_ran
        await asyncio.sleep(0.05)
        other_work_ran = True

    result, _ = await asyncio.gather(
        manager._wait_for_operation(operation, "Test operation"), other_work()
    )

    assert other_work_ran_first, "the event loop was blocked until the operation finished"
    assert result == "operation result"


def _listed_instance(name: str, tags: list[str], disk_name: str | None) -> MagicMock:
    """Build a Compute Engine instance as the list call returns it.

    Parameters:
        name: Instance name.
        tags: Network tags on the instance.
        disk_name: Name of the boot disk its source URL points to, or None for no disks.

    Returns:
        A mock instance in us-central1-a.
    """
    instance = MagicMock()
    instance.name = name
    instance.machine_type = "zones/us-central1-a/machineTypes/n2-highmem-2"
    instance.status = "RUNNING"
    instance.creation_timestamp = "2026-12-01T10:00:00.000-08:00"
    instance.zone = "zones/us-central1-a"
    instance.tags = MagicMock()
    instance.tags.items = tags
    instance.network_interfaces = []
    if disk_name is None:
        instance.disks = []
    else:
        boot_disk = MagicMock()
        boot_disk.boot = True
        boot_disk.source = (
            "https://www.googleapis.com/compute/v1/projects/p/zones/us-central1-a/"
            f"disks/{disk_name}"
        )
        instance.disks = [boot_disk]
    return instance


@pytest.mark.asyncio
async def test_list_running_instances_ignores_another_jobs_unreadable_boot_disk(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """Another job's instance is filtered out before its boot disk is looked up.

    An insert that fails partway can leave an instance whose boot disk cannot be
    read. That instance belongs to some other job, and asking about its disk must
    not cost this job the listing its scaling decisions depend on.
    """
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = ["us-central1-a"]
    ours = _listed_instance("rmscr-ours-1", ["rmscr-ours"], "ours-disk")
    theirs = _listed_instance("rmscr-theirs-1", ["rmscr-theirs"], "theirs-disk")
    compute_client = MagicMock()
    compute_client.list = MagicMock(return_value=[theirs, ours])
    manager._get_compute_client = MagicMock(return_value=compute_client)

    def get_disk(request: Any) -> MagicMock:
        if request.disk == "theirs-disk":
            raise RuntimeError("the other job's disk cannot be read")
        disk = MagicMock()
        disk.type = "zones/us-central1-a/diskTypes/pd-balanced"
        disk.size_gb = 20
        disk.provisioned_iops = None
        disk.provisioned_throughput = None
        return disk

    manager._disks_client = MagicMock()
    manager._disks_client.get = MagicMock(side_effect=get_disk)

    instances = await manager.list_running_instances(job_id="ours")

    assert [i["id"] for i in instances] == ["rmscr-ours-1"]
    assert instances[0]["boot_disk_type"] == "pd-balanced"
    asked = [call[1]["request"].disk for call in manager._disks_client.get.call_args_list]
    assert asked == ["ours-disk"]


@pytest.mark.asyncio
async def test_list_running_instances_with_job_id_and_non_job_excludes_other_jobs(
    gcp_instance_manager_n1_n2: GCPComputeInstanceManager,
) -> None:
    """With a job ID, include_non_job adds untagged instances, not other jobs' instances.

    An instance tagged for another job is not a non-job instance; listing it without
    its job ID would present it as one.
    """
    manager = deepcopy_gcp_instance_manager(gcp_instance_manager_n1_n2)
    manager._zones = ["us-central1-a"]
    compute_client = MagicMock()
    compute_client.list = MagicMock(
        return_value=[
            _listed_instance("rmscr-ours-1", ["rmscr-ours"], None),
            _listed_instance("rmscr-theirs-1", ["rmscr-theirs"], None),
            _listed_instance("untagged-1", ["http-server"], None),
        ]
    )
    manager._get_compute_client = MagicMock(return_value=compute_client)

    instances = await manager.list_running_instances(job_id="ours", include_non_job=True)

    assert [(i["id"], i.get("job_id")) for i in instances] == [
        ("rmscr-ours-1", "ours"),
        ("untagged-1", None),
    ]
