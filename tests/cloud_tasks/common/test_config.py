"""Unit tests for configuration parsing and validation (Pydantic/YAML)."""

# Manually verified 5/7/2025

import logging
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pydantic
import pytest
import yaml

from cloud_tasks.common import config as config_mod
from cloud_tasks.common.config import (
    AWSConfig,
    AzureConfig,
    Config,
    GCPConfig,
    ProviderConfig,
    RunConfig,
    load_config,
)

# --- RunConfig validation tests (parametrized) ---
_RUNCONFIG_MIN_MAX_CASES = [
    (
        {"min_instances": 1, "max_instances": 2},
        {"min_instances": 3, "max_instances": 2},
        "min_instances must be less than max_instances",
    ),
    (
        {"min_total_cpus": 1, "max_total_cpus": 2},
        {"min_total_cpus": 3, "max_total_cpus": 2},
        "min_total_cpus must be less than max_total_cpus",
    ),
    (
        {"min_tasks_per_instance": 1, "max_tasks_per_instance": 2},
        {"min_tasks_per_instance": 3, "max_tasks_per_instance": 2},
        "min_tasks_per_instance must be less than max_tasks_per_instance",
    ),
    (
        {"min_simultaneous_tasks": 1, "max_simultaneous_tasks": 2},
        {"min_simultaneous_tasks": 3, "max_simultaneous_tasks": 2},
        "min_simultaneous_tasks must be less than max_simultaneous_tasks",
    ),
    (
        {"min_total_price_per_hour": 1, "max_total_price_per_hour": 2},
        {"min_total_price_per_hour": 3, "max_total_price_per_hour": 2},
        "min_total_price_per_hour must be less than max_total_price_per_hour",
    ),
    (
        {"min_cpu_rank": 1, "max_cpu_rank": 2},
        {"min_cpu_rank": 3, "max_cpu_rank": 2},
        "min_cpu_rank must be less than max_cpu_rank",
    ),
    (
        {"min_cpu": 1, "max_cpu": 2},
        {"min_cpu": 3, "max_cpu": 2},
        "min_cpu must be less than max_cpu",
    ),
    (
        {"min_total_memory": 1, "max_total_memory": 2},
        {"min_total_memory": 3, "max_total_memory": 2},
        "min_total_memory must be less than max_total_memory",
    ),
    (
        {"min_memory_per_cpu": 1, "max_memory_per_cpu": 2},
        {"min_memory_per_cpu": 3, "max_memory_per_cpu": 2},
        "min_memory_per_cpu must be less than max_memory_per_cpu",
    ),
    (
        {"min_memory_per_task": 1, "max_memory_per_task": 2},
        {"min_memory_per_task": 3, "max_memory_per_task": 2},
        "min_memory_per_task must be less than max_memory_per_task",
    ),
    (
        {"min_local_ssd": 1, "max_local_ssd": 2},
        {"min_local_ssd": 3, "max_local_ssd": 2},
        "min_local_ssd must be less than max_local_ssd",
    ),
    (
        {"min_local_ssd_per_cpu": 1, "max_local_ssd_per_cpu": 2},
        {"min_local_ssd_per_cpu": 3, "max_local_ssd_per_cpu": 2},
        "min_local_ssd_per_cpu must be less than max_local_ssd_per_cpu",
    ),
    (
        {"min_local_ssd_per_task": 1, "max_local_ssd_per_task": 2},
        {"min_local_ssd_per_task": 3, "max_local_ssd_per_task": 2},
        "min_local_ssd_per_task must be less than max_local_ssd_per_task",
    ),
]


@pytest.mark.parametrize("valid_kwargs,invalid_kwargs,msg_substring", _RUNCONFIG_MIN_MAX_CASES)
def test_runconfig_min_max_ordering(
    valid_kwargs: dict, invalid_kwargs: dict, msg_substring: str
) -> None:
    """RunConfig min/max pairs must have min <= max."""
    RunConfig(**valid_kwargs)
    with pytest.raises(ValueError) as exc_info:
        RunConfig(**invalid_kwargs)
    assert msg_substring in str(exc_info.value)


_RUNCONFIG_MAX_GT_ZERO_CASES = [
    ({"max_total_price_per_hour": 0}, "max_total_price_per_hour must be greater than 0"),
    ({"max_total_memory": 0}, "max_total_memory must be greater than 0"),
    ({"max_memory_per_cpu": 0}, "max_memory_per_cpu must be greater than 0"),
    ({"max_memory_per_task": 0}, "max_memory_per_task must be greater than 0"),
    ({"max_local_ssd": 0}, "max_local_ssd must be greater than 0"),
    ({"max_local_ssd_per_cpu": 0}, "max_local_ssd_per_cpu must be greater than 0"),
    ({"max_local_ssd_per_task": 0}, "max_local_ssd_per_task must be greater than 0"),
]


@pytest.mark.parametrize("invalid_kwargs,msg_substring", _RUNCONFIG_MAX_GT_ZERO_CASES)
def test_runconfig_max_must_be_greater_than_zero(
    invalid_kwargs: dict[str, Any], msg_substring: str
) -> None:
    """RunConfig max fields <= 0 raise ValueError with expected message.

    Parameters:
        invalid_kwargs: Keyword args for RunConfig that set a max field to 0.
        msg_substring: Expected substring in the raised ValueError message.

    Returns:
        None.

    Raises:
        AssertionError: If RunConfig does not raise ValueError or message differs.
    """
    with pytest.raises(ValueError) as exc_info:
        RunConfig(**invalid_kwargs)
    assert msg_substring in str(exc_info.value)


def test_runconfig_instance_types_list_or_str():
    RunConfig(instance_types=None)
    RunConfig(instance_types=["foo", "bar"])
    RunConfig(instance_types="foo")


def test_runconfig_architecture_case():
    rc = RunConfig(architecture="x86_64")
    assert rc.architecture == "x86_64"
    rc = RunConfig(architecture="X86_64")
    assert rc.architecture == "X86_64"
    rc = RunConfig(architecture="arm64")
    assert rc.architecture == "arm64"
    rc = RunConfig(architecture="ARM64")
    assert rc.architecture == "ARM64"


def test_update_run_config_from_provider_config_defaults():
    c = Config(
        provider="AWS",
        aws=AWSConfig(),
        gcp=GCPConfig(),
        azure=AzureConfig(),
        run=RunConfig(),
    )
    # Set all values to None to test defaults
    c.run.min_instances = None
    c.run.max_instances = None
    c.run.min_total_cpus = None
    c.run.max_total_cpus = None
    c.run.cpus_per_task = None
    c.run.min_tasks_per_instance = None
    c.run.max_tasks_per_instance = None
    c.run.min_simultaneous_tasks = None
    c.run.max_simultaneous_tasks = None
    c.run.min_total_price_per_hour = None
    c.run.max_total_price_per_hour = None

    c.run.architecture = None
    c.run.cpu_family = None
    c.run.min_cpu_rank = None
    c.run.max_cpu_rank = None
    c.run.min_cpu = None
    c.run.max_cpu = None
    c.run.min_total_memory = None
    c.run.max_total_memory = None
    c.run.min_memory_per_cpu = None
    c.run.max_memory_per_cpu = None
    c.run.min_memory_per_task = None
    c.run.max_memory_per_task = None
    c.run.min_local_ssd = None
    c.run.max_local_ssd = None
    c.run.local_ssd_base_size = None
    c.run.min_local_ssd_per_cpu = None
    c.run.max_local_ssd_per_cpu = None
    c.run.min_local_ssd_per_task = None
    c.run.max_local_ssd_per_task = None
    c.run.boot_disk_types = None
    c.run.boot_disk_iops = None
    c.run.boot_disk_throughput = None
    c.run.total_boot_disk_size = None
    c.run.boot_disk_base_size = None
    c.run.boot_disk_per_cpu = None
    c.run.boot_disk_per_task = None

    c.run.instance_types = None

    c.run.use_spot = None

    c.run.startup_script = None
    c.run.startup_script_file = None
    c.run.image = None

    c.run.scaling_check_interval = None
    c.run.instance_termination_delay = None
    c.run.max_runtime = None
    c.run.retry_on_exit = None
    c.run.retry_on_exception = None
    c.run.retry_on_timeout = None

    c.update_run_config_from_provider_config()

    # Verify all defaults are set correctly
    assert c.run.cpus_per_task == 1
    assert c.run.min_instances == 0
    assert c.run.max_instances == 10
    assert c.run.scaling_check_interval == 60
    assert c.run.instance_termination_delay == 60
    assert c.run.max_runtime == 3600
    assert c.run.retry_on_exit is None
    assert c.run.retry_on_exception is None
    assert c.run.retry_on_timeout is None
    assert c.run.architecture == "X86_64"
    assert c.run.local_ssd_base_size == 0
    assert c.run.total_boot_disk_size == 10
    assert c.run.boot_disk_base_size == 0

    # Verify all fields that should be None are None
    assert c.run.min_total_cpus is None
    assert c.run.max_total_cpus is None
    assert c.run.min_tasks_per_instance is None
    assert c.run.max_tasks_per_instance is None
    assert c.run.min_simultaneous_tasks is None
    assert c.run.max_simultaneous_tasks is None
    assert c.run.min_total_price_per_hour is None
    assert c.run.max_total_price_per_hour == 10
    assert c.run.cpu_family is None
    assert c.run.min_cpu_rank is None
    assert c.run.max_cpu_rank is None
    assert c.run.min_cpu is None
    assert c.run.max_cpu is None
    assert c.run.min_total_memory is None
    assert c.run.max_total_memory is None
    assert c.run.min_memory_per_cpu is None
    assert c.run.max_memory_per_cpu is None
    assert c.run.min_memory_per_task is None
    assert c.run.max_memory_per_task is None
    assert c.run.min_local_ssd is None
    assert c.run.max_local_ssd is None
    assert c.run.min_local_ssd_per_cpu is None
    assert c.run.max_local_ssd_per_cpu is None
    assert c.run.min_local_ssd_per_task is None
    assert c.run.max_local_ssd_per_task is None
    assert c.run.boot_disk_types is None
    assert c.run.boot_disk_iops is None
    assert c.run.boot_disk_throughput is None
    assert c.run.boot_disk_per_cpu is None
    assert c.run.boot_disk_per_task is None
    assert c.run.instance_types is None
    assert c.run.use_spot is None
    assert c.run.startup_script is None
    assert c.run.startup_script_file is None
    assert c.run.image is None

    # Test that values are not overwritten if already set
    c.run.cpus_per_task = 2
    c.run.min_instances = 3
    c.run.max_instances = 5
    c.run.scaling_check_interval = 30
    c.run.instance_termination_delay = 45
    c.run.architecture = "arm64"
    c.run.local_ssd_base_size = 20
    c.run.total_boot_disk_size = 50
    c.run.boot_disk_base_size = 30
    c.run.cpu_family = "Intel Cascade Lake"
    c.run.min_cpu_rank = 1
    c.run.max_cpu_rank = 2
    c.run.boot_disk_types = ["SSD", "HDD"]
    c.run.boot_disk_iops = 1000
    c.run.boot_disk_throughput = 100
    c.run.max_runtime = 120
    c.run.retry_on_exit = False
    c.run.retry_on_exception = False
    c.run.retry_on_timeout = False

    c.update_run_config_from_provider_config()

    # Verify values are preserved
    assert c.run.cpus_per_task == 2
    assert c.run.min_instances == 3
    assert c.run.max_instances == 5
    assert c.run.scaling_check_interval == 30
    assert c.run.instance_termination_delay == 45
    assert c.run.architecture == "ARM64"  # Should be uppercased
    assert c.run.local_ssd_base_size == 20
    assert c.run.total_boot_disk_size == 50
    assert c.run.boot_disk_base_size == 30
    assert c.run.cpu_family == "INTEL CASCADE LAKE"  # Should be uppercased
    assert c.run.min_cpu_rank == 1
    assert c.run.max_cpu_rank == 2
    assert c.run.boot_disk_types == ["ssd", "hdd"]  # Should be lowercased
    assert c.run.boot_disk_iops == 1000
    assert c.run.boot_disk_throughput == 100
    assert c.run.max_runtime == 120
    assert c.run.retry_on_exit is False
    assert c.run.retry_on_exception is False
    assert c.run.retry_on_timeout is False


# --- Announced defaults ---
_ANNOUNCED_ATTRS = [name for name, *_ in config_mod._ANNOUNCED_DEFAULTS]


def _fresh_config(provider: str = "GCP") -> Config:
    """Build a config whose run section asks for nothing at all."""
    return Config(
        provider=provider,
        aws=AWSConfig(),
        gcp=GCPConfig(),
        azure=AzureConfig(),
        run=RunConfig(),
    )


def _override_warnings(mock_logger: MagicMock) -> list[str]:
    """The warnings a mocked LOGGER was given about a provider value overriding a run value."""
    return [
        call.args[0]
        for call in mock_logger.warning.call_args_list
        if call.args and call.args[0].startswith("Overriding ")
    ]


def _warned_attrs(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The announced attributes named by a warning, in the order they were warned about."""
    return [
        name
        for record in caplog.records
        for name, *_ in config_mod._ANNOUNCED_DEFAULTS
        if record.levelno == logging.WARNING and record.message.startswith(f"No {name} ")
    ]


@pytest.mark.parametrize("attr_name", _ANNOUNCED_ATTRS)
def test_announced_default_warns_when_nothing_specifies_it(
    attr_name: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Each constraining default is announced when neither config nor command line sets it."""
    c = _fresh_config()
    with caplog.at_level(logging.WARNING, logger="cloud_tasks.common.config"):
        c.update_run_config_from_provider_config()
    assert _warned_attrs(caplog).count(attr_name) == 1


def test_announced_defaults_warn_once_each(caplog: pytest.LogCaptureFixture) -> None:
    """A run that specifies nothing is warned about every announced default and no more."""
    c = _fresh_config()
    with caplog.at_level(logging.WARNING, logger="cloud_tasks.common.config"):
        c.update_run_config_from_provider_config()
    assert _warned_attrs(caplog) == _ANNOUNCED_ATTRS


def test_announced_default_warning_names_its_value_and_option(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The warning says what the default is, what it does, and which option overrides it."""
    c = _fresh_config()
    with caplog.at_level(logging.WARNING, logger="cloud_tasks.common.config"):
        c.update_run_config_from_provider_config()
    messages = [r.message for r in caplog.records]
    warning = next(m for m in messages if m.startswith("No max_instances "))
    assert "10 instances" in warning
    assert "caps the pool at 10 instances however many tasks are queued" in warning
    assert "--max-instances" in warning


@pytest.mark.parametrize("attr_name", _ANNOUNCED_ATTRS)
def test_announced_default_silent_when_the_run_section_sets_it(
    attr_name: str, caplog: pytest.LogCaptureFixture
) -> None:
    """A value in the run section is an override, so its default is never applied."""
    c = _fresh_config()
    chosen = {name: value for name, value, *_ in config_mod._ANNOUNCED_DEFAULTS}[attr_name]
    setattr(c.run, attr_name, "ARM64" if attr_name == "architecture" else chosen + 1)
    with caplog.at_level(logging.WARNING, logger="cloud_tasks.common.config"):
        c.update_run_config_from_provider_config()
    assert attr_name not in _warned_attrs(caplog)


@pytest.mark.parametrize("attr_name", _ANNOUNCED_ATTRS)
def test_announced_default_silent_when_the_provider_section_sets_it(
    attr_name: str, caplog: pytest.LogCaptureFixture
) -> None:
    """A value in the provider section reaches the run section before the defaults do."""
    c = _fresh_config()
    chosen = {name: value for name, value, *_ in config_mod._ANNOUNCED_DEFAULTS}[attr_name]
    setattr(c.gcp, attr_name, "ARM64" if attr_name == "architecture" else chosen + 1)
    with caplog.at_level(logging.WARNING, logger="cloud_tasks.common.config"):
        c.update_run_config_from_provider_config()
    assert attr_name not in _warned_attrs(caplog)


@pytest.mark.parametrize("attr_name", _ANNOUNCED_ATTRS)
def test_announced_default_silent_when_the_command_line_sets_it(
    attr_name: str, caplog: pytest.LogCaptureFixture
) -> None:
    """A value passed on the command line is an override just as a configured one is."""
    c = _fresh_config()
    chosen = {name: value for name, value, *_ in config_mod._ANNOUNCED_DEFAULTS}[attr_name]
    c.overload_from_cli({attr_name: "ARM64" if attr_name == "architecture" else chosen + 1})
    with caplog.at_level(logging.WARNING, logger="cloud_tasks.common.config"):
        c.update_run_config_from_provider_config()
    assert attr_name not in _warned_attrs(caplog)


@pytest.mark.parametrize(
    "attr_name",
    [
        "min_instances",
        "cpus_per_task",
        "allow_cpu_wasting",
        "scaling_check_interval",
        "instance_termination_delay",
        "local_ssd_base_size",
        "boot_disk_base_size",
    ],
)
def test_defaults_that_are_not_constraints_are_silent(
    attr_name: str, caplog: pytest.LogCaptureFixture
) -> None:
    """A default that is the absence of a constraint, or a cadence, is applied without a word.

    Parameters:
        attr_name: The run option whose default should be applied silently.
        caplog: Captures the warnings the defaults would otherwise announce.
    """
    c = _fresh_config()
    with caplog.at_level(logging.WARNING, logger="cloud_tasks.common.config"):
        c.update_run_config_from_provider_config()
    messages = " ".join(r.message for r in caplog.records)
    assert attr_name not in messages


def test_announced_defaults_are_still_applied(caplog: pytest.LogCaptureFixture) -> None:
    """Announcing a default does not stop it from being the value the job runs under."""
    c = _fresh_config()
    with caplog.at_level(logging.WARNING, logger="cloud_tasks.common.config"):
        c.update_run_config_from_provider_config()
    assert c.run.max_instances == 10
    assert c.run.max_total_price_per_hour == 10
    assert c.run.max_runtime == 3600
    assert c.run.architecture == "X86_64"
    assert c.run.total_boot_disk_size == 10


# --- ProviderConfig, AWSConfig, GCPConfig, AzureConfig ---
def test_provider_config_fields():
    ProviderConfig(job_id="a-job", queue_name="a-queue", region="r", zone="z")
    AWSConfig(access_key="a", secret_key="b")
    GCPConfig(project_id="pid", credentials_file="cf", worker_service_account="sa")
    AzureConfig(subscription_id="sid", tenant_id="tid", client_id="cid", client_secret="cs")


@pytest.fixture
def config_obj():
    return Config(
        provider="GCP",
        aws=AWSConfig(),
        gcp=GCPConfig(project_id="pid", credentials_file="cf", worker_service_account="sa"),
        azure=AzureConfig(),
        run=RunConfig(),
    )


@pytest.mark.parametrize("provider", ["AWS", "GCP", "AZURE"])
def test_config_overload_from_cli(config_obj, provider):
    c = config_obj
    c.aws.region = "us-east-1"
    c.gcp.region = "us-east-2"
    c.azure.region = "us-east-3"
    c.aws.architecture = "x86_64"
    c.gcp.architecture = "x86_64"
    c.azure.architecture = "x86_64"
    c.aws.cpu_family = "Intel Sapphire Rapids"
    c.gcp.cpu_family = "Intel Cascade Lake"
    c.azure.cpu_family = "Intel Emerald Rapids"
    cli_args = {
        "provider": provider,
        "region": "us-west-1",
        "architecture": "arm64",
        "cpu_family": "Intel Haswell",
    }
    with patch.object(config_mod, "LOGGER") as mock_logger:
        c.overload_from_cli(cli_args)
        mock_logger.warning.assert_called()
    assert c.provider == provider
    match provider:
        case "AWS":
            assert c.aws.region == "us-west-1"
            assert c.aws.architecture == "ARM64"
            assert c.aws.cpu_family == "INTEL HASWELL"
        case "GCP":
            assert c.gcp.region == "us-west-1"
            assert c.gcp.architecture == "ARM64"
            assert c.gcp.cpu_family == "INTEL HASWELL"
        case "AZURE":
            assert c.azure.region == "us-west-1"
            assert c.azure.architecture == "ARM64"
            assert c.azure.cpu_family == "INTEL HASWELL"
    assert c.run.architecture == "ARM64"
    assert c.run.cpu_family == "INTEL HASWELL"

    # Now test capitalization after update_run_config_from_provider_config
    c.update_run_config_from_provider_config()
    match provider:
        case "AWS":
            assert c.aws.architecture == "ARM64"
            assert c.aws.cpu_family == "INTEL HASWELL"
        case "GCP":
            assert c.gcp.architecture == "ARM64"
            assert c.gcp.cpu_family == "INTEL HASWELL"
        case "AZURE":
            assert c.azure.architecture == "ARM64"
            assert c.azure.cpu_family == "INTEL HASWELL"
    assert c.run.architecture == "ARM64"
    assert c.run.cpu_family == "INTEL HASWELL"

    with patch.object(config_mod, "LOGGER") as mock_logger:
        c.overload_from_cli(cli_args)  # Repeat
        mock_logger.warning.assert_not_called()
    with patch.object(config_mod, "LOGGER") as mock_logger:
        c.overload_from_cli({})
        mock_logger.warning.assert_not_called()
        assert c.provider == provider
        match provider:
            case "AWS":
                assert c.aws.region == "us-west-1"
                assert c.aws.architecture == "ARM64"
                assert c.aws.cpu_family == "INTEL HASWELL"
            case "GCP":
                assert c.gcp.region == "us-west-1"
                assert c.gcp.architecture == "ARM64"
                assert c.gcp.cpu_family == "INTEL HASWELL"
            case "AZURE":
                assert c.azure.region == "us-west-1"
                assert c.azure.architecture == "ARM64"
                assert c.azure.cpu_family == "INTEL HASWELL"
        assert c.run.architecture == "ARM64"
        assert c.run.cpu_family == "INTEL HASWELL"


@pytest.mark.parametrize("provider", ["AWS", "GCP", "AZURE"])
def test_config_update_run_config_from_provider_config(config_obj, provider):
    c = config_obj
    c.provider = provider
    match provider:
        case "AWS":
            c.aws.min_cpu = 6
        case "GCP":
            c.gcp.min_cpu = 8
        case "AZURE":
            c.azure.min_cpu = 10
    # Overload when nothing was there before
    with patch.object(config_mod, "LOGGER") as mock_logger:
        c.update_run_config_from_provider_config()
        assert _override_warnings(mock_logger) == []
    match provider:
        case "AWS":
            assert c.run.min_cpu == 6
        case "GCP":
            assert c.run.min_cpu == 8
        case "AZURE":
            assert c.run.min_cpu == 10
    match provider:
        case "AWS":
            c.aws.min_cpu = 1
        case "GCP":
            c.gcp.min_cpu = 2
        case "AZURE":
            c.azure.min_cpu = 3
    # Overload when a value was already set
    with patch.object(config_mod, "LOGGER") as mock_logger:
        c.update_run_config_from_provider_config()
        assert len(_override_warnings(mock_logger)) == 1
    match provider:
        case "AWS":
            assert c.run.min_cpu == 1
        case "GCP":
            assert c.run.min_cpu == 2
        case "AZURE":
            assert c.run.min_cpu == 3
    # Test startup_script and startup_script_file conflict
    c.run.startup_script = "foo"
    match provider:
        case "AWS":
            c.aws.startup_script_file = "bar"
        case "GCP":
            c.gcp.startup_script_file = "bar"
        case "AZURE":
            c.azure.startup_script_file = "bar"
    with pytest.raises(ValueError) as exc_info:
        c.update_run_config_from_provider_config()
    assert "startup script" in str(exc_info.value).lower()
    assert "both" in str(exc_info.value).lower()
    # Test startup_script_file loads content
    c.run.startup_script = None
    c.run.startup_script_file = None
    match provider:
        case "AWS":
            c.aws.startup_script_file = "file.sh"
        case "GCP":
            c.gcp.startup_script_file = "file.sh"
        case "AZURE":
            c.azure.startup_script_file = "file.sh"
    with patch.object(config_mod, "FCPath", MagicMock()) as mfc:
        mfc.return_value.read_text.return_value = "script-content"
        c.update_run_config_from_provider_config()
        assert c.run.startup_script == "script-content"


def test_update_run_config_from_provider_config_none(config_obj):
    c = config_obj
    c.provider = None
    with pytest.raises(ValueError, match="Provider must be specified"):
        c.update_run_config_from_provider_config()


def test_update_run_config_from_provider_config_unsupported(config_obj):
    c = config_obj
    # Bypass pydantic validation to set an unsupported provider
    object.__setattr__(c, "provider", "FOOBAR")
    with pytest.raises(ValueError, match="Unsupported provider: FOOBAR"):
        c.update_run_config_from_provider_config()


@pytest.mark.parametrize("provider", ["AWS", "GCP", "AZURE"])
def test_config_validate_config(config_obj, provider):
    c = config_obj
    c.provider = None
    with pytest.raises(ValueError) as exc_info:
        c.validate_config()
    assert "Provider must be specified" in str(exc_info.value)
    with pytest.raises(pydantic.ValidationError):
        c.provider = "BAD"
    c.provider = provider
    c.validate_config()  # Should not raise


@pytest.mark.parametrize("provider", ["AWS", "GCP", "AZURE"])
def test_config_get_provider_config(config_obj, provider):
    import pydantic

    c = config_obj
    c.provider = provider
    match provider:
        case "AWS":
            c.aws.job_id = "jid"
            c.aws.queue_name = None
        case "GCP":
            c.gcp.job_id = "jid"
            c.gcp.queue_name = None
        case "AZURE":
            c.azure.job_id = "jid"
            c.azure.queue_name = None
    pc = c.get_provider_config()
    match provider:
        case "AWS":
            assert isinstance(pc, AWSConfig)
        case "GCP":
            assert isinstance(pc, GCPConfig)
        case "AZURE":
            assert isinstance(pc, AzureConfig)
    assert pc.queue_name == "jid"
    # Test missing provider_name
    c.provider = None
    with pytest.raises(ValueError) as exc_info:
        c.get_provider_config()
    msg = str(exc_info.value)
    assert "not provided" in msg or "Provider" in msg
    # Test unsupported provider
    with pytest.raises(pydantic.ValidationError):
        c.provider = "FOO"


def test_get_provider_config_unsupported(config_obj):
    c = config_obj
    # Bypass pydantic validation to set an unsupported provider
    object.__setattr__(c, "provider", "FOOBAR")
    with pytest.raises(ValueError, match="Unsupported provider: FOOBAR"):
        c.get_provider_config("FOOBAR")


@pytest.mark.parametrize("provider", ["AWS", "GCP", "AZURE"])
def test_config_get_provider_config_queue_name(config_obj, provider):
    c = config_obj
    c.provider = provider
    match provider:
        case "AWS":
            c.aws.job_id = "jid"
            c.aws.queue_name = None
        case "GCP":
            c.gcp.job_id = "jid"
            c.gcp.queue_name = None
        case "AZURE":
            c.azure.job_id = "jid"
            c.azure.queue_name = None
    pc = c.get_provider_config()
    assert pc.queue_name == "jid"
    # If queue_name is set, it should not be overwritten
    match provider:
        case "AWS":
            c.aws.queue_name = "qname"
        case "GCP":
            c.gcp.queue_name = "qname"
        case "AZURE":
            c.azure.queue_name = "qname"
    pc = c.get_provider_config()
    assert pc.queue_name == "qname"


# --- load_config ---
def test_load_config_file_gcp(tmp_path: Path) -> None:
    config_dict = {
        "provider": "gcp",
        "gcp": {"project_id": "pid", "credentials_file": "cf", "worker_service_account": "sa"},
        "aws": {},
        "azure": {},
        "run": {"architecture": "x86_64"},
    }
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)
    with patch.object(config_mod, "FCPath", lambda *a, **kw: file_path):
        cfg = load_config(str(file_path))
        assert cfg.gcp.project_id == "pid"
        # The renamed field has to survive the load; a regression that drops or misroutes it
        # would otherwise pass here
        assert cfg.gcp.worker_service_account == "sa"
        assert cfg.run.architecture == "x86_64"


def test_load_config_file_aws(tmp_path: Path) -> None:
    config_dict = {
        "provider": "aws",
        "aws": {"access_key": "ak", "secret_key": "sk"},
        "gcp": {},
        "azure": {},
        "run": {"architecture": "x86_64"},
    }
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)
    with patch.object(config_mod, "FCPath", lambda *a, **kw: file_path):
        cfg = load_config(str(file_path))
        assert cfg.aws.access_key == "ak"
        assert cfg.run.architecture == "x86_64"


def test_load_config_file_azure(tmp_path: Path) -> None:
    config_dict = {
        "provider": "azure",
        "azure": {
            "subscription_id": "sid",
            "tenant_id": "tid",
            "client_id": "cid",
            "client_secret": "cs",
        },
        "gcp": {},
        "aws": {},
        "run": {"architecture": "x86_64"},
    }
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)
    with patch.object(config_mod, "FCPath", lambda *a, **kw: file_path):
        cfg = load_config(str(file_path))
        assert cfg.azure.subscription_id == "sid"
        assert cfg.run.architecture == "x86_64"


def test_load_config_file_not_found():
    with pytest.raises(FileNotFoundError):
        load_config("/nonexistent/file.yaml")


def test_load_config_file_invalid_yaml(tmp_path: Path) -> None:
    file_path = tmp_path / "bad.yaml"
    with open(file_path, "w") as f:
        f.write("- just\n- a\n- list\n")
    with patch.object(config_mod, "FCPath", lambda *a, **kw: file_path):
        with pytest.raises(ValueError) as exc_info:
            load_config(str(file_path))
        err_msg = str(exc_info.value).lower()
        assert "dictionary" in err_msg


def test_load_config_no_file():
    cfg = load_config(None)
    assert isinstance(cfg, Config)


@pytest.mark.parametrize("provider", ["AWS", "GCP", "AZURE"])
def test_load_config_relative_paths(tmp_path, provider):
    # Simulate config file with relative startup_script_file
    config_dict = {
        "provider": provider,
        "run": {
            "startup_script_file": "script-RUN.sh",
        },
        "gcp": {
            "project_id": "pid",
            "credentials_file": "cf",
            "worker_service_account": "sa",
            "startup_script_file": "script-GCP.sh",
        },
        "aws": {
            "access_key": "ak",
            "secret_key": "sk",
            "startup_script_file": "script-AWS.sh",
        },
        "azure": {
            "subscription_id": "sid",
            "tenant_id": "tid",
            "client_id": "cid",
            "client_secret": "cs",
            "startup_script_file": "script-AZURE.sh",
        },
    }
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)
    script_path = tmp_path / f"script-{provider}.sh"
    script_path.write_text("echo hi")
    print(file_path)
    print(script_path)
    cfg = load_config(str(file_path))
    print(cfg)
    cfg.update_run_config_from_provider_config()
    assert cfg.run.startup_script == "echo hi"
    assert cfg.aws.startup_script_file == str(tmp_path / "script-AWS.sh")
    assert cfg.gcp.startup_script_file == str(tmp_path / "script-GCP.sh")
    assert cfg.azure.startup_script_file == str(tmp_path / "script-AZURE.sh")


def test_load_config_instance_types_str_to_list(tmp_path: Path) -> None:
    config_dict = {
        "provider": "gcp",
        "gcp": {"instance_types": "n1-standard-1"},
        "aws": {"instance_types": "t2.micro"},
        "azure": {"instance_types": "Standard_B1s"},
        "run": {},
    }
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)
    cfg = load_config(str(file_path))
    assert cfg.gcp.instance_types == ["n1-standard-1"]
    assert cfg.aws.instance_types == ["t2.micro"]
    assert cfg.azure.instance_types == ["Standard_B1s"]


def test_load_config_instance_types_str_to_list_edge_cases(tmp_path: Path) -> None:
    # Just a string
    config_dict = {
        "provider": "gcp",
        "gcp": {"instance_types": "n1-standard-1"},
        "aws": {"instance_types": "t2.micro"},
        "azure": {"instance_types": "Standard_B1s"},
        "run": {},
    }
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)
    cfg = load_config(str(file_path))
    assert cfg.gcp.instance_types == ["n1-standard-1"]
    assert cfg.aws.instance_types == ["t2.micro"]
    assert cfg.azure.instance_types == ["Standard_B1s"]
    # Already a list
    config_dict = {
        "provider": "gcp",
        "gcp": {"instance_types": ["n1-standard-1"]},
        "aws": {"instance_types": ["t2.micro"]},
        "azure": {"instance_types": ["Standard_B1s"]},
        "run": {},
    }
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)
    cfg = load_config(str(file_path))
    assert cfg.gcp.instance_types == ["n1-standard-1"]
    assert cfg.aws.instance_types == ["t2.micro"]
    assert cfg.azure.instance_types == ["Standard_B1s"]
    # Missing instance_types
    config_dict = {
        "provider": "gcp",
        "gcp": {},
        "aws": {},
        "azure": {},
        "run": {},
    }
    file_path2 = tmp_path / "config2.yaml"
    with open(file_path2, "w") as f:
        yaml.safe_dump(config_dict, f)
    cfg = load_config(str(file_path2))
    assert cfg.gcp.instance_types is None
    assert cfg.aws.instance_types is None
    assert cfg.azure.instance_types is None


def test_load_config_boot_disk_types_str_to_list_edge_cases(tmp_path: Path) -> None:
    # Just a string
    config_dict = {
        "provider": "gcp",
        "gcp": {"boot_disk_types": "ssd"},
        "aws": {"boot_disk_types": "gp2"},
        "azure": {"boot_disk_types": "Premium_LRS"},
        "run": {},
    }
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)
    cfg = load_config(str(file_path))
    assert cfg.gcp.boot_disk_types == ["ssd"]
    assert cfg.aws.boot_disk_types == ["gp2"]
    assert cfg.azure.boot_disk_types == ["Premium_LRS"]  # Already a list
    config_dict = {
        "provider": "gcp",
        "gcp": {"boot_disk_types": ["ssd"]},
        "aws": {"boot_disk_types": ["gp2"]},
        "azure": {"boot_disk_types": ["Premium_LRS"]},
        "run": {},
    }
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)
    cfg = load_config(str(file_path))
    assert cfg.gcp.boot_disk_types == ["ssd"]
    assert cfg.aws.boot_disk_types == ["gp2"]
    assert cfg.azure.boot_disk_types == ["Premium_LRS"]
    # Missing boot_disk_types
    config_dict = {
        "provider": "gcp",
        "gcp": {},
        "aws": {},
        "azure": {},
        "run": {},
    }
    file_path2 = tmp_path / "config2.yaml"
    with open(file_path2, "w") as f:
        yaml.safe_dump(config_dict, f)
    cfg = load_config(str(file_path2))
    assert cfg.gcp.boot_disk_types is None
    assert cfg.aws.boot_disk_types is None
    assert cfg.azure.boot_disk_types is None


def test_config_overload_from_cli_aws_warning(config_obj):
    c = config_obj
    c.provider = "AWS"
    c.aws.region = "us-east-1"
    cli_args = {"region": "us-west-1"}
    with patch.object(config_mod, "LOGGER") as mock_logger:
        c.overload_from_cli(cli_args)
        mock_logger.warning.assert_called_with("overriding aws.region=us-east-1 with CLI=us-west-1")
    assert c.aws.region == "us-west-1"


def test_config_overload_from_cli_gcp_warning(config_obj):
    c = config_obj
    c.provider = "GCP"
    c.gcp.region = "us-east1"
    cli_args = {"region": "us-west1"}
    with patch.object(config_mod, "LOGGER") as mock_logger:
        c.overload_from_cli(cli_args)
        mock_logger.warning.assert_called_with("overriding gcp.region=us-east1 with CLI=us-west1")
    assert c.gcp.region == "us-west1"


def test_config_overload_from_cli_azure_warning(config_obj):
    c = config_obj
    c.provider = "AZURE"
    c.azure.region = "eastus"
    cli_args = {"region": "westus"}
    with patch.object(config_mod, "LOGGER") as mock_logger:
        c.overload_from_cli(cli_args)
        mock_logger.warning.assert_called_with("overriding azure.region=eastus with CLI=westus")
    assert c.azure.region == "westus"


def test_config_overload_from_cli_no_warning(config_obj):
    c = config_obj
    c.provider = "AWS"
    c.aws.region = None
    cli_args = {"region": "us-west-1"}
    with patch.object(config_mod, "LOGGER") as mock_logger:
        c.overload_from_cli(cli_args)
        mock_logger.warning.assert_not_called()
    assert c.aws.region == "us-west-1"


def test_config_overload_from_cli_run_warning(config_obj):
    c = config_obj
    c.run.min_instances = 1
    cli_args = {"min_instances": 2}
    with patch.object(config_mod, "LOGGER") as mock_logger:
        c.overload_from_cli(cli_args)
        mock_logger.warning.assert_called_with("overriding run.min_instances=1 with CLI=2")
    assert c.run.min_instances == 2


def test_boot_disk_types_capitalization(config_obj):
    c = config_obj
    c.run.boot_disk_types = "SSD"
    c.update_run_config_from_provider_config()
    assert c.run.boot_disk_types == ["ssd"]

    # Test single string - should be converted to a list with one element
    c.run.boot_disk_types = "SSD"
    # First convert to list like load_config does
    if isinstance(c.run.boot_disk_types, str):
        c.run.boot_disk_types = [c.run.boot_disk_types]
    c.update_run_config_from_provider_config()
    assert isinstance(c.run.boot_disk_types, list)
    assert c.run.boot_disk_types == ["ssd"]

    # Test list of strings
    c.run.boot_disk_types = ["SSD", "HDD", "NVMe"]
    c.update_run_config_from_provider_config()
    assert c.run.boot_disk_types == ["ssd", "hdd", "nvme"]

    # Test provider override
    c.gcp.boot_disk_types = ["SSD", "HDD"]
    c.update_run_config_from_provider_config()
    assert c.run.boot_disk_types == ["ssd", "hdd"]

    # Test None value
    c.run.boot_disk_types = None
    c.gcp.boot_disk_types = None  # Make sure provider config is also None
    c.update_run_config_from_provider_config()
    assert c.run.boot_disk_types is None

    # Test empty list
    c.run.boot_disk_types = []
    c.update_run_config_from_provider_config()
    assert c.run.boot_disk_types == []


def test_runconfig_keepalive_fields() -> None:
    """RunConfig validates the keep-alive options.

    Covers: positive values are accepted; all four fields default to None (downstream
    code substitutes the built-in defaults); the two timeouts and the startup failure
    limit accept 0 (which disables that check) but reject negative values;
    keepalive_interval must be strictly positive (0 and negatives are rejected).
    """
    config = RunConfig(keepalive_interval=45, keepalive_startup_timeout=600, keepalive_timeout=300)
    assert config.keepalive_interval == 45
    assert config.keepalive_startup_timeout == 600
    assert config.keepalive_timeout == 300

    # Defaults are None (use built-in defaults downstream)
    config = RunConfig()
    assert config.keepalive_interval is None
    assert config.keepalive_startup_timeout is None
    assert config.keepalive_timeout is None

    # Timeouts may be 0 (disabled), but the interval must be positive
    config = RunConfig(keepalive_startup_timeout=0, keepalive_timeout=0)
    assert config.keepalive_startup_timeout == 0
    assert config.keepalive_timeout == 0
    with pytest.raises(ValueError):
        RunConfig(keepalive_interval=0)
    with pytest.raises(ValueError):
        RunConfig(keepalive_startup_timeout=-1)
    with pytest.raises(ValueError):
        RunConfig(keepalive_timeout=-1)

    # The startup failure limit defaults to None, accepts 0 (no limit), rejects negatives
    assert RunConfig().keepalive_max_startup_failures is None
    assert RunConfig(keepalive_max_startup_failures=0).keepalive_max_startup_failures == 0
    assert RunConfig(keepalive_max_startup_failures=7).keepalive_max_startup_failures == 7
    with pytest.raises(
        ValueError, match=r"keepalive_max_startup_failures\n.*greater than or equal to 0"
    ):
        RunConfig(keepalive_max_startup_failures=-1)


def test_runconfig_max_memory_allowed_per_task() -> None:
    """RunConfig accepts max_memory_allowed_per_task and rejects non-positive values."""
    config = RunConfig(max_memory_allowed_per_task=2.5)
    assert config.max_memory_allowed_per_task == 2.5

    # Default is None (no limit)
    config = RunConfig()
    assert config.max_memory_allowed_per_task is None

    with pytest.raises(ValueError):
        RunConfig(max_memory_allowed_per_task=0)
    with pytest.raises(ValueError):
        RunConfig(max_memory_allowed_per_task=-1)


def test_load_config_zone_str_to_list(tmp_path: Path) -> None:
    """One zone is as valid as several, and both arrive as a list."""
    config_dict = {
        "provider": "gcp",
        "gcp": {"zone": "us-central1-a"},
        "aws": {"zone": "us-east-1a"},
        "azure": {"zone": "eastus-1"},
        "run": {},
    }
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)
    cfg = load_config(str(file_path))
    assert cfg.gcp.zone == ["us-central1-a"]
    assert cfg.aws.zone == ["us-east-1a"]
    assert cfg.azure.zone == ["eastus-1"]


def test_load_config_zone_list_is_left_alone(tmp_path: Path) -> None:
    """Several zones keep their configured order, which is the order they are tried in."""
    config_dict = {
        "provider": "gcp",
        "gcp": {"zone": ["us-central1-c", "us-central1-a"]},
        "run": {},
    }
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)
    cfg = load_config(str(file_path))
    assert cfg.gcp.zone == ["us-central1-c", "us-central1-a"]


def test_load_config_zone_absent_stays_none(tmp_path: Path) -> None:
    """No zone means the whole region is available, which is not the same as an empty list."""
    config_dict = {"provider": "gcp", "gcp": {}, "run": {}}
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)
    cfg = load_config(str(file_path))
    assert cfg.gcp.zone is None


def test_empty_zone_list_is_rejected(tmp_path: Path) -> None:
    """An empty list says nothing; None already means "anywhere in the region".

    Parameters:
        tmp_path: Directory to write the configuration file into.
    """
    config_dict = {"provider": "gcp", "gcp": {"zone": []}, "run": {}}
    file_path = tmp_path / "config.yaml"
    with open(file_path, "w") as f:
        yaml.safe_dump(config_dict, f)

    with pytest.raises(pydantic.ValidationError):
        load_config(str(file_path))
