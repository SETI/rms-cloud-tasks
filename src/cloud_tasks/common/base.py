"""
Base interfaces for the multi-cloud task processing system.
"""

from abc import ABC, abstractmethod
from typing import Any


class IncompleteInstanceListError(RuntimeError):
    """Some of the places a provider keeps instances could not be listed.

    The instances that could be listed are kept, so that a caller for whom a partial list
    is better than none, such as one cleaning up at the end of a job, can still use it.

    Attributes:
        instances: The instance dictionaries from the places that could be listed.
        failures: Each place (for example, a zone) that could not be listed, mapped to the
            exception that listing it raised.
    """

    def __init__(self, instances: list[dict[str, Any]], failures: dict[str, Exception]):
        """Record what was and wasn't listed.

        Parameters:
            instances: The instance dictionaries from the places that could be listed.
            failures: Each place that could not be listed, mapped to its exception.
        """
        detail = "; ".join(f"{place}: {error}" for place, error in failures.items())
        super().__init__(f"Could not list instances in {len(failures)} place(s): {detail}")
        self.instances = instances
        self.failures = failures


class CloudProvider(ABC):
    """Base interface for cloud provider operations."""

    @abstractmethod
    async def initialize(self, config: dict[str, Any]) -> None:
        """
        Initialize the cloud provider with configuration.

        Parameters:
            config: Provider configuration options (e.g. credentials, region).

        Returns:
            None.
        """
        pass  # pragma: no cover

    @abstractmethod
    async def validate_credentials(self) -> bool:
        """Validate that the provided credentials are valid."""
        pass  # pragma: no cover
