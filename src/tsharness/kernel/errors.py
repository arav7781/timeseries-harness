"""Error types shared across the harness."""

from __future__ import annotations


class HarnessError(Exception):
    """Base class for harness errors. ``code`` is a stable, machine-readable identifier."""

    code: str = "HARNESS_ERROR"

    def __init__(self, message: str, *, code: str | None = None):
        super().__init__(message)
        if code:
            self.code = code


class ServiceNotFound(HarnessError):
    code = "SERVICE_NOT_FOUND"


class DuplicateService(HarnessError):
    code = "DUPLICATE_SERVICE"


class PluginLoadError(HarnessError):
    code = "PLUGIN_LOAD_ERROR"


class ConfigError(HarnessError):
    code = "CONFIG_ERROR"


class ToolError(HarnessError):
    code = "TOOL_ERROR"


class ApprovalError(HarnessError):
    """Raised when an ``ask`` decision is not approved (APPROVAL_REJECTED / _CANCELLED / _UNAVAILABLE)."""

    code = "APPROVAL_REJECTED"


class ArtifactNotFound(HarnessError):
    code = "ARTIFACT_NOT_FOUND"


class ConnectorError(HarnessError):
    code = "CONNECTOR_ERROR"


class MissingExtra(HarnessError):
    """A plugin needs an optional dependency that is not installed."""

    code = "MISSING_EXTRA"

    def __init__(self, package: str, extra: str):
        super().__init__(
            f"Optional dependency '{package}' is not installed. Install it with: "
            f"uv pip install 'tsharness[{extra}]'  (or pip install 'tsharness[{extra}]')"
        )
