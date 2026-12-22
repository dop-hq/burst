"""Entry-point registry and contract version checking for dop-burst backend plugins."""

from __future__ import annotations

from importlib.metadata import EntryPoint, entry_points
from typing import Any, cast

from dop_burst.protocols import CONTRACT_VERSION, BurstBackend

BACKEND_GROUP = "dop.burst.backends"


class ContractMismatch(RuntimeError):
    """A backend plugin declares no contract version or an incompatible one."""


class UnknownBackendError(RuntimeError):
    """Requested burst backend is not installed."""


def _parse_version(text: str) -> tuple[int, int] | None:
    major, dot, minor = text.partition(".")
    if not dot or not major.isdigit() or not minor.isdigit():
        return None
    return int(major), int(minor)


def contract_compatible(declared: str) -> bool:
    """True when `declared` has the same major version and a minor version <= core's."""
    adapter = _parse_version(declared)
    core = _parse_version(CONTRACT_VERSION)
    assert core is not None
    return adapter is not None and adapter[0] == core[0] and adapter[1] <= core[1]


def check_contract(name: str, backend: object) -> str:
    """Validate `backend.contract_version` against `CONTRACT_VERSION`."""
    declared = getattr(backend, "contract_version", None)
    if not isinstance(declared, str):
        raise ContractMismatch(
            f"burst backend '{name}' declares no contract_version; "
            f"dop-burst core is at contract {CONTRACT_VERSION}"
        )
    if not contract_compatible(declared):
        raise ContractMismatch(
            f"burst backend '{name}' is built against contract {declared}, "
            f"dop-burst core is at contract {CONTRACT_VERSION}"
        )
    return declared


def _installed_entry_points() -> dict[str, EntryPoint]:
    return {ep.name: ep for ep in entry_points(group=BACKEND_GROUP)}


def available_backends() -> list[str]:
    """Sorted names of installed burst backends."""
    return sorted(_installed_entry_points())


def load_backend(name: str) -> BurstBackend:
    """Instantiate and contract-check the named burst backend plugin."""
    eps = _installed_entry_points()
    ep = eps.get(name)
    if ep is None:
        installed = ", ".join(sorted(eps)) or "none"
        raise UnknownBackendError(
            f"unknown burst backend '{name}' (installed: {installed}); "
            f"install the extra `dop-burst[{name}]`"
        )
    loaded: Any = ep.load()
    instance = loaded() if callable(loaded) else loaded
    check_contract(name, instance)
    return cast(BurstBackend, instance)
