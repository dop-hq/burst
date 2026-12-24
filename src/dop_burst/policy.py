"""Unified local policy reader and runtime dial for `burst:` in `~/.config/dop/policy.yaml`."""

from __future__ import annotations

import fcntl
import json
import math
import os
import re
import subprocess
import tempfile
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError

BurstMode = Literal["always", "when-busy", "never"]
PartPlace = Literal["local", "remote"]

DOP_POLICY_ENV = "DOP_POLICY"
DOP_BURST_ENV = "DOP_BURST"
PROFILE_ENV = "DOP_BURST_PROFILE"
CPUS_ENV = "DOP_BURST_CPUS"
DAILY_USD_ENV = "DOP_BURST_DAILY_USD"
WEEKLY_USD_ENV = "DOP_BURST_WEEKLY_USD"
MONTHLY_USD_ENV = "DOP_BURST_MONTHLY_USD"

DEFAULT_DOP_POLICY_PATH = Path.home() / ".config" / "dop" / "policy.yaml"
FALLBACK_DOPFLOW_POLICY_PATH = Path.home() / ".config" / "dopflow" / "policy.yaml"

POLICY_STATE_FILE = "policy-state.json"
_VALID_MODES: tuple[str, ...] = ("always", "when-busy", "never")
_VALID_PLACES: tuple[str, ...] = ("local", "remote")


class PolicyStateError(ValueError):
    """`policy-state.json` exists, but its profile and overrides cannot be read."""


class PolicyError(ValueError):
    """`policy.yaml` cannot be read, or its `burst:` section is invalid. The message is one line."""


class CostLimits(BaseModel):
    """Spend limits in USD for one burst target."""

    model_config = ConfigDict(extra="forbid")

    day_usd: float = Field(default=3.0, ge=0.0, allow_inf_nan=False)
    week_usd: float = Field(default=10.0, ge=0.0, allow_inf_nan=False)
    month_usd: float = Field(default=35.0, ge=0.0, allow_inf_nan=False)


class CostLimitsOverride(BaseModel):
    """Partial spend-limit overrides in a profile."""

    model_config = ConfigDict(extra="forbid")

    day_usd: float | None = Field(default=None, ge=0.0, allow_inf_nan=False)
    week_usd: float | None = Field(default=None, ge=0.0, allow_inf_nan=False)
    month_usd: float | None = Field(default=None, ge=0.0, allow_inf_nan=False)


class TargetPolicy(BaseModel):
    """One named remote burst target (e.g. `gcp-ultra`, `my-vps`, `rwx-reserve`)."""

    model_config = ConfigDict(extra="forbid")

    backend: str
    opt_in: bool = False
    cpus: int = Field(default=4, ge=1)
    memory_gib: int = Field(default=8, ge=1)
    timeout_minutes: int = Field(default=30, ge=1)
    allowed_origins: list[str] = Field(default_factory=list)
    limits: CostLimits = Field(default_factory=CostLimits)
    options: dict[str, Any] = Field(default_factory=dict)


class BurstRoute(BaseModel):
    """Ordered fallback preference across burst targets."""

    model_config = ConfigDict(extra="forbid")

    mode: BurstMode = "when-busy"
    prefer: list[str] = Field(default_factory=list)


class BurstProfile(BaseModel):
    """Named preset overlaying base `burst:` routing, sizing, parts, and spend limits."""

    model_config = ConfigDict(extra="forbid")

    under_minutes: float | None = Field(default=None, ge=0.0)
    local_workers: int | None = Field(default=None, ge=1)
    default_route: str | None = None
    cpus: int | None = Field(default=None, ge=1)
    memory_gib: int | None = Field(default=None, ge=1)
    limits: CostLimitsOverride | None = None
    routes: dict[str, BurstRoute | BurstMode] = Field(default_factory=dict)
    parts: dict[str, PartPlace] = Field(default_factory=dict)
    workers: dict[str, int] = Field(default_factory=dict)
    small_below: dict[str, int] = Field(default_factory=dict)
    small_least: int | None = Field(default=None, ge=1)


class BurstPolicy(BaseModel):
    """The `burst:` section of `policy.yaml`."""

    model_config = ConfigDict(extra="forbid")

    under_minutes: float = Field(default=3.0, ge=0.0)
    local_workers: int = Field(default=5, ge=1)
    default_route: str = "default"
    default_profile: str | None = None
    profiles: dict[str, BurstProfile] = Field(default_factory=dict)
    parts: dict[str, PartPlace] = Field(default_factory=dict)
    workers: dict[str, int] = Field(default_factory=dict)
    small_below: dict[str, int] = Field(default_factory=dict)
    small_least: int = Field(default=2, ge=1)
    targets: dict[str, TargetPolicy] = Field(default_factory=dict)
    routes: dict[str, BurstRoute] = Field(default_factory=dict)
    split: dict[str, Annotated[int, Field(ge=1)]] = Field(default_factory=dict)


class PolicyState(BaseModel):
    """Persisted runtime dial state under `<cache_dir>/policy-state.json`."""

    model_config = ConfigDict(extra="forbid")

    profile: str | None = None
    profile_until: float | None = None
    overrides: dict[str, Any] = Field(default_factory=dict)


@dataclass(frozen=True)
class EffectivePolicy:
    """Resolved policy after applying active profile, stored overrides, and env overrides."""

    policy: BurstPolicy
    profile: str | None = None
    profile_from: Literal["env", "stored", "default", "none"] = "none"
    overrides: dict[str, Any] = field(default_factory=dict)
    broken_reason: str | None = None
    env_problems: list[str] = field(default_factory=list)
    override_sources: dict[str, str] = field(default_factory=dict)


_GIT_NETWORK_SCHEMES = frozenset({"http", "https", "ssh", "git", "git+ssh", "ssh+git"})
_GIT_HOST = re.compile(r"(\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9._-]+)(:[0-9]+)?")


def _split_git_origin(url: str) -> tuple[str, str, str] | None:
    """Split a network git remote into `(scheme, host, path)`, leaving its user part out.

    The scheme of the `[user@]host:path` form is `ssh`. A local path, an unknown scheme, and a
    URL whose user part cannot be told apart from host and path give None.
    """
    scheme, sep, rest = url.strip().partition("://")
    if sep:
        scheme = scheme.lower()
        authority, _, path = rest.partition("/")
        host = authority.rpartition("@")[2]
    else:
        scheme, rest = "ssh", scheme
        first = rest.partition("/")[0]
        if ":" not in first:
            return None
        host, _, path = rest[first.rfind("@") + 1 :].partition(":")
    # An `@` here is what an unencoded `/` in a password leaves behind, and a `?` or `#` in that
    # password must not cut it off before this check.
    if scheme not in _GIT_NETWORK_SCHEMES or "@" in path:
        return None
    path = path.partition("?")[0].partition("#")[0].strip("/")
    # The path goes into RWX definitions, which expand `${{ ... }}`.
    if not path or " " in path or not path.isprintable() or "${{" in path:
        return None
    if not _GIT_HOST.fullmatch(host):
        return None
    return scheme, host, path


def https_clone_url(url: str) -> str | None:
    """Rewrite a git remote as an HTTPS clone URL that carries no user name or token.

    Args:
        url: A remote as `git remote get-url` prints it.

    Returns:
        `https://<host>/<path>`, or None when `url` names no network remote that can be read
        without doubt, such as a local path.
    """
    parts = _split_git_origin(url)
    if parts is None:
        return None
    scheme, host, path = parts
    # The port of an SSH remote says nothing about the port HTTPS listens on.
    if scheme not in ("http", "https"):
        host = re.sub(r":[0-9]+$", "", host)
    return f"https://{host}/{path}"


def normalize_git_origin(url: str) -> str:
    """Normalize SSH/HTTPS git remote URLs to `<host>/<path>` (lowercase, no `.git`)."""
    cleaned = url.strip().rstrip("/")
    if cleaned.endswith(".git"):
        cleaned = cleaned[:-4]
    cleaned = cleaned.rstrip("/")
    # An entry such as `host:3000/me/repo` carries a port, not an SSH path.
    if "://" in cleaned or "@" in cleaned:
        parts = _split_git_origin(cleaned)
        if parts is not None:
            return f"{parts[1]}/{parts[2]}".lower()
    return cleaned.lower()


def _printable_origin(url: str) -> str:
    """Name a git remote in a message without any user name or token in it."""
    parts = _split_git_origin(url)
    if parts is not None:
        return f"{parts[1]}/{parts[2]}"
    return "(unreadable URL)" if "@" in url else url


def check_allowed_origin(cwd: Path, allowed: Sequence[str]) -> tuple[bool, str | None]:
    """Check whether `cwd`'s git `origin` remote is permitted by `allowed`."""
    if not allowed or "*" in allowed:
        return True, None
    proc = subprocess.run(
        ["git", "remote", "get-url", "origin"],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        return False, "no git origin remote"
    raw = proc.stdout.strip()
    norm = normalize_git_origin(raw)
    allowed_norm = {normalize_git_origin(entry) for entry in allowed}
    if norm in allowed_norm:
        return True, None
    return False, f"origin {_printable_origin(raw)} not in allowed_origins"


def default_burst_policy() -> BurstPolicy:
    """Safe default burst policy with no hardcoded cloud targets or project IDs."""
    return BurstPolicy(
        under_minutes=3.0,
        local_workers=5,
        default_route="default",
        targets={},
        routes={
            "default": BurstRoute(mode="when-busy", prefer=[]),
        },
    )


def resolve_policy_path(
    explicit: Path | None = None, env: dict[str, str] | None = None
) -> Path | None:
    """Find the active `policy.yaml` path, or None if none exists."""
    e = env if env is not None else dict(os.environ)
    if explicit is not None:
        return explicit
    env_path = e.get(DOP_POLICY_ENV)
    if env_path:
        return Path(env_path).expanduser()
    if DEFAULT_DOP_POLICY_PATH.is_file():
        return DEFAULT_DOP_POLICY_PATH
    if FALLBACK_DOPFLOW_POLICY_PATH.is_file():
        return FALLBACK_DOPFLOW_POLICY_PATH
    return None


def _apply_limit_overrides(
    policy: BurstPolicy,
    limit_updates: dict[str, float],
) -> BurstPolicy:
    if not limit_updates:
        return policy
    updated_targets: dict[str, TargetPolicy] = {}
    for name, target in policy.targets.items():
        new_limits = target.limits.model_copy(update=limit_updates)
        updated_targets[name] = target.model_copy(update={"limits": new_limits})
    return policy.model_copy(update={"targets": updated_targets})


def _apply_env_overrides(policy: BurstPolicy, env: dict[str, str]) -> BurstPolicy:
    overrides: dict[str, float] = {}
    for env_key, field_name in (
        (DAILY_USD_ENV, "day_usd"),
        (WEEKLY_USD_ENV, "week_usd"),
        (MONTHLY_USD_ENV, "month_usd"),
    ):
        raw = env.get(env_key)
        if raw is None or raw == "":
            continue
        try:
            val = float(raw)
        except ValueError:
            continue
        if math.isfinite(val) and val >= 0.0:
            overrides[field_name] = val

    return _apply_limit_overrides(policy, overrides)


def _policy_problem(exc: Exception) -> str:
    """Say in one line what is wrong with a policy, without quoting its content."""
    if isinstance(exc, ValidationError):
        return "; ".join(
            f"{'.'.join(['burst', *map(str, error['loc'])])}: {error['msg']}"
            for error in exc.errors()
        )
    if isinstance(exc, yaml.MarkedYAMLError) and exc.problem_mark is not None:
        return f"{exc.problem} (line {exc.problem_mark.line + 1})"
    return " ".join(str(exc).split())


def load_burst_policy(
    explicit: Path | None = None,
    env: dict[str, str] | None = None,
) -> tuple[BurstPolicy, Path | None]:
    """Load the `burst:` section from `policy.yaml`, falling back to defaults when absent.

    Raises:
        PolicyError: If the file exists but cannot be read, parsed, or validated.
    """
    e = env if env is not None else dict(os.environ)
    path = resolve_policy_path(explicit, env=e)
    if path is None or not path.is_file():
        return _apply_env_overrides(default_burst_policy(), e), path

    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        if raw is not None and not isinstance(raw, dict):
            raise ValueError("the file must contain a YAML mapping")
        burst_section = None if raw is None else raw.get("burst")
        if burst_section is None:
            return _apply_env_overrides(default_burst_policy(), e), path
        parsed = BurstPolicy.model_validate(burst_section)
    except (OSError, ValueError, yaml.YAMLError) as exc:
        raise PolicyError(f"invalid policy {path}: {_policy_problem(exc)}") from exc
    return _apply_env_overrides(parsed, e), path


def policy_state_path(cache_dir: Path) -> Path:
    """Return the path to the persisted runtime dial state file."""
    return cache_dir / POLICY_STATE_FILE


def read_policy_state(cache_dir: Path) -> PolicyState:
    """Read `policy-state.json`, without a profile whose `profile_until` has passed.

    Raises:
        PolicyStateError: If the file exists but it, or one of its overrides, cannot be read.
            Its overrides may lower a limit, so no caller may go on as if there were none.
    """
    path = policy_state_path(cache_dir)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        state = PolicyState.model_validate(raw)
        for key, value in state.overrides.items():
            parse_override_value(_normalize_override_key(key), str(value))
    except FileNotFoundError:
        return PolicyState()
    except (OSError, ValueError) as exc:
        why = str(exc).splitlines()[0]
        raise PolicyStateError(
            f"unreadable policy state {path} ({why}); --reset-policy clears it"
        ) from exc
    if state.profile_until is not None and state.profile_until <= time.time():
        return state.model_copy(update={"profile": None, "profile_until": None})
    return state


def _write_policy_state(cache_dir: Path, state: PolicyState) -> None:
    path = policy_state_path(cache_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(".lock")
    with lock_path.open("a", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            fd, tmp_name = tempfile.mkstemp(prefix=".policy-state-", dir=str(path.parent))
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    fh.write(state.model_dump_json(indent=2) + "\n")
                    fh.flush()
                os.replace(tmp_name, path)
            except BaseException:
                Path(tmp_name).unlink(missing_ok=True)
                raise
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


def _parse_amount(key: str, raw: str) -> float:
    val = float(raw)
    if not math.isfinite(val):
        raise ValueError(f"{key} must be a finite number, got {raw}")
    return val


def parse_override_value(key: str, raw: str) -> Any:
    """Parse and validate a CLI override string for `set_policy_override`."""
    k = key.strip()
    v = raw.strip()
    if k in {"day", "day_usd", "week", "week_usd", "month", "month_usd"}:
        val = _parse_amount(k, v)
        if val < 0.0:
            raise ValueError(f"{k} must be >= 0, got {raw}")
        return val
    if k in {"under", "under_minutes"}:
        if v.lower() == "none":
            return 0.0
        val = _parse_amount(k, v)
        if val < 0.0:
            raise ValueError(f"{k} must be >= 0 or 'none', got {raw}")
        return val
    if k in {"cpus", "memory_gib", "local_workers", "budget", "small_least"}:
        num = int(v)
        if num < 1:
            raise ValueError(f"{k} must be an integer >= 1, got {raw}")
        return num
    if k.startswith("workers:") or k.startswith("small_below:") or k == "small_below":
        num = int(v)
        if num < 1:
            raise ValueError(f"{k} must be an integer >= 1, got {raw}")
        return num
    if k.startswith("route:") or k in {"verify", "full", "related", "test", "e2e", "default"}:
        if v not in _VALID_MODES:
            raise ValueError(f"{k} must be one of {', '.join(_VALID_MODES)}, got '{raw}'")
        return v
    if k.startswith("part:") or ":" in k:
        if v not in _VALID_PLACES:
            raise ValueError(f"{k} must be 'local' or 'remote', got '{raw}'")
        return v
    raise ValueError(f"unknown override key '{k}'")


def _normalize_override_key(key: str) -> str:
    aliases = {
        "day": "day_usd",
        "week": "week_usd",
        "month": "month_usd",
        "under": "under_minutes",
        "budget": "local_workers",
        "small-least": "small_least",
    }
    k = key.strip()
    if k in aliases:
        return aliases[k]
    if k == "small-below":
        return "small_below:default"
    if k.startswith("small-below:"):
        return f"small_below:{k.split(':', 1)[1]}"
    return k


def _apply_override_map(policy: BurstPolicy, overrides: dict[str, Any]) -> BurstPolicy:
    routes = dict(policy.routes)
    parts = dict(policy.parts)
    workers = dict(policy.workers)
    small_below = dict(policy.small_below)
    targets = dict(policy.targets)
    under_minutes = policy.under_minutes
    local_workers = policy.local_workers
    small_least = policy.small_least
    limit_updates: dict[str, float] = {}
    target_cpus: int | None = None
    target_mem: int | None = None

    for raw_key, value in overrides.items():
        key = _normalize_override_key(raw_key)
        if key in {"day_usd", "week_usd", "month_usd"}:
            limit_updates[key] = float(value)
        elif key == "under_minutes":
            under_minutes = float(value)
        elif key == "local_workers":
            local_workers = int(value)
        elif key == "small_least":
            small_least = int(value)
        elif key == "cpus":
            target_cpus = int(value)
        elif key == "memory_gib":
            target_mem = int(value)
        elif key.startswith("workers:"):
            workers[key.split(":", 1)[1]] = int(value)
        elif key.startswith("small_below:"):
            small_below[key.split(":", 1)[1]] = int(value)
        elif key.startswith("route:") or key in {
            "verify",
            "full",
            "related",
            "test",
            "e2e",
            "default",
        }:
            rname = key.split(":", 1)[1] if key.startswith("route:") else key
            base_route = routes.get(rname) or routes.get(policy.default_route) or BurstRoute()
            routes[rname] = base_route.model_copy(update={"mode": str(value)})
        elif key.startswith("part:") or ":" in key:
            pname = key.split(":", 1)[1] if key.startswith("part:") else key
            parts[pname] = "remote" if str(value) in {"remote", "rwx"} else "local"

    for tname, tpol in list(targets.items()):
        updates: dict[str, Any] = {}
        if target_cpus is not None:
            updates["cpus"] = target_cpus
        if target_mem is not None:
            updates["memory_gib"] = target_mem
        if limit_updates:
            updates["limits"] = tpol.limits.model_copy(update=limit_updates)
        if updates:
            targets[tname] = tpol.model_copy(update=updates)

    return policy.model_copy(
        update={
            "under_minutes": under_minutes,
            "local_workers": local_workers,
            "small_least": small_least,
            "routes": routes,
            "parts": parts,
            "workers": workers,
            "small_below": small_below,
            "targets": targets,
        }
    )


def _apply_profile(policy: BurstPolicy, prof: BurstProfile) -> BurstPolicy:
    routes = dict(policy.routes)
    default_route = prof.default_route or policy.default_route
    for rname, rspec in prof.routes.items():
        if isinstance(rspec, str):
            base_route = routes.get(rname) or routes.get(default_route) or BurstRoute()
            routes[rname] = base_route.model_copy(update={"mode": rspec})
        else:
            routes[rname] = rspec

    parts = {**policy.parts, **prof.parts}
    workers = {**policy.workers, **prof.workers}
    small_below = {**policy.small_below, **prof.small_below}
    targets = dict(policy.targets)
    limit_updates = (
        {k: v for k, v in prof.limits.model_dump().items() if v is not None}
        if prof.limits is not None
        else {}
    )
    for tname, tpol in list(targets.items()):
        updates: dict[str, Any] = {}
        if prof.cpus is not None:
            updates["cpus"] = prof.cpus
        if prof.memory_gib is not None:
            updates["memory_gib"] = prof.memory_gib
        if limit_updates:
            updates["limits"] = tpol.limits.model_copy(update=limit_updates)
        if updates:
            targets[tname] = tpol.model_copy(update=updates)

    return policy.model_copy(
        update={
            "under_minutes": (
                prof.under_minutes if prof.under_minutes is not None else policy.under_minutes
            ),
            "local_workers": (
                prof.local_workers if prof.local_workers is not None else policy.local_workers
            ),
            "default_route": default_route,
            "small_least": prof.small_least if prof.small_least is not None else policy.small_least,
            "routes": routes,
            "parts": parts,
            "workers": workers,
            "small_below": small_below,
            "targets": targets,
        }
    )


def resolve_effective_policy(
    policy: BurstPolicy,
    cache_dir: Path,
    *,
    profile_override: str | None = None,
    env: dict[str, str] | None = None,
) -> EffectivePolicy:
    """Resolve active profile, persisted overrides, and environment overrides.

    An unreadable policy state sets `broken_reason`, which keeps every run local.
    """
    e = env if env is not None else dict(os.environ)
    broken_reason: str | None = None
    try:
        state = read_policy_state(cache_dir)
    except PolicyStateError as exc:
        state = PolicyState()
        broken_reason = str(exc)
    env_profile = e.get(PROFILE_ENV) or None
    chosen_profile: str | None = None
    profile_from: Literal["env", "stored", "default", "none"] = "none"

    if profile_override:
        chosen_profile = profile_override
        profile_from = "env"
    elif env_profile:
        chosen_profile = env_profile
        profile_from = "env"
    elif state.profile:
        chosen_profile = state.profile
        profile_from = "stored"
    elif policy.default_profile:
        chosen_profile = policy.default_profile
        profile_from = "default"
    elif policy.profiles:
        chosen_profile = next(iter(policy.profiles))
        profile_from = "default"

    effective = policy
    if chosen_profile is not None:
        prof = policy.profiles.get(chosen_profile)
        if prof is None:
            available = ", ".join(policy.profiles.keys()) or "none"
            broken_reason = broken_reason or (
                f"invalid profile '{chosen_profile}' (available: {available})"
            )
        else:
            effective = _apply_profile(effective, prof)

    override_sources: dict[str, str] = {}
    if state.overrides:
        effective = _apply_override_map(effective, state.overrides)
        for k in state.overrides:
            override_sources[_normalize_override_key(k)] = "stored"

    env_overrides: dict[str, Any] = {}
    env_problems: list[str] = []
    for env_key, field_name in (
        (DAILY_USD_ENV, "day_usd"),
        (WEEKLY_USD_ENV, "week_usd"),
        (MONTHLY_USD_ENV, "month_usd"),
    ):
        raw = e.get(env_key)
        if raw is None or raw == "":
            continue
        try:
            val = float(raw)
        except ValueError:
            val = math.nan
        if not math.isfinite(val):
            env_problems.append(f"{env_key}={raw} is not a valid amount")
            continue
        if val < 0.0:
            env_problems.append(f"{env_key}={raw} must be >= 0")
            continue
        env_overrides[field_name] = val
        override_sources[field_name] = env_key

    raw_cpus = e.get(CPUS_ENV)
    if raw_cpus is not None and raw_cpus != "":
        try:
            cpus_val = int(raw_cpus)
            if cpus_val >= 1:
                env_overrides["cpus"] = cpus_val
                override_sources["cpus"] = CPUS_ENV
            else:
                env_problems.append(f"{CPUS_ENV}={raw_cpus} must be >= 1")
        except ValueError:
            env_problems.append(f"{CPUS_ENV}={raw_cpus} is not an integer")

    if env_overrides:
        effective = _apply_override_map(effective, env_overrides)

    merged_overrides = {**state.overrides, **env_overrides}
    return EffectivePolicy(
        policy=effective,
        profile=chosen_profile,
        profile_from=profile_from,
        overrides=merged_overrides,
        broken_reason=broken_reason,
        env_problems=env_problems,
        override_sources=override_sources,
    )


def set_stored_profile(
    cache_dir: Path, policy: BurstPolicy, name: str, *, minutes: int | None = None
) -> PolicyState:
    """Persist `name` as the active profile; after `minutes` the default profile applies again."""
    if name not in policy.profiles:
        available = ", ".join(policy.profiles.keys()) or "none"
        raise ValueError(f"unknown profile '{name}' (available: {available})")
    until = time.time() + minutes * 60 if minutes is not None else None
    state = read_policy_state(cache_dir).model_copy(
        update={"profile": name, "profile_until": until}
    )
    _write_policy_state(cache_dir, state)
    return state


def cycle_next_profile(cache_dir: Path, policy: BurstPolicy) -> str:
    """Advance the stored profile to the next profile in declaration order."""
    names = list(policy.profiles.keys())
    if not names:
        raise ValueError("no profiles configured in burst.profiles")
    state = read_policy_state(cache_dir)
    current = state.profile or policy.default_profile or names[0]
    idx = (names.index(current) + 1) % len(names) if current in names else 0
    nxt = names[idx]
    _write_policy_state(cache_dir, state.model_copy(update={"profile": nxt, "profile_until": None}))
    return nxt


def set_policy_override(cache_dir: Path, key: str, raw_value: str) -> PolicyState:
    """Persist a single runtime override over every profile."""
    norm_key = _normalize_override_key(key)
    parsed = parse_override_value(norm_key, raw_value)
    state = read_policy_state(cache_dir)
    overrides = {**state.overrides, norm_key: parsed}
    updated = state.model_copy(update={"overrides": overrides})
    _write_policy_state(cache_dir, updated)
    return updated


def unset_policy_override(cache_dir: Path, key: str) -> PolicyState:
    """Remove a single persisted runtime override."""
    norm_key = _normalize_override_key(key)
    state = read_policy_state(cache_dir)
    overrides = {k: v for k, v in state.overrides.items() if _normalize_override_key(k) != norm_key}
    updated = state.model_copy(update={"overrides": overrides})
    _write_policy_state(cache_dir, updated)
    return updated


def reset_policy_state(cache_dir: Path) -> None:
    """Clear the stored profile choice and all persisted runtime overrides."""
    policy_state_path(cache_dir).unlink(missing_ok=True)
