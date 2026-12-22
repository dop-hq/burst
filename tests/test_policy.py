"""Tests for unified policy.yaml loading and multi-target route fallback."""

from __future__ import annotations

from pathlib import Path

from dop_burst.policy import MONTHLY_USD_ENV, load_burst_policy
from dop_burst.runner import decide_route
from dop_burst.testing import FakeBurstBackend


def test_loads_burst_section_from_shared_dop_policy(tmp_path: Path) -> None:
    policy_file = tmp_path / "policy.yaml"
    policy_file.write_text(
        """
accounts:
  claude-main:
    harness: claude
burst:
  under_minutes: 2.5
  local_workers: 4
  default_route: default
  targets:
    vps:
      backend: fake
      cpus: 8
      memory_gib: 16
      limits: { day_usd: 1.0, week_usd: 5.0, month_usd: 0.0 }
    gcp-ultra:
      backend: fake
      cpus: 4
      memory_gib: 8
      limits: { day_usd: 3.0, week_usd: 10.0, month_usd: 35.0 }
    rwx-reserve:
      backend: fake
      opt_in: true
      limits: { day_usd: 5.0, week_usd: 15.0, month_usd: 50.0 }
  routes:
    default:
      mode: always
      prefer: [vps, rwx-reserve, gcp-ultra]
""",
        encoding="utf-8",
    )
    policy, resolved = load_burst_policy(policy_file, env={})
    assert resolved == policy_file
    assert policy.under_minutes == 2.5

    fake = FakeBurstBackend()
    decision = decide_route(
        policy=policy,
        cmd=["pytest", "-q"],
        repo_id="demo",
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _name: fake,
    )
    # `vps` is blocked by month_usd=0.0, `rwx-reserve` is opt_in -> falls through to `gcp-ultra`!
    assert decision.place == "remote"
    assert decision.target_name == "gcp-ultra"


def test_monthly_env_override_blocks_remote(tmp_path: Path) -> None:
    policy_file = tmp_path / "policy.yaml"
    policy_file.write_text(
        """
burst:
  targets:
    gcp-ultra:
      backend: gcp
      limits:
        month_usd: 35.0
""",
        encoding="utf-8",
    )
    policy, _ = load_burst_policy(policy_file, env={MONTHLY_USD_ENV: "0"})
    assert policy.targets["gcp-ultra"].limits.month_usd == 0.0
