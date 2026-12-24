"""Tests for unified policy.yaml loading and multi-target route fallback."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from dop_burst.policy import (
    MONTHLY_USD_ENV,
    check_allowed_origin,
    https_clone_url,
    load_burst_policy,
)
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


@pytest.mark.parametrize(
    "url,expected",
    [
        ("https://x-access-token:s3cr3t@github.com/me/Repo.git", "https://github.com/me/Repo.git"),
        ("HTTPS://s3cr3t@github.com/me/repo", "https://github.com/me/repo"),
        ("https://a@b:s3cr3t@host.example:8443/me/repo", "https://host.example:8443/me/repo"),
        ("https://host.example/me/repo?token=s3cr3t", "https://host.example/me/repo"),
        ("git@github.com:me/repo.git", "https://github.com/me/repo.git"),
        ("ssh://git@github.com:22/me/repo.git", "https://github.com/me/repo.git"),
        ("user:s3cr3t@github.com:me/repo.git", "https://github.com/me/repo.git"),
        ("https://user:s3/cr3t@github.com/me/repo", None),
        ("https://user:s3cr3t", None),
        ("https://ghp_secret1/s3cr3t#x@github.com/me/repo.git", None),
        ("https://x-access-token:12345/s3cr3t?x@github.com/me/repo.git", None),
        ("user:s3/cr3t?x@github.com:me/repo.git", None),
        ("https://github.com/me/repo\n  - key: pwn", None),
        ("https://github.com/me/re po", None),
        ("git@github.com:me/repo\tx", None),
        ("https://github.com/me/repo\x7f", None),
        ("https://github.com/me/repo\u2028x", None),
        ("https://github.com/me/${{secrets.TOKEN}}", None),
        ("/srv/git/repo.git", None),
        ("file:///srv/git/repo.git", None),
        ("", None),
    ],
)
def test_https_clone_url_drops_the_user_part(url: str, expected: str | None) -> None:
    assert https_clone_url(url) == expected


@pytest.mark.parametrize(
    "origin",
    [
        "https://x-access-token:s3cr3t@github.com/other/repo.git",
        "https://a@b:s3cr3t@github.com/other/repo.git",
        "https://user:s3cr3t/x@github.com/other/repo.git",
        "git+ssh://s3cr3t@github.com/other/repo.git",
        "ftp://user:s3cr3t@github.com/other/repo.git",
        "https://s3cr3t/x#y@github.com/other/repo.git",
        "https://x-access-token:12345/s3cr3t?x@github.com/other/repo.git",
        "user:s3cr3t/x?y@github.com:other/repo.git",
    ],
)
def test_rejected_origin_is_named_without_its_user_part(tmp_path: Path, origin: str) -> None:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    subprocess.run(["git", "-C", str(tmp_path), "remote", "add", "origin", origin], check=True)

    ok, why = check_allowed_origin(tmp_path, ["github.com/me/repo"])

    assert not ok
    assert why is not None and "not in allowed_origins" in why
    assert "s3cr3t" not in why.lower()


@pytest.mark.parametrize(
    "origin,entry",
    [
        ("https://x-access-token:s3cr3t@github.com/Me/repo.git", "git@github.com:me/repo.git"),
        ("http://localhost:3000/me/repo", "localhost:3000/me/repo"),
        ("https://a@b:s3cr3t@github.com/me/repo", "github.com/me/repo"),
    ],
)
def test_origin_with_user_part_matches_its_entry(tmp_path: Path, origin: str, entry: str) -> None:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    subprocess.run(["git", "-C", str(tmp_path), "remote", "add", "origin", origin], check=True)

    assert check_allowed_origin(tmp_path, [entry]) == (True, None)
