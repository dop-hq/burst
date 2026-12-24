"""Tests for git workspace bundling (including git worktrees) and tree verification."""

from __future__ import annotations

import stat
import subprocess
import types
from pathlib import Path

import pytest

from dop_burst.bundle import (
    BundleError,
    compute_working_tree_hash,
    create_workspace_bundle,
    unpack_and_verify_bundle,
)
from dop_burst.wrapper import build_wrapper_script


def _git(cwd: Path, *args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=str(cwd), text=True).strip()


def _init_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "user.name", "test")
    _git(repo, "config", "user.email", "test@local")
    (repo / "a.txt").write_text("hello\n", encoding="utf-8")
    (repo / "remove.txt").write_text("gone\n", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "init")


def test_bundle_roundtrip_with_edits_untracked_deletes_and_exec_bit(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / "a.txt").write_text("changed\n", encoding="utf-8")
    (repo / "remove.txt").unlink()
    (repo / "new.txt").write_text("untracked\n", encoding="utf-8")
    sh = repo / "tool.sh"
    sh.write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
    sh.chmod(sh.stat().st_mode | stat.S_IXUSR)

    status_before = _git(repo, "status", "--porcelain")
    bundle = create_workspace_bundle(repo, tmp_path / "out")
    assert _git(repo, "status", "--porcelain") == status_before

    unpacked = tmp_path / "unpacked"
    artifacts = tmp_path / "artifacts"
    actual = unpack_and_verify_bundle(
        dest_dir=unpacked,
        base_archive=bundle.base_archive_path,
        overlay_archive=bundle.overlay_archive_path,
        deleted_paths=bundle.deleted_paths,
        expected_tree=bundle.expected_tree,
        artifacts_dir=artifacts,
    )
    assert actual == bundle.expected_tree
    assert (artifacts / "tree.txt").read_text(encoding="utf-8").strip() == bundle.expected_tree
    assert (unpacked / "a.txt").read_text(encoding="utf-8") == "changed\n"
    assert not (unpacked / "remove.txt").exists()
    assert (unpacked / "new.txt").read_text(encoding="utf-8") == "untracked\n"
    assert (unpacked / "tool.sh").stat().st_mode & stat.S_IXUSR


def test_bundle_works_inside_git_worktree(tmp_path: Path) -> None:
    main_repo = tmp_path / "main-repo"
    _init_repo(main_repo)
    wt = tmp_path / "lane-wt"
    _git(main_repo, "worktree", "add", "-b", "lane-1", str(wt))
    assert (wt / ".git").is_file()

    (wt / "a.txt").write_text("lane edit\n", encoding="utf-8")
    (wt / "lane_only.txt").write_text("new in worktree\n", encoding="utf-8")

    expected = compute_working_tree_hash(wt)
    bundle = create_workspace_bundle(wt, tmp_path / "wt-bundle")
    assert bundle.expected_tree == expected

    dest = tmp_path / "wt-unpacked"
    actual = unpack_and_verify_bundle(
        dest_dir=dest,
        base_archive=bundle.base_archive_path,
        overlay_archive=bundle.overlay_archive_path,
        deleted_paths=bundle.deleted_paths,
        expected_tree=bundle.expected_tree,
        artifacts_dir=tmp_path / "wt-art",
    )
    assert actual == expected
    assert (dest / "lane_only.txt").read_text(encoding="utf-8") == "new in worktree\n"


def test_unpack_rejects_tree_mismatch(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    bundle = create_workspace_bundle(repo, tmp_path / "out")
    with pytest.raises(BundleError, match="tree mismatch"):
        unpack_and_verify_bundle(
            dest_dir=tmp_path / "dest",
            base_archive=bundle.base_archive_path,
            overlay_archive=bundle.overlay_archive_path,
            deleted_paths=bundle.deleted_paths,
            expected_tree="0" * 40,
            artifacts_dir=tmp_path / "art",
        )


def test_unpack_and_verify_bundle_ignores_caller_git_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    main_repo = tmp_path / "main-repo"
    _init_repo(main_repo)
    wt = tmp_path / "lane-wt"
    _git(main_repo, "worktree", "add", "-b", "lane-1", str(wt))
    (wt / "a.txt").write_text("lane edit\n", encoding="utf-8")
    (wt / "lane_only.txt").write_text("new in worktree\n", encoding="utf-8")

    bundle = create_workspace_bundle(wt, tmp_path / "wt-bundle")

    caller_git_dir = Path(_git(wt, "rev-parse", "--absolute-git-dir"))
    caller_index = Path(_git(wt, "rev-parse", "--path-format=absolute", "--git-path", "index"))
    head_before = _git(wt, "rev-parse", "HEAD")
    log_before = _git(wt, "log", "--oneline")
    status_before = _git(wt, "status", "--porcelain")
    index_bytes_before = caller_index.read_bytes() if caller_index.is_file() else None

    monkeypatch.setenv("GIT_DIR", str(caller_git_dir))
    monkeypatch.setenv("GIT_INDEX_FILE", str(caller_index))
    monkeypatch.setenv("GIT_WORK_TREE", str(wt))

    dest = tmp_path / "unpacked"
    artifacts = tmp_path / "artifacts"
    actual = unpack_and_verify_bundle(
        dest_dir=dest,
        base_archive=bundle.base_archive_path,
        overlay_archive=bundle.overlay_archive_path,
        deleted_paths=bundle.deleted_paths,
        expected_tree=bundle.expected_tree,
        artifacts_dir=artifacts,
    )

    monkeypatch.delenv("GIT_DIR")
    monkeypatch.delenv("GIT_INDEX_FILE")
    monkeypatch.delenv("GIT_WORK_TREE")

    assert actual == bundle.expected_tree
    assert _git(wt, "rev-parse", "HEAD") == head_before
    assert _git(wt, "log", "--oneline") == log_before
    assert _git(wt, "status", "--porcelain") == status_before
    if index_bytes_before is not None:
        assert caller_index.read_bytes() == index_bytes_before
    assert _git(dest, "log", "-1", "--format=%s") == "dop-burst snapshot"


def test_wrapper_unpack_workspace_ignores_caller_git_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    main_repo = tmp_path / "main-repo"
    _init_repo(main_repo)
    wt = tmp_path / "lane-wt"
    _git(main_repo, "worktree", "add", "-b", "lane-1", str(wt))
    (wt / "a.txt").write_text("lane edit\n", encoding="utf-8")
    (wt / "lane_only.txt").write_text("new in worktree\n", encoding="utf-8")

    bundle = create_workspace_bundle(wt, tmp_path / "wt-bundle")

    caller_git_dir = Path(_git(wt, "rev-parse", "--absolute-git-dir"))
    caller_index = Path(_git(wt, "rev-parse", "--path-format=absolute", "--git-path", "index"))
    head_before = _git(wt, "rev-parse", "HEAD")
    log_before = _git(wt, "log", "--oneline")
    status_before = _git(wt, "status", "--porcelain")
    index_bytes_before = caller_index.read_bytes() if caller_index.is_file() else None

    wrapper_lib = types.ModuleType("wrapper_lib")
    exec(build_wrapper_script(), wrapper_lib.__dict__)

    monkeypatch.setenv("GIT_DIR", str(caller_git_dir))
    monkeypatch.setenv("GIT_INDEX_FILE", str(caller_index))
    monkeypatch.setenv("GIT_WORK_TREE", str(wt))

    dest = tmp_path / "unpacked"
    artifacts = tmp_path / "artifacts"
    actual = wrapper_lib.unpack_workspace(
        dest,
        artifacts,
        bundle.base_archive_path,
        bundle.overlay_archive_path,
        bundle.deleted_paths,
        bundle.expected_tree,
    )

    monkeypatch.delenv("GIT_DIR")
    monkeypatch.delenv("GIT_INDEX_FILE")
    monkeypatch.delenv("GIT_WORK_TREE")

    assert actual == bundle.expected_tree
    assert _git(wt, "rev-parse", "HEAD") == head_before
    assert _git(wt, "log", "--oneline") == log_before
    assert _git(wt, "status", "--porcelain") == status_before
    if index_bytes_before is not None:
        assert caller_index.read_bytes() == index_bytes_before
    assert _git(dest, "log", "-1", "--format=%s") == "dop-burst snapshot"
