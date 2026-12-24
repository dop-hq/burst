"""Git working-tree snapshot bundling and cryptographic tree verification."""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path

from dop_burst.protocols import WorkspaceBundle

RUNNER_HIDDEN_DIR = ".rwx"
# Adapters name the definition copies they put in that directory for one launch like this
_TEMPORARY_PREFIX = ".dop-burst-"


def _is_runner_hidden(rel_path: str) -> bool:
    norm = rel_path.strip("/")
    return norm == RUNNER_HIDDEN_DIR or norm.startswith(f"{RUNNER_HIDDEN_DIR}/")


class BundleError(RuntimeError):
    """Failed to create or verify a workspace bundle."""


def _git(
    cwd: Path,
    args: list[str],
    *,
    env: dict[str, str] | None = None,
    clean_git_env: bool = False,
    check: bool = True,
) -> subprocess.CompletedProcess[bytes]:
    merged_env = {
        k: v for k, v in os.environ.items() if not (clean_git_env and k.startswith("GIT_"))
    }
    if env:
        merged_env.update(env)
    proc = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        env=merged_env,
        capture_output=True,
        check=False,
    )
    if check and proc.returncode != 0:
        stderr = proc.stderr.decode("utf-8", errors="replace").strip()
        raise BundleError(f"git {' '.join(args)} failed ({proc.returncode}): {stderr}")
    return proc


def git_toplevel(cwd: Path) -> Path:
    """Resolve the git working-tree root for `cwd`."""
    proc = _git(cwd, ["rev-parse", "--show-toplevel"])
    return Path(proc.stdout.decode("utf-8").strip()).resolve()


def compute_repo_id(root: Path) -> str:
    """Stable short identifier for a repository (shared across worktrees of the same repo)."""
    proc = _git(root, ["rev-parse", "--git-common-dir"], check=False)
    if proc.returncode == 0:
        common = proc.stdout.decode("utf-8").strip()
        resolved = (root / common).resolve()
        seed = str(resolved)
    else:
        seed = str(root.resolve())
    digest = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:12]
    safe_name = "".join(c if c.isalnum() or c in "-_" else "-" for c in root.name.lower())
    return f"{safe_name[:24] or 'repo'}-{digest}"


def compute_working_tree_hash(root: Path) -> str:
    """Compute git tree SHA-1 of `root` (including uncommitted files) without mutating index."""
    idx_proc = _git(root, ["rev-parse", "--git-path", "index"])
    real_index = (root / idx_proc.stdout.decode("utf-8").strip()).resolve()

    with tempfile.TemporaryDirectory(prefix="dop-burst-idx-") as tmpdir:
        tmp_index = Path(tmpdir) / "index"
        if real_index.is_file():
            shutil.copy2(real_index, tmp_index)
        git_env = {"GIT_INDEX_FILE": str(tmp_index)}
        _git(root, ["add", "-A"], env=git_env)
        _git(
            root,
            ["rm", "-r", "-q", "--cached", "--ignore-unmatch", "--", RUNNER_HIDDEN_DIR],
            env=git_env,
            check=False,
        )
        tree_proc = _git(root, ["write-tree"], env=git_env)
        return tree_proc.stdout.decode("utf-8").strip()


def digest_runner_files(root: Path, definition: str | None = None) -> str:
    """Digest the runner inputs of `root` that the expected tree may leave out.

    These are every file under the runner-hidden directory, without the temporary copies adapters
    put there, and the file `definition` names, which may be git-ignored or outside `root`.
    """
    files: list[Path] = []
    visited: set[str] = set()
    for folder, dirs, names in os.walk(root / RUNNER_HIDDEN_DIR, followlinks=True):
        real = os.path.realpath(folder)
        if real in visited:
            dirs.clear()
            continue
        visited.add(real)
        files.extend(Path(folder) / n for n in names if not n.startswith(_TEMPORARY_PREFIX))
    named = [(os.fsencode(p.relative_to(root)), p) for p in sorted(files)]
    if definition is not None:
        named.append((os.fsencode(definition), root / definition))

    digest = hashlib.sha256()
    for name, path in named:
        content = hashlib.sha256(path.read_bytes()).digest() if path.is_file() else b""
        digest.update(name + b"\0" + content + b"\0")
    return digest.hexdigest()


def _parse_diff_tree_z(raw: bytes) -> tuple[list[str], list[str]]:
    """Parse `git diff-tree -r --no-renames -z` output into (upsert_paths, deleted_paths)."""
    if not raw:
        return [], []
    parts = raw.split(b"\x00")
    upserts: list[str] = []
    deletes: list[str] = []
    i = 0
    while i < len(parts):
        status_bytes = parts[i]
        if not status_bytes:
            i += 1
            continue
        if i + 1 >= len(parts):
            break
        status = status_bytes.decode("utf-8", errors="replace")
        path = parts[i + 1].decode("utf-8", errors="surrogateescape")
        if status.startswith("D"):
            deletes.append(path)
        else:
            upserts.append(path)
        i += 2
    return sorted(set(upserts)), sorted(set(deletes))


def _write_overlay_tar(root: Path, rel_paths: list[str], dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(dest, "w:gz") as tar:
        for rel in rel_paths:
            full = root / rel
            if full.is_symlink() or full.exists():
                tar.add(full, arcname=rel, recursive=False)


def create_workspace_bundle(
    cwd: Path,
    out_dir: Path,
    *,
    cached_base_sha: str | None = None,
) -> WorkspaceBundle:
    """Package the git working tree at `cwd` into base + overlay archives inside `out_dir`.

    Never mutates the repository's real index or working tree (safe for git worktrees).
    """
    root = git_toplevel(cwd)
    out_dir.mkdir(parents=True, exist_ok=True)
    repo_id = compute_repo_id(root)

    idx_proc = _git(root, ["rev-parse", "--git-path", "index"])
    real_index = (root / idx_proc.stdout.decode("utf-8").strip()).resolve()

    with tempfile.TemporaryDirectory(prefix="dop-burst-idx-") as tmpdir:
        tmp_index = Path(tmpdir) / "index"
        if real_index.is_file():
            shutil.copy2(real_index, tmp_index)
        git_env = {"GIT_INDEX_FILE": str(tmp_index)}
        _git(root, ["add", "-A"], env=git_env)
        _git(
            root,
            ["rm", "-r", "-q", "--cached", "--ignore-unmatch", "--", RUNNER_HIDDEN_DIR],
            env=git_env,
            check=False,
        )
        expected_tree = _git(root, ["write-tree"], env=git_env).stdout.decode("utf-8").strip()

        head_proc = _git(root, ["rev-parse", "--verify", "HEAD^{commit}"], check=False)
        head_sha = head_proc.stdout.decode("utf-8").strip() if head_proc.returncode == 0 else None

        base_sha: str | None = None
        base_archive_path: Path | None = None

        if cached_base_sha is not None:
            has_cached = _git(
                root,
                ["cat-file", "-e", f"{cached_base_sha}^{{commit}}"],
                check=False,
            )
            if has_cached.returncode == 0:
                base_sha = cached_base_sha

        if base_sha is None and head_sha is not None:
            base_sha = head_sha
            base_archive_path = out_dir / "base.tar.gz"
            archive = _git(root, ["archive", "--format=tar.gz", head_sha])
            base_archive_path.write_bytes(archive.stdout)

        if base_sha is not None:
            diff_proc = _git(
                root,
                ["diff-tree", "-r", "--no-renames", "--name-status", "-z", base_sha, expected_tree],
            )
            raw_upserts, raw_deletes = _parse_diff_tree_z(diff_proc.stdout)
            upserts = [p for p in raw_upserts if not _is_runner_hidden(p)]
            deleted_paths = [p for p in raw_deletes if not _is_runner_hidden(p)]
        else:
            ls_proc = _git(root, ["ls-files", "-z"], env=git_env)
            upserts = sorted(
                p
                for p in (
                    b.decode("utf-8", errors="surrogateescape")
                    for b in ls_proc.stdout.split(b"\x00")
                    if b
                )
                if not _is_runner_hidden(p)
            )
            deleted_paths = []

    overlay_archive_path = out_dir / "overlay.tar.gz"
    _write_overlay_tar(root, upserts, overlay_archive_path)

    return WorkspaceBundle(
        repo_id=repo_id,
        base_sha=base_sha,
        base_archive_path=base_archive_path,
        overlay_archive_path=overlay_archive_path,
        deleted_paths=deleted_paths,
        expected_tree=expected_tree,
    )


def _safe_extract_tar(archive_path: Path, dest_dir: Path) -> None:
    """Safely extract a tar.gz archive into `dest_dir`, preventing path traversal."""
    dest_resolved = dest_dir.resolve()
    with tarfile.open(archive_path, "r:gz") as tar:
        members = tar.getmembers()
        for member in members:
            target = (dest_resolved / member.name).resolve()
            if target != dest_resolved and dest_resolved not in target.parents:
                raise BundleError(f"unsafe tar member path: {member.name}")
            if member.issym():
                link_target = (target.parent / member.linkname).resolve()
                if link_target != dest_resolved and dest_resolved not in link_target.parents:
                    raise BundleError(
                        f"unsafe symlink target in tar: {member.name} -> {member.linkname}"
                    )
        tar.extractall(path=dest_resolved, members=members, filter="tar")


def unpack_and_verify_bundle(
    *,
    dest_dir: Path,
    base_archive: Path | None,
    overlay_archive: Path | None,
    deleted_paths: list[str],
    expected_tree: str,
    artifacts_dir: Path,
) -> str:
    """Unpack base + overlay into `dest_dir`, initialize git, and verify `git write-tree`."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    artifacts_dir.mkdir(parents=True, exist_ok=True)

    if base_archive is not None and base_archive.is_file():
        _safe_extract_tar(base_archive, dest_dir)

    dest_resolved = dest_dir.resolve()
    for rel in deleted_paths:
        target = (dest_resolved / rel).resolve()
        if target == dest_resolved or dest_resolved not in target.parents:
            raise BundleError(f"unsafe delete path: {rel}")
        if target.is_symlink() or target.is_file():
            target.unlink(missing_ok=True)
        elif target.is_dir():
            shutil.rmtree(target, ignore_errors=True)

    if overlay_archive is not None and overlay_archive.is_file():
        _safe_extract_tar(overlay_archive, dest_dir)

    _git(dest_dir, ["init", "-q"], clean_git_env=True)
    _git(dest_dir, ["add", "-A"], clean_git_env=True)
    _git(
        dest_dir,
        ["rm", "-r", "-q", "--cached", "--ignore-unmatch", "--", RUNNER_HIDDEN_DIR],
        clean_git_env=True,
        check=False,
    )
    actual_tree = _git(dest_dir, ["write-tree"], clean_git_env=True).stdout.decode("utf-8").strip()
    (artifacts_dir / "tree.txt").write_text(f"{actual_tree}\n", encoding="utf-8")

    if expected_tree and actual_tree != expected_tree:
        raise BundleError(f"workspace tree mismatch: expected {expected_tree}, got {actual_tree}")

    _git(
        dest_dir,
        [
            "-c",
            "user.name=dop-burst",
            "-c",
            "user.email=burst@dop.local",
            "commit",
            "-q",
            "-m",
            "dop-burst snapshot",
            "--allow-empty",
        ],
        clean_git_env=True,
    )
    return actual_tree
