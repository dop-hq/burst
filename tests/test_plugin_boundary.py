"""Enforce plugin boundaries: core never imports adapters; adapters only import dop_burst.plugin."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


def test_core_never_imports_backend_packages() -> None:
    core_src = ROOT / "src" / "dop_burst"
    for py in core_src.rglob("*.py"):
        imports = _imported_modules(py)
        bad = [m for m in imports if m.startswith("dop_burst_")]
        assert not bad, f"{py} must not import backend packages: {bad}"


def test_backend_plugins_only_import_public_plugin_module() -> None:
    for pkg_src in (ROOT / "packages").glob("*/src/*"):
        for py in pkg_src.rglob("*.py"):
            imports = _imported_modules(py)
            core_imports = [m for m in imports if m == "dop_burst" or m.startswith("dop_burst.")]
            bad = [m for m in core_imports if m != "dop_burst.plugin"]
            assert not bad, f"{py} may only import dop_burst.plugin, found: {bad}"
