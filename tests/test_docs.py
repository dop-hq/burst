"""Repository documentation, contributor files, and reference-page style checks."""

from __future__ import annotations

import re
import subprocess
import tomllib
from pathlib import Path

from tracked_files import tracked

ROOT = Path(__file__).resolve().parent.parent
REFERENCE = ROOT / "docs" / "reference"
PAGES = [
    "architecture.md",
    "routing.md",
    "execution.md",
    "policy.md",
    "backends.md",
    "cli.md",
    "api.md",
]
SITE_PAGES = [
    "contributing/documentation.md",
    "recipes/dop-flow-gates.md",
]
_RELATIVE_LINK = re.compile(r"\]\((?!https?://|#)[^)]*\)")
_SECOND_SENTENCE = re.compile(r"[.!?] +[A-Z`]")
_LIST_NUMBER = re.compile(r"^\s*\d+\. ")
_CODE_SPAN = re.compile(r"`[^`]*`")
_LINK_TARGET = re.compile(r"\]\([^)]*\)")


def _prose_lines(text: str) -> list[str]:
    lines: list[str] = []
    fence_len = 0
    for line in text.splitlines():
        stripped = line.lstrip()
        ticks = len(stripped) - len(stripped.lstrip("`"))
        if fence_len == 0 and ticks >= 3:
            fence_len = ticks
            continue
        if fence_len > 0:
            if ticks >= fence_len and not stripped[ticks:].strip():
                fence_len = 0
            continue
        if line.strip() and not line.startswith("#"):
            lines.append(line)
    return lines


def test_readme_points_to_every_reference_page() -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    for page in PAGES:
        assert f"docs/reference/{page}" in readme
    assert len(_prose_lines(readme)) <= 60


def test_reference_pages_put_one_sentence_per_line() -> None:
    paths = [REFERENCE / page for page in PAGES] + [ROOT / "docs" / page for page in SITE_PAGES]
    for path in paths:
        page = path.name
        text = path.read_text(encoding="utf-8")
        for line in _prose_lines(text):
            bare = _LINK_TARGET.sub("]", _CODE_SPAN.sub("x", _LIST_NUMBER.sub("", line)))
            assert not _SECOND_SENTENCE.search(bare), f"{page}: more than one sentence: {line}"


def test_agents_and_claude_md_import() -> None:
    agents = ROOT / "AGENTS.md"
    claude = ROOT / "CLAUDE.md"
    assert agents.is_file()
    assert claude.is_file()
    agents_text = agents.read_text(encoding="utf-8")
    assert "docs/adr/0001-architecture.md" in agents_text
    assert "CONTEXT.md" in agents_text
    assert "Present tense" in agents_text
    claude_lines = [line.strip() for line in claude.read_text(encoding="utf-8").splitlines()]
    assert "@AGENTS.md" in claude_lines


def test_contributing_covers_workflow_commit_form_and_versioning() -> None:
    path = ROOT / "CONTRIBUTING.md"
    assert path.is_file()
    text = path.read_text(encoding="utf-8")
    lower = text.lower()
    assert "uv sync" in text
    assert "uv run pytest" in text
    assert "uv run ruff" in text
    assert "subject" in lower
    assert "unwrapped" in lower
    assert "trailer" in lower
    assert "pull request" in lower
    assert "issue" in lower
    assert "0.x" in text
    assert "minor" in lower
    assert "plugin" in lower
    assert "CHANGELOG" in text


def test_security_md_states_isolation_and_private_reporting() -> None:
    path = ROOT / "SECURITY.md"
    assert path.is_file()
    text = path.read_text(encoding="utf-8")
    lower = text.lower()
    assert "sandbox" in lower
    assert "allowed_origins" in lower
    assert "credential" in lower
    assert "private vulnerability reporting" in lower
    assert "public issue" in lower


def test_changelog_notes_commit_generation_and_unreleased_section() -> None:
    path = ROOT / "CHANGELOG.md"
    assert path.is_file()
    text = path.read_text(encoding="utf-8")
    assert "commit messages" in text.lower()
    assert re.search(r"^##\s+\[?Unreleased\]?", text, re.MULTILINE)


def test_github_issue_and_pr_templates_exist() -> None:
    pr_template = ROOT / ".github" / "PULL_REQUEST_TEMPLATE.md"
    issue_dir = ROOT / ".github" / "ISSUE_TEMPLATE"
    assert pr_template.is_file() and pr_template.read_text(encoding="utf-8").strip()
    assert issue_dir.is_dir()
    templates = [
        p
        for p in tracked(".github/ISSUE_TEMPLATE/*")
        if p.parent == issue_dir and p.suffix in {".md", ".yml", ".yaml"}
    ]
    assert len(templates) >= 2
    for template in templates:
        assert template.read_text(encoding="utf-8").strip()


def _nav_pages(entries: list[object]) -> set[str]:
    pages: set[str] = set()
    for entry in entries:
        if isinstance(entry, str):
            pages.add(entry)
        elif isinstance(entry, dict):
            for value in entry.values():
                pages |= _nav_pages(value) if isinstance(value, list) else {str(value)}
    return pages


def _is_valid_nav_page(docs: Path, page: str, excluded: set[str]) -> bool:
    rel = Path(page)
    return (
        bool(rel.parts)
        and not rel.is_absolute()
        and ".." not in rel.parts
        and rel.as_posix() == page
        and rel.suffix == ".md"
        and rel.parts[0] not in excluded
        and (docs / rel).is_file()
    )


def _site_nav_mismatches(repo: Path) -> tuple[set[str], set[str]]:
    project = tomllib.loads((repo / "zensical.toml").read_text(encoding="utf-8"))["project"]
    nav = _nav_pages(project["nav"])
    excluded = {line.strip("/") for line in project["exclude_docs"].split()}
    docs = repo / "docs"
    tracked_pages = {
        path.relative_to(docs).as_posix()
        for path in tracked("docs/*.md", repo=repo)
        if path.relative_to(docs).parts[0] not in excluded
    }
    missing_from_nav = tracked_pages - nav
    invalid_in_nav = {page for page in nav if not _is_valid_nav_page(docs, page, excluded)}
    return missing_from_nav, invalid_in_nav


def test_site_nav_lists_every_page_outside_the_excluded_directories() -> None:
    missing_from_nav, invalid_in_nav = _site_nav_mismatches(ROOT)
    assert missing_from_nav == set(), f"tracked docs missing from nav: {sorted(missing_from_nav)}"
    assert invalid_in_nav == set(), f"nav entries missing or excluded: {sorted(invalid_in_nav)}"


def test_site_nav_ignores_untracked_docs_and_validates_nav_entries(tmp_path: Path) -> None:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    for rel in ("docs/index.md", "docs/adr/0001-a.md", "docs/spikes/note.md"):
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("# Title\n", encoding="utf-8")
    zensical = tmp_path / "zensical.toml"
    zensical.write_text(
        '[project]\nexclude_docs = "/spikes/\\n"\n'
        'nav = [{ "Home" = "index.md" }, { "Architecture" = ["adr/0001-a.md"] }]\n',
        encoding="utf-8",
    )
    subprocess.run(
        [
            "git",
            "add",
            "zensical.toml",
            "docs/index.md",
            "docs/adr/0001-a.md",
            "docs/spikes/note.md",
        ],
        cwd=tmp_path,
        check=True,
    )

    (tmp_path / "docs" / "adr" / "0008-draft.md").write_text("# Draft\n", encoding="utf-8")
    assert _site_nav_mismatches(tmp_path) == (set(), set())

    (tmp_path / "docs" / "adr" / "0009-new.md").write_text("# New\n", encoding="utf-8")
    zensical.write_text(
        '[project]\nexclude_docs = "/spikes/\\n"\n'
        'nav = [{ "Home" = "index.md" }, '
        '{ "Architecture" = ["adr/0001-a.md", "adr/0009-new.md"] }]\n',
        encoding="utf-8",
    )
    assert _site_nav_mismatches(tmp_path) == (set(), set())

    subprocess.run(["git", "add", "docs/adr/0008-draft.md"], cwd=tmp_path, check=True)
    zensical.write_text(
        '[project]\nexclude_docs = "/spikes/\\n"\n'
        'nav = [{ "Home" = "index.md" }, '
        '{ "Architecture" = ["adr/0001-a.md", "adr/missing.md", "spikes/note.md"] }]\n',
        encoding="utf-8",
    )
    assert _site_nav_mismatches(tmp_path) == (
        {"adr/0008-draft.md"},
        {"adr/missing.md", "spikes/note.md"},
    )


def test_text_included_into_the_site_holds_no_relative_links() -> None:
    contributing = (ROOT / "CONTRIBUTING.md").read_text(encoding="utf-8")
    assert not _RELATIVE_LINK.findall(contributing)
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    index = (ROOT / "docs" / "index.md").read_text(encoding="utf-8")
    sections = re.findall(r'--8<-- "README\.md:(\w+)"', index)
    assert sections
    for name in sections:
        start, end = f"--8<-- [start:{name}]", f"--8<-- [end:{name}]"
        assert start in readme and end in readme
        included = readme[readme.index(start) : readme.index(end)]
        assert "](" not in included, f"README section {name} holds a link"


def test_recipe_gates_replace_their_shell_with_burst() -> None:
    """A caller kills what a signal leaves running, so burst must be the process it signals."""
    recipe = (ROOT / "docs" / "recipes" / "dop-flow-gates.md").read_text(encoding="utf-8")
    commands = [
        line.split("cmd:", 1)[1].strip().strip('"')
        for line in recipe.splitlines()
        if line.strip().startswith("cmd:") and "dop-burst" in line
    ]
    assert commands
    assert all(command.startswith("exec dop-burst ") for command in commands), commands
