# Contributing to dop-burst

Thank you for contributing to `dop-burst`.
Read [AGENTS.md](https://github.com/dop-hq/burst/blob/main/AGENTS.md) and the architectural premises in [ADR-0001](https://github.com/dop-hq/burst/blob/main/docs/adr/0001-architecture.md) (B1–B5 and the placement test) before making changes.

## Setup

`dop-burst` requires Python 3.12+ and [`uv`](https://docs.astral.sh/uv/).

```bash
uv sync --group docs
```

The repository is a uv workspace: `uv sync` installs `dop-burst` and all backend distributions under `packages/` (`dop-burst-gcp`, `dop-burst-rwx`, `dop-burst-local`, each with its own `pyproject.toml` and tests) in editable mode.
`uv run pytest` runs the core tests (against fake backends) and every backend suite, including the `BACKEND_CONTRACT_CHECKS` test kit.

Verify your environment:

```bash
uv run dop-burst --version
uv run dop-burst --cost
```

## Checks

Work test-first: add a failing test for the missing behaviour, then implement the change that makes it pass.

A test reads only the repo's tracked files and never the host's config, cache, or live cloud credentials.
List shipped files with `tracked("docs/*.md")` from `tests/tracked_files.py` instead of raw working-tree globs, and rely on the autouse fixtures `_no_user_policy` and `_isolated_cache_dir` in the root `conftest.py`, which cover the core and backend tests; extend them whenever new host state is introduced.

Run the test suite, linter, type checker, and strict docs build before opening a pull request:

```bash
uv run pytest -q && uv run ruff check src tests packages && uv run mypy && uv run --group docs zensical build --strict
```

The type checker is `mypy` in strict mode over `src/` and `packages/*/src/` (configured under `[tool.mypy]` in `pyproject.toml`), because plugin authors build directly against `dop_burst.plugin` types.

## Documentation

Code comments, docstrings, docs, and ADRs are written in English and in the present tense (see [AGENTS.md](https://github.com/dop-hq/burst/blob/main/AGENTS.md)).
Where a change is documented, the page style, diagrams, and links follow [Writing the docs](https://github.com/dop-hq/burst/blob/main/docs/contributing/documentation.md).

The docs build into a site with [Zensical](https://zensical.org) from `docs/` and `zensical.toml`; its tools live in the `docs` dependency group:

```bash
uv run --group docs zensical serve            # preview at http://localhost:8000
uv run --group docs zensical build --strict   # check: fails on a broken page link, anchor, or docstring
```

The built site goes to `site/`, which git ignores.

## Commit form

Release notes are generated from commit messages, so every commit follows this structure:

1. **Subject:** one line, imperative mood, at most 72 characters, no trailing period, and no task ID in the subject.
2. **Blank line**, then the **body**:
   - State what changed (named by what the code does now, not by a task or PR number), why it changed, and what it means for existing policies, caches, or backend plugins (migration steps, renamed keys, or noting explicitly when nothing needs migrating).
   - Write each paragraph as a single **unwrapped** line without hard line breaks; separate paragraphs with a blank line. Use plain text, without markdown headings.
3. **Blank line**, then optional **trailers** (`Key: value`), such as `Task: TASK-0123`, `Fixes: #42`, or `Breaking-Change: ...`.

Example:

```text
Add allowed_origins origin guard on burst targets

TargetPolicy accepts an optional `allowed_origins` list checked against the checkout's normalized git `origin` remote before calling backend billing or starting a remote run.

Throwaway checkouts and unrelated repositories stay local instead of uploading code or spending cloud budget.

Existing policies without `allowed_origins` keep working unchanged.
```

## Proposing a change

- **Bug fixes and small improvements:** open a pull request directly using the pull request template, with tests and passing checks.
- **New features or format/API changes:** open an issue first to discuss the design and check it against [ADR-0001](https://github.com/dop-hq/burst/blob/main/docs/adr/0001-architecture.md) (B1–B5 and the placement test).
- **Premise changes:** any change that breaks or amends a premise in ADR-0001 requires a new ADR under `docs/adr/`.

## Versioning

`dop-burst` follows semantic versioning and is currently in `0.x`:

- During `0.x`, a **minor** version (`0.y.0`) may break the `burst:` policy schema, cache layout, or the provisional plugin API (`src/dop_burst/plugin.py` and what it exports). Every such breaking change must include a `CHANGELOG.md` entry explaining what changed and what existing configs or backend adapters need to update.
- **Patch** versions (`0.x.z`) contain backwards-compatible fixes and documentation updates.
