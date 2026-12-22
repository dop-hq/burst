# dop-burst

- **Premises:** before designing or changing routing, bundling, wrapper, schema, CLI, or backend behaviour, check the change against B1–B5 and the placement test in [ADR-0001](docs/adr/0001-architecture.md); a change that amends a premise adds a new ADR under `docs/adr/`.
- **Terms:** use the canonical terms in [CONTEXT.md](CONTEXT.md) (`target`, `route`, `backend`, `adapter`, `slot`, `bundle`, `expected tree`, `wrapper`, `mark`, `exit line`, `watchdog`, `cost brake`, `ledger`, `handle`), one term per concept.
- **Language:** write code comments, docstrings, docs, ADRs, and commit messages in English.
- **Present tense:** describe `dop-burst` as it behaves now, named by what it does; record history, rationale, and migration notes in commit bodies, ADRs, and `CHANGELOG.md`.
- **Plugin boundary:** backend distributions under `packages/` import `dop-burst` exclusively through `dop_burst.plugin`; core modules under `src/dop_burst/` import zero backend packages.
- **Hermetic tests:** read shipped repo files via `tracked()` in `tests/tracked_files.py` and keep policy, cache, and billing state isolated inside `tmp_path` (`tests/conftest.py`).
- **Docs:** when changing behaviour, CLI flags, policy keys, or `dop_burst.plugin` exports, follow [docs/contributing/documentation.md](docs/contributing/documentation.md) in the same commit.
- **Checks and commits:** run `uv run pytest -q && uv run ruff check src tests packages && uv run mypy && uv run --group docs zensical build --strict` and format commits per [CONTRIBUTING.md](CONTRIBUTING.md).
