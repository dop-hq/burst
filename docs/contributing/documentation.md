# Writing the docs

This page guides every agent and human whose change touches what `dop-burst` does or how it is documented.
A change is documented when every behaviour it adds or alters is described on its page in the same commit and the strict build passes.

## Steps

1. Identify every page your change affects in [Where a change is documented](#where-a-change-is-documented).
   Done when every added, renamed, or removed CLI flag, policy key, exit code, protocol member, or premise has its target page open.
2. Update each affected page in present tense following [Style](#style).
   Done when a reader of the page alone predicts the new behaviour, defaults and failure modes included.
3. Check whether an abstract concept on any touched page needs a diagram under [Diagrams](#diagrams).
   Done when every multi-part architecture, routing flow, or execution sequence has an accurate Mermaid diagram beside complete prose.
4. Run all verification commands under [Checks](#checks).
   Done when `pytest`, `ruff`, `mypy`, and `zensical build --strict` all exit `0`.

## Where a change is documented

| The change touches | Document it in |
|---|---|
| a layer, core module, or entry-point socket | `docs/reference/architecture.md` |
| local slots, `when-busy`, `under_minutes`, `allowed_origins`, fallback routes, or the cost brake | `docs/reference/routing.md` |
| bundling, `tree.txt`, wrapper cleanup, watchdog, crash resume, split tasks, `DOP_EXEC_META_FILE`, or exit codes | `docs/reference/execution.md` |
| a `burst:` key in `policy.yaml` or an environment override | `docs/reference/policy.md` |
| a backend plugin (`gcp`, `rwx`, `isolated`) or its pricing, setup, or image flow | `docs/reference/backends.md` |
| a CLI flag or `--json` output schema | `docs/reference/cli.md`, and `README.md` Quickstart when new users run it |
| a protocol, model, or helper exported by `src/dop_burst/plugin.py` | its Google-style docstring (rendered on `docs/reference/api.md`), `CONTRACT_VERSION`, and `CHANGELOG.md` |
| a premise in ADR-0001 | a new ADR under `docs/adr/`, added to `nav` in `zensical.toml` and `README.md` |
| a breaking change to policy, cache, or `dop_burst.plugin` | `CHANGELOG.md` as well as its reference page |

What each place holds:

| Place | Holds | On the site |
|---|---|---|
| `docs/reference/` | how `dop-burst` behaves now | yes |
| `docs/recipes/` | worked integration patterns built from `dop-burst` primitives | yes |
| `docs/adr/` | architecture decisions with their context | yes |
| `docs/contributing/` | contributor setup and documentation workflow | yes |
| `docs/spikes/` | research notes | excluded |
| `docs/evaluations/` | benchmark evaluations | excluded |
| `README.md` | overview (`<= 60` prose lines) pointing at `docs/reference/` | `intro` and `quickstart` snippets on `docs/index.md` |
| docstrings in `src/dop_burst/` | the backend adapter API | rendered into `docs/reference/api.md` |

## Style

- Write in English, one sentence per line, on every page under `docs/reference/`, `docs/recipes/`, and `docs/contributing/documentation.md`.
- `tests/test_docs.py` enforces the one-sentence-per-line rule automatically.
- State facts plainly in present tense: what a key does, what a command prints, and what blocks a run.
- State target behaviour positively; pair any hard guardrail with the positive action.
- List configuration keys as `` `key`: what it does (default `x`). ``
- Wrap every identifier, flag, key, command, path, and exit code in backticks.
- Use the canonical terms from `CONTEXT.md` (`target`, `route`, `backend`, `adapter`, `slot`, `bundle`, `expected tree`, `wrapper`, `mark`, `exit line`, `watchdog`, `cost brake`, `ledger`, `handle`).
- Write Google-style docstrings (`Args:`, `Returns:`, `Raises:`) on every public API symbol so `mkdocstrings` renders cleanly under strict mode.

## Diagrams

A diagram explains an abstract concept with three or more interacting parts or state transitions.
Leave flat key lists and single steps as prose or tables.

| The concept is | Draw a |
|---|---|
| layers, modules, or plugin sockets | `flowchart TB` |
| routing decisions or fallback chains | `flowchart TD` |
| local-to-remote execution lifecycle | `sequenceDiagram` |

- Write diagrams in Mermaid inside a fenced `mermaid` block so GitHub and Zensical both render them.
- Introduce each diagram in one sentence and keep the surrounding prose complete without the diagram.
- Keep each diagram to at most 12 nodes and label nodes with real identifiers and `CONTEXT.md` terms.

## Links and includes

- Link between doc pages with relative `.md` paths such as `[Policy](policy.md#limits)`.
- Link to repository files outside `docs/` with absolute GitHub URLs (`https://github.com/dop-hq/burst/blob/main/<path>`) so links remain valid both standalone and when mounted under `docs/burst/` in the unified `dop` platform site.
- `docs/index.md` includes `README.md:intro` and `README.md:quickstart` through `--8<--` snippets; keep those two sections free of markdown links.
- `docs/contributing/index.md` includes `CONTRIBUTING.md` verbatim; keep every link in `CONTRIBUTING.md` absolute or an anchor.
- Add every new tracked page under `docs/` to `nav` in `zensical.toml`.

## Checks

```bash
uv run --group docs zensical build --strict   # fails on broken links, anchors, or docstring warnings
uv run --group docs zensical serve            # preview at http://localhost:8000
uv run pytest tests/test_docs.py -q           # enforces style, nav, README, and snippet rules
```
