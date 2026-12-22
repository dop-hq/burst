## Summary

<!-- Describe what changed and why. -->

## Related issue

<!-- Link any related issue, e.g. Fixes #123. -->

## Premises and migration impact

- **ADR-0001 check:** Does this change uphold premises B1–B5 and the placement test in `docs/adr/0001-architecture.md`? If it amends a premise, link the new ADR.
- **Migration impact:** State what this means for existing policies, caches, or backend plugins (or that nothing needs migrating).

## Checklist

- [ ] Tests cover the new or changed behaviour
- [ ] `uv run pytest -q && uv run ruff check src tests packages && uv run mypy && uv run --group docs zensical build --strict` passes
- [ ] Commit messages follow [CONTRIBUTING.md](CONTRIBUTING.md#commit-form) (subject, unwrapped body lines, trailers)
- [ ] If this breaks the policy schema or provisional plugin API in `0.x`, a `CHANGELOG.md` entry is included
