"""Keep every test, the backend packages' included, apart from a `dop-burst` run around pytest."""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _no_outer_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unset the run id and group a surrounding `dop-burst` call exports."""
    monkeypatch.delenv("DOP_BURST_RUN_ID", raising=False)
    monkeypatch.delenv("DOP_BURST_GROUP", raising=False)
