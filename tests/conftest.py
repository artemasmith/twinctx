"""Keep test writes out of the user's journal, even on direct pytest runs."""

import pytest


@pytest.fixture(autouse=True)
def isolated_memory(tmp_path, monkeypatch):
    monkeypatch.setenv("HARNESS_HOME", str(tmp_path))
    monkeypatch.setenv("TWINCTX_MEMORY_CANON", str(tmp_path / "test-memory.jsonl"))
    monkeypatch.setenv("TWINCTX_DB", str(tmp_path / "test-memory.db"))
