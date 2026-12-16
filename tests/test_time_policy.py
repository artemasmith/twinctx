"""Behaviour shared by standalone Python, the optional Go resolver and QMD."""

import hashlib
import sys

import pytest

from stores.sqlite import SqliteStore, memory_canon_path
from twinctx import AssembleRequest, Engine, cli, qmd_client
from twinctx.memory import MemoryDraft, remember
from twinctx.qmd_memory import document


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("TWINCTX_MEMORY_CANON", str(tmp_path / "canon.jsonl"))
    db = SqliteStore(tmp_path / "index.db")
    try:
        yield db
    finally:
        db.db.close()


@pytest.mark.parametrize("qmd", ["0", "1"])
@pytest.mark.parametrize("standalone", [True, False])
def test_history(store, monkeypatch, qmd, standalone):
    # SPEC:policy/memory/compatibility
    # SPEC:policy/memory/time
    # SPEC:policy/memory/versions
    if standalone:
        monkeypatch.setenv("TWINCTX_POLICY_BIN", "")
    monkeypatch.setenv("TWINCTX_QMD_ENABLED", qmd)
    old = remember(
        store,
        MemoryDraft("Interview policy requires three rounds.", valid_from="2026-01-01"),
    )
    new = remember(
        store,
        MemoryDraft(
            "Interview policy requires five rounds.",
            supersedes=old,
            valid_from="2026-02-01T01:00:00+03:00",
        ),
    )
    seed = store.get([old])[old]
    hit = {
        "id": old,
        "score": 0.92,
        "sha256": hashlib.sha256(document(seed)).hexdigest(),
    }
    monkeypatch.setattr(qmd_client, "hits", lambda *_: [hit])
    history = memory_canon_path().read_bytes()

    def selected(at):
        atoms, _ = Engine(store).search(
            AssembleRequest(query="Interview policy", as_of=at)
        )
        if qmd == "1":
            assert atoms[0].extra["matched_memory_id"] == old
        return [a.id for a in atoms]

    assert selected("2026-01-31T21:59:59Z") == [old]
    assert selected("2026-01-31T22:00:00Z") == [new]
    assert (
        selected("2026-01-31T23:00:00Z")
        == selected("2026-02-01T02:00:00+03:00")
        == [new]
    )
    assert memory_canon_path().read_bytes() == history


@pytest.mark.parametrize(
    "bad", ["2026-99-99", "2026-02-01T00:00:00", "2026-01-01T00:00:00+03:60"]
)
def test_invalid_instant_rejected_before_io(store, monkeypatch, bad):
    # SPEC:policy/memory/time
    with pytest.raises(ValueError):
        Engine(store).search(AssembleRequest(query="nothing", as_of=bad))
    with pytest.raises(ValueError):
        remember(store, MemoryDraft("bad date", valid_from=bad))
    assert not memory_canon_path().exists()
    monkeypatch.setattr(sys, "argv", ["twinctx", "query", "nothing", "--as-of", bad])
    with pytest.raises(SystemExit) as error:
        cli.main()
    assert error.value.code == 2


def test_neighbor_utc_before_limit(store):
    # SPEC:policy/memory/versions
    seed = remember(store, MemoryDraft("seed", valid_from="2026-01-01"))
    target = remember(
        store, MemoryDraft("target", valid_from="2026-02-01T01:00:00+03:00")
    )
    with store.db:
        store.db.execute(
            "insert into edges(src,dst,kind,basis,valid_from,valid_to) values(?,?,'link','ref',?,?)",
            (seed, target, "2026-02-01T01:00:00+03:00", "2026-02-01T02:00:00+03:00"),
        )
    assert [
        e["nb"] for e in store.neighbors([seed], 1, as_of="2026-01-31T22:00:00Z")
    ] == [target]
    assert store.neighbors([seed], 1, as_of="2026-01-31T23:00:00Z") == []


@pytest.mark.parametrize("standalone", [True, False])
def test_conflict_and_corruption(store, monkeypatch, standalone):
    # SPEC:policy/memory/conflict
    if standalone:
        monkeypatch.setenv("TWINCTX_POLICY_BIN", "")
    monkeypatch.setenv("TWINCTX_QMD_ENABLED", "0")
    parent = remember(
        store, MemoryDraft("Interview policy before", valid_from="2026-01-01")
    )
    remember(
        store,
        MemoryDraft(
            "Interview policy after", supersedes=parent, valid_from="2026-02-01"
        ),
    )
    fork = remember(
        store, MemoryDraft("Interview policy alternative", valid_from="2026-03-01")
    )
    request = AssembleRequest(query="Interview policy", graph=False, as_of="2026-04-01")
    with store.db:
        store.db.execute("update atoms set supersedes=? where id=?", (parent, fork))
    conflict = Engine(store).assemble(request)
    assert conflict["manifest"]["status"] == "ambiguous"
    assert conflict["packed"] == ""
    with store.db:
        store.db.execute("update atoms set valid_to='2026-99-99' where id=?", (fork,))
    corrupted = Engine(store).assemble(request)
    assert corrupted["manifest"]["status"] == "degraded"
    assert corrupted["packed"] == ""


def test_policy_bridge_sends_one_metadata_batch(store, monkeypatch, tmp_path):
    # SPEC:policy/memory/compatibility
    import json
    from twinctx import time_policy

    first = remember(
        store, MemoryDraft("Interview policy private A", valid_from="2026-01-01")
    )
    second = remember(
        store, MemoryDraft("Interview policy private B", valid_from="2026-01-02")
    )
    monkeypatch.setenv("TWINCTX_QMD_ENABLED", "0")
    monkeypatch.setenv("TWINCTX_POLICY_BIN", str(tmp_path / "unavailable"))
    calls = []

    def unavailable(*args, **kwargs):
        calls.append(json.loads(kwargs["input"]))
        raise FileNotFoundError

    monkeypatch.setattr(time_policy.subprocess, "run", unavailable)
    result = Engine(store).assemble(
        AssembleRequest(query="Interview policy", graph=False, as_of="2026-04-01")
    )
    assert result["manifest"]["status"] == "degraded"
    assert result["packed"] == ""
    assert len(calls) == 1
    assert calls[0]["as_of"] == "2026-04-01"
    rows = calls[0]["records"]
    assert {r["id"] for r in rows} == {first, second}
    assert all(
        set(row) <= {"id", "valid_from", "valid_to", "supersedes", "project_id", "hash"}
        for row in rows
    )
    assert "private" not in json.dumps(rows)
