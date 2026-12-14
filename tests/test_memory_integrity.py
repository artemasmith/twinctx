import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pytest

from stores.sqlite import SqliteStore, memory_canon_path
from twinctx import contracts
from twinctx.memory import MemoryDraft, remember


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.delenv("TWINCTX_EXPERIMENTAL_MEMORY_PROTOCOL", raising=False)
    monkeypatch.setenv("TWINCTX_MEMORY_CANON", str(tmp_path / "atoms.jsonl"))
    db = SqliteStore(tmp_path / "index")
    try:
        yield db
    finally:
        db.db.close()


def journal():
    return [json.loads(line) for line in memory_canon_path().read_text().splitlines()]


def snapshot(store):
    return (
        memory_canon_path().read_bytes(),
        list(store.db.execute("select * from atoms order by id")),
        list(store.db.execute("select * from atoms_fts order by atom_id")),
    )


def rejected(store, draft):
    before = snapshot(store)
    with pytest.raises(ValueError):
        remember(store, draft)
    assert snapshot(store) == before


def test_same_millisecond(store, monkeypatch):
    # SPEC:MEM-1
    monkeypatch.setattr(time, "time", lambda: 1770000000.123)
    texts = [f"decision {i}" for i in range(1000)]
    ids = [remember(store, MemoryDraft(text, about="release")) for text in texts]
    assert len(set(ids)) == 1000
    assert all(re.fullmatch("[a-f0-9]{16}", key) for key in ids)
    assert [(a["id"], a["text"]) for a in journal()] == list(zip(ids, texts))
    assert dict(store.db.execute("select id,text from atoms")) == dict(zip(ids, texts))
    assert dict(store.db.execute("select atom_id,text from atoms_fts")) == dict(
        zip(ids, texts)
    )


def test_identity_retries(store, monkeypatch):
    # SPEC:MEM-2
    draft = MemoryDraft("first", identity="key")
    monkeypatch.setattr(contracts, "now", lambda: "2026-01-01T00:00:00+00:00")
    assert remember(store, draft) == "key"
    before = snapshot(store)
    monkeypatch.setattr(contracts, "now", lambda: "2026-01-02T00:00:00+00:00")
    for _ in range(100):
        assert remember(store, draft) == "key"
    assert snapshot(store) == before
    assert len(journal()) == 1
    rejected(store, replace(draft, text="different"))


def test_conflicting_identity(store):
    # SPEC:MEM-2
    draft = MemoryDraft("first", identity="key", valid_from="2026-01-01")
    remember(store, draft)
    rejected(store, replace(draft, valid_from="2026-01-02"))
    rejected(store, replace(draft, text="second"))


def test_stale_parent_and_successful_retry(store):
    # SPEC:MEM-3
    root = remember(store, MemoryDraft("first", valid_from="2026-01-01"))
    draft = MemoryDraft(
        "second", identity="feb", valid_from="2026-02-01", supersedes=root
    )
    remember(store, draft)
    rejected(store, MemoryDraft("third", valid_from="2026-03-01", supersedes=root))
    before = snapshot(store)
    assert remember(store, draft) == "feb"
    assert snapshot(store) == before
    assert store.get([root])[root].valid_to == "2026-02-01"
    assert [row["id"] for row in journal()] == [root, "feb"]


def test_concurrent_replacements(store, tmp_path):
    # SPEC:MEM-3
    root = remember(store, MemoryDraft("first", valid_from="2026-01-01"))
    barrier = Barrier(2)

    def write(day):
        other = SqliteStore(tmp_path / "index")
        try:
            barrier.wait(timeout=10)
            return remember(other, MemoryDraft(day, valid_from=day, supersedes=root))
        except ValueError:
            return None
        finally:
            other.db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(write, ["2026-02-01", "2026-03-01"]))
    assert results.count(None) == 1
    winner = next(filter(None, results))
    assert [row["id"] for row in journal()] == [root, winner]
    family = {a.id: a for a in store.memory_family(root)}
    assert set(family) == {root, winner}
    assert (
        family[root].valid_to == family[winner].valid_from == journal()[1]["valid_from"]
    )
    assert family[winner].supersedes == root and not family[winner].valid_to


@pytest.mark.parametrize(
    "parent,day",
    [
        ("child", "2026-02-01"),
        ("missing", "2026-02-01"),
        ("note", "2026-02-01"),
        ("closed", "2026-02-01"),
        ("root", "2026-02-30"),
        ("root", "2026-02-01T10:00:00"),
        ("root", "2025-12-31"),
        ("root", "2026-01-01"),
        ("root", "2026-01-01T03:00:00+03:00"),
    ],
)
def test_invalid_history(store, parent, day):
    # SPEC:MEM-4
    for key in ("root", "closed"):
        remember(store, MemoryDraft(key, identity=key, valid_from="2026-01-01"))
    store.close_memory("closed", "2026-01-09")
    store.replace_source(
        "doc", "vault", "hash", [contracts.Atom("note", "doc", "vault", "text")]
    )
    rejected(
        store, MemoryDraft("new", identity="child", supersedes=parent, valid_from=day)
    )


def test_random_collision_cannot_replace_a_fact(store, monkeypatch):
    # SPEC:MEM-1
    monkeypatch.setattr("secrets.token_hex", lambda n: "a" * (2 * n))
    remember(store, MemoryDraft("original"))
    rejected(store, MemoryDraft("different"))


def test_legacy_index_with_open_parent_and_child(store):
    # SPEC:MEM-3. Raw historical JSONL can lack the parent's derived end date.
    root = remember(store, MemoryDraft("original", valid_from="2026-01-01"))
    remember(store, MemoryDraft("updated", supersedes=root, valid_from="2026-02-01"))
    with store.db:
        store.db.execute("update atoms set valid_to='' where id=?", (root,))
    rejected(store, MemoryDraft("fork", supersedes=root, valid_from="2026-03-01"))
