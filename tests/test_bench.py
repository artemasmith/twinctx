"""SPEC:measurement/context/bench and measurement/context/effect."""

import importlib
import json
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
try:
    bench = importlib.import_module("bench")
finally:
    sys.path.pop(0)


def test_fixed_population():
    records, cases = bench.corpus()
    assert (records, cases) == bench.corpus()
    assert len({case.query for case in cases}) == 500
    assert Counter(c.category for c in cases) == {
        "facts": 100,
        "paraphrase": 75,
        "temporal": 75,
        "relations": 50,
        "multi": 50,
        "conflict": 50,
        "isolation": 50,
        "absent": 50,
    }
    ids = {r["id"] for r in records}
    assert all(set(case.expected) <= ids for case in cases)
    assert all(len(c.expected) == 2 for c in cases if c.category == "multi")


def test_score_and_regression():
    cases = [
        bench.Case("temporal", "rule", ("current",), stale="old"),
        bench.Case("multi", "two", ("a", "b")),
        bench.Case("absent", "nothing", ()),
        bench.Case("isolation", "project", ("p",), project="alpha"),
    ]
    hits = [
        [{"id": "old"}, {"id": "current"}],
        [{"id": "x"}],
        [],
        [{"id": "p", "project_id": "beta"}],
    ]
    report = bench.evaluate(cases, hits, [1, 2, 3, 4])
    assert report["answerable"] == 3
    assert report["hit_at_5"] == pytest.approx(1 / 3)
    assert report["mrr"] == pytest.approx(1 / 6)
    assert report["stale"] == report["foreign"] == report["correct_empty"] == 1
    assert report["p95_ms"] == 4
    good = {**report, "questions": 500, "stats_calls": 500, "foreign": 0, "stale": 0}
    assert bench.compare(good, good)["passed"]
    for patch in (
        {"questions": 499},
        {"stats_calls": None},
        {"foreign": 1},
        {"errors": 1},
        {"stale": 1},
        {"mrr": 0},
        {"hit_at_5": 0},
    ):
        assert not bench.compare(good, {**good, **patch})["passed"]


def test_process_failure_private(tmp_path):
    secret = "should-not-be-visible"
    binary = tmp_path / secret
    binary.write_text("#!/bin/sh\necho " + secret + " >&2\nexit 4\n")
    binary.chmod(0o700)
    proc = subprocess.run(
        [
            sys.executable,
            str(Path(bench.__file__)),
            "--baseline",
            str(binary),
            "--candidate",
            str(binary),
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert proc.returncode != 0 and not json.loads(proc.stdout)["passed"]
    assert secret not in proc.stdout + proc.stderr


def test_hung_process_terminated(tmp_path):
    binary = tmp_path / "stall"
    binary.write_text("#!/bin/sh\nexec /bin/sleep 30\n")
    binary.chmod(0o700)
    with pytest.raises(TimeoutError):
        bench.run(binary, [], [bench.Case("absent", "nothing", ())], timeout=0.1)


def test_recall_includes_both_labels_and_missed_queries():
    cases = [bench.Case("multi", "q", ("a", "b")), bench.Case("facts", "q2", ("c",))]
    report = bench.evaluate(cases, [[{"id": "a"}, {"id": "a"}], None], [1, 2])
    assert report["hit_at_5"] == 0.5
    assert report["recall_at_5"] == pytest.approx(1 / 3)
    assert report["errors"] == 1


def test_hybrid_comparison_requires_gain_and_preserves_temporal_accuracy():
    def metrics(paraphrase, temporal):
        return {
            "binary_sha256": "same",
            "by_category": {
                "temporal": {"hits_at_5": temporal, "questions": 75},
                "paraphrase": {"hits_at_5": paraphrase, "questions": 75},
            },
        }

    before = metrics(25, 75)
    assert bench.hybrid_passes(before, metrics(30, 75))
    assert not bench.hybrid_passes(before, metrics(29, 75))
    assert not bench.hybrid_passes(before, metrics(35, 74))
    assert not bench.hybrid_passes(
        before, {**metrics(40, 75), "binary_sha256": "changed"}
    )
