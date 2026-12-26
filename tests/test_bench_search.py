"""SPEC:hybrid-search/качество/сравнение-выдачи"""

import importlib
import json
import os
import socket
import stat
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
try:
    b = importlib.import_module("bench_search")
finally:
    sys.path.pop(0)


def snapshot():
    files = {"versions/1": "d" * 64}
    return dict(
        version="1.15.0",
        binary_sha256="b" * 64,
        files=files,
        index_sha256=b.bench.sha(b.bench.encode(files)),
        settings=dict(
            network="lo",
            offline=True,
            multilingual=True,
            k=8,
            threads=1,
            candidates=30,
            index_version="Lance 1",
            command="funes mcp",
            embed="intfloat/multilingual-e5-small",
            rerank="Alibaba-NLP/gte-reranker-modernbert-base",
            env="PrivateNetwork=yes RestrictAddressFamilies=AF_UNIX HF_HUB_OFFLINE=1 FUNES_NO_TELEMETRY=1",
        ),
    )


def test_shared_population_is_current():
    docs, questions, limit = b.inputs()["visible"]
    assert (len(docs), len(questions), limit) == (484, 275, 8)
    assert [q.query for q in questions if q.category == "paraphrase"] == [
        q.query for q in b.bench.corpus()[1] if q.category == "paraphrase"
    ]
    assert {d["project_id"] for d in docs} == {"bench-search"}
    assert all(
        not r["id"].startswith(("early-", "disputed-", "south-", "north-"))
        for r in docs
    )
    turns = [
        json.loads(line)
        for line in b.source_files()["visible.funes.jsonl"].splitlines()
    ]
    assert [(t["session_id"], t["blocks"][0]["text"]) for t in turns] == [
        (d["id"], d["text"]) for d in docs
    ]


def test_permission_only_for_candidate(tmp_path):
    records, cases, _ = b.inputs()["full"]
    a, bdir = tmp_path / "first", tmp_path / "second"
    a.mkdir()
    bdir.mkdir()
    sock = tmp_path / "tunnel"
    b.configure(a, records, None)
    b.configure(bdir, records, sock)
    assert not (a / "search.json").exists()
    assert (a / "state.json").read_bytes() == (bdir / "state.json").read_bytes()
    grant = bdir / "search.json"
    assert stat.S_IMODE(grant.stat().st_mode) == 0o600
    assert b.read(grant) == dict(version=1, projects=["bench-search"], socket=str(sock))
    assert {c.project for c in cases if c.category == "isolation"} == {"north", "south"}


@pytest.mark.parametrize(
    "field,value",
    [
        ("network", "eth0"),
        ("offline", False),
        ("threads", 2),
        ("k", 5),
        ("candidates", 8),
        ("env", "HF_HUB_OFFLINE=1"),
    ],
)
def test_reject_unsafe_reference(field, value):
    metadata = snapshot()
    metadata["settings"][field] = value
    with pytest.raises(ValueError, match="isolation"):
        b.reference(metadata)


def test_bad_trace_denied_before_socket(tmp_path):
    # Avoid a long macOS Unix path, which has a 104-byte system limit.
    with b.tempfile.TemporaryDirectory(
        dir=Path(b.tempfile.gettempdir()).resolve()
    ) as d:
        with b.trace_socket(Path(d), tmp_path / "missing", []) as (proxy, events):
            payload = b.bench.encode(
                dict(inputs=["passage: private"], normalize=True, truncate=True)
            )
            with socket.socket(socket.AF_UNIX) as client:
                client.settimeout(2)
                client.connect(str(proxy))
                client.sendall(
                    b"POST /embed HTTP/1.0\r\nContent-Length: "
                    + str(len(payload)).encode()
                    + b"\r\n\r\n"
                    + payload
                )
                with b.http.client.HTTPResponse(client) as response:
                    response.begin()
                    assert response.status == 502
                    assert b"private" not in response.read()
            assert events == [{"error": "TEI request failed"}]


def test_each_fragment_counts_before_dedup():
    case = b.bench.Case("multi", "when", ("p", "q"))
    row = dict(query="when", ms=12, error="", ids=["x"] * 7 + ["q"], rank=8)
    other = case._replace(query="another")
    err = dict(query="another", ms=10, error="timeout", ids=[], rank=None)
    score = b.summary([row, err], [case, other], {"p", "x", "q"}, 8)
    assert score["ranks"] == [8, None]
    assert (score["top1"], score["topk"], score["errors"]) == (0, 0.5, 1)
    with pytest.raises(ValueError, match="rank"):
        b.summary([dict(row, ids=["q"] + ["x"] * 7)], [case], {"p", "x", "q"}, 8)
    with pytest.raises(ValueError):
        b.summary([row], [case, other], {"p", "x", "q"}, 8)


@pytest.fixture
def frozen(tmp_path):
    # Separate, explicitly synthetic files, never project builds or release evidence.
    a = SimpleNamespace(
        dir=tmp_path,
        mode="freeze",
        baseline=tmp_path / "old",
        candidate=tmp_path / "new",
        socket=tmp_path / "tunnel",
    )
    a.baseline.write_bytes(b"original")
    a.candidate.write_bytes(b"candidate")
    (tmp_path / "funes-before.json").write_text(json.dumps(snapshot()))
    assert b.execute(a)
    return a


def test_binary_replaced(frozen):
    frozen.candidate.write_bytes(b"replaced")
    frozen.mode = "verify"
    with pytest.raises(ValueError, match="manifest"):
        b.execute(frozen)


def test_labels_replaced(frozen):
    (frozen.dir / "questions.jsonl").write_text("")
    frozen.mode = "verify"
    with pytest.raises(ValueError, match="input changed"):
        b.execute(frozen)


def test_index_changed(frozen):
    meta = snapshot()
    meta["files"]["parts/a"] = "f" * 64
    meta["index_sha256"] = b.bench.sha(b.bench.encode(meta["files"]))
    (frozen.dir / "funes-after.json").write_text(json.dumps(meta))
    frozen.mode = "report"
    with pytest.raises(ValueError, match="snapshot"):
        b.execute(frozen)


def test_trace_requires_one_bounded_call_per_query():
    docs, cases, _ = b.inputs()["visible"]
    trace = [
        dict(ms=1, inputs=[b.bench.sha(("passage: " + r["text"]).encode())])
        for r in docs
    ]
    trace += [
        dict(ms=2, seq=i, inputs=[b.bench.sha(("query: " + c.query).encode())])
        for i, c in enumerate(cases, 1)
    ]
    b.verify_trace(trace, cases)
    for bad in (
        trace[:-1],
        trace + [trace[-1]],
        trace[:-1] + [dict(trace[-1], ms=2000)],
        trace[1:],
    ):
        with pytest.raises(ValueError):
            b.verify_trace(bad, cases)


def test_independent_replay_catches_false_report(frozen):
    d = frozen.dir
    (d / "funes-after.json").write_text(json.dumps(snapshot()))
    docs = b.inputs()["visible"][0]
    for group, (_, cases, _) in b.inputs().items():
        trace = [
            dict(ms=1, inputs=[b.bench.sha(("passage: " + r["text"]).encode())])
            for r in docs
        ]
        trace += [
            dict(ms=2, seq=i, inputs=[b.bench.sha(("query: " + c.query).encode())])
            for i, c in enumerate(cases, 1)
            if c.category in ("facts", "paraphrase", "relations", "multi")
        ]
        (d / f"{group}-trace.jsonl").write_bytes(b.lines(trace))
        rows = [
            dict(
                query=c.query,
                ids=list(c.expected),
                ms=1,
                error="",
                rank=1 if c.expected else None,
            )
            for c in cases
        ]
        (d / f"candidate-{group}.jsonl").write_bytes(b.lines(rows))
        if group == "visible":
            for name in b.FUNES:
                (d / (name + ".jsonl")).write_bytes(b.lines(rows))
        else:
            for r, c in zip(rows, cases):
                if c.category == "paraphrase" and "цена" not in c.query:
                    r.update(ids=[], rank=None)
        (d / f"baseline-{group}.jsonl").write_bytes(b.lines(rows))
    frozen.mode = "report"
    assert b.execute(frozen)
    frozen.mode = "verify"
    assert b.execute(frozen)
    path = d / "report.json"
    edited = b.read(path)
    edited["results"]["candidate-visible"]["top1"] = 0.25
    path.write_text(json.dumps(edited))
    with pytest.raises(ValueError, match="measurements"):
        b.execute(frozen)
    path = d / "funes-repeat.jsonl"
    rows = [json.loads(r) for r in path.read_bytes().splitlines()]
    rows[0].update(ids=[], rank=None)
    path.write_bytes(b.lines(rows))
    with pytest.raises(ValueError, match="reproducible"):
        b.execute(frozen)


@pytest.mark.skipif(
    os.environ.get("TWINCTX_SEARCH_LIVE") != "1",
    reason="Нужны реальные замеры TwinCTX и Funes",
)
def test_live_search_comparison(capsys):
    """Пересчитать завершённый прогон без новых запросов к моделям."""
    root = Path(__file__).resolve().parents[1]
    work = root / ".mshift"
    directory = work / "evidence/twin-hybrid-search"
    args = SimpleNamespace(
        mode="verify",
        dir=directory,
        baseline=work / "baseline-search",
        candidate=work / "candidate-search",
        socket=Path(os.environ["TWINCTX_SEARCH_SOCKET"]),
    )
    assert args.socket.is_absolute()
    assert (directory / "report.json").is_file(), "Нет итогового отчёта"
    assert b.execute(args)
    current = b.report(args, b.manifest(args))
    assert current == b.read(directory / "report.json")
    assert current["passed"] is True

    # Считаем попадания прямо по ID, без rank и агрегатов стенда.
    cases = b.inputs()["visible"][1]
    assert len(cases) == 275
    for name in ("candidate-visible", "funes", "funes-repeat"):
        lines = (directory / f"{name}.jsonl").read_bytes().splitlines()
        rows = [json.loads(line) for line in lines]
        for k, metric in ((1, "top1"), (8, "topk")):
            hits = sum(
                bool(set(row["ids"][:k]).intersection(case.expected))
                for row, case in zip(rows, cases, strict=True)
            )
            assert current["results"][name][metric] == hits / 275
    assert current["results"]["baseline-full"]["paraphrase"] == 25
    assert current["results"]["candidate-full"]["paraphrase"] > 25

    with tempfile.NamedTemporaryFile(
        dir=directory, prefix="live-comparison-", suffix=".json", delete=False
    ) as artifact:
        artifact.write(b.bench.encode(current))
    result = {
        "scenario": "hybrid-search/качество/сравнение-выдачи",
        "execution": "live",
        "status": "PASS",
        "evidence": [str(Path(artifact.name).relative_to(root))],
    }
    with capsys.disabled():
        print(
            "\nMSHIFT_PRODUCT_RESULT:" + json.dumps(result, ensure_ascii=False),
            flush=True,
        )
