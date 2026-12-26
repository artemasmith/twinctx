"""Синтетический стенд TwinCtx. Funes запускается отдельно на изолированном сервере.

freeze фиксирует состав испытания до запросов, run выполняет только обе сборки Go.
Для report и verify нужны funes-{before,after}.json и {funes,funes-repeat}.jsonl.
Строка ответа содержит query, ids (в исходном порядке), ms, error и rank (1…8
либо null). Внешняя изоляция подтверждается оператором в снимках сервера.
probe служит для отладки и не создаёт допуска.
"""

import argparse
import http.client
import json
import math
import os
import select
import socket
import socketserver
import stat
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler
from pathlib import Path

import bench

PROJECT = "bench-search"
MODEL = "intfloat/multilingual-e5-small"
INDEX = "search-vectors.sqlite"
TIMEOUT = 10
FUNES = ("funes", "funes-repeat")
GO = ("baseline", "candidate")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def lines(rows):
    return b"".join(bench.encode(r) + b"\n" for r in rows)


def inputs():
    records, cases = bench.corpus()
    full = [dict(r, project_id=r.get("project_id", PROJECT)) for r in records]
    controls = [c._replace(project=c.project or PROJECT) for c in cases]
    visible = [
        dict(id=r["id"], text=r["text"], project_id=PROJECT)
        for r in records
        if not r.get("project_id") and not r["id"].startswith(("disputed-", "early-"))
    ]
    questions = [
        c
        for c in controls
        if c.category in {"facts", "paraphrase", "relations", "multi"}
    ]
    ids = {d["id"] for d in visible}
    require(
        len(ids) == len(visible) == 484
        and len(questions) == 275
        and all(c.expected and set(c.expected) <= ids for c in questions),
        "unexpected benchmark population",
    )
    return {"full": (full, controls, 5), "visible": (visible, questions, 8)}


def source_files():
    records, cases = bench.corpus()
    docs, questions, _ = inputs()["visible"]
    turns = [
        dict(
            format=1,
            session_id=d["id"],
            turn_uuid=f"v-{i}",
            seq=0,
            ts="2026-09-18T09:41:07Z",
            role="user",
            harness="opencode",
            cwd="/tmp/example",  # nosec B108 — синтетическое поле JSONL, не путь записи
            blocks=[dict(block_type="text", text=d["text"])],
        )
        for i, d in enumerate(docs)
    ]
    return {
        "corpus.jsonl": lines(records),
        "labels.jsonl": lines(c._asdict() for c in cases),
        "visible.jsonl": lines(docs),
        "visible.funes.jsonl": lines(turns),
        "questions.jsonl": lines(c._asdict() for c in questions),
    }


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    return bench.sha(path.read_bytes())


def valid_hash(value):
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(c in "0123456789abcdef" for c in value)
    )


def reference(snapshot):
    files = snapshot["files"]
    cfg = snapshot["settings"]
    require(
        snapshot["version"] == "1.15.0"
        and valid_hash(snapshot["binary_sha256"])
        and files
        and all(
            p
            and not Path(p).is_absolute()
            and ".." not in Path(p).parts
            and valid_hash(h)
            for p, h in files.items()
        )
        and snapshot["index_sha256"] == bench.sha(bench.encode(files)),
        "invalid Funes version or index",
    )
    require(
        cfg["network"] == "lo"
        and cfg["offline"] is True
        and cfg["multilingual"] is True
        and cfg["threads"] == 1
        and cfg["k"] == 8
        and cfg["candidates"] == 30
        and cfg["command"]
        and cfg["index_version"]
        and cfg["embed"] == MODEL
        and cfg["rerank"] == "Alibaba-NLP/gte-reranker-modernbert-base"
        and {
            "HF_HUB_OFFLINE=1",
            "FUNES_NO_TELEMETRY=1",
            "PrivateNetwork=yes",
            "RestrictAddressFamilies=AF_UNIX",
        }
        <= set(cfg["env"].split()),
        "missing isolation or invalid Funes settings",
    )
    return snapshot


def manifest(args, freeze=False):
    paths = {}
    for name, data in source_files().items():
        path = args.dir / name
        if freeze and not path.exists():
            path.write_bytes(data)
        require(path.read_bytes() == data, "input changed: " + name)
        paths[name] = bench.sha(data)
    binaries = {k: digest(getattr(args, k)) for k in GO}
    require(binaries["baseline"] != binaries["candidate"], "identical builds")
    return {
        "binaries": binaries,
        "inputs": paths,
        "funes": reference(read(args.dir / "funes-before.json")),
        "go": dict(
            baseline="09e6684",
            candidate=binaries["candidate"],
            model=MODEL,
            dimensions=384,
            socket=str(args.socket),
            project=PROJECT,
            arguments=["-dir", "DIR"],
            index_arguments=["-dir", "DIR", "-index-search"],
            env={"HOME": "DIR", "TMPDIR": "DIR", "PATH": os.defpath},
            limits={"full": 5, "visible": 8},
            timeout_seconds=TIMEOUT,
            platform=sys.platform,
            runner=digest(Path(__file__)),
            bench=digest(Path(bench.__file__)),
        ),
    }


# Единственная точка отправки стенда — операторский Unix-сокет. Разрешаем
# только заранее известные синтетические строки и не сохраняем тела ответов TEI.
@contextmanager
def trace_socket(directory, upstream, cases):
    path = directory / "tei.sock"
    allowed = {"passage: " + d["text"] for d in inputs()["visible"][0]}
    allowed.update(
        "query: " + c.query for c in cases if c.project == PROJECT and not c.date
    )
    events = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            start = time.monotonic()
            try:
                size = int(self.headers.get("Content-Length", "0"))
                require(self.path == "/embed" and 0 < size <= 1 << 20, "bad endpoint")
                body = self.rfile.read(size)
                data = json.loads(body)
                batch = data["inputs"]
                require(
                    isinstance(batch, list)
                    and batch
                    and all(t in allowed for t in batch),
                    "invalid input",
                )
                require(
                    data == dict(inputs=batch, normalize=True, truncate=True),
                    "bad payload",
                )
                body = bench.encode(data)
                size = len(body)
                with socket.socket(socket.AF_UNIX) as sock:
                    sock.settimeout(TIMEOUT)
                    sock.connect(str(upstream))
                    sock.sendall(
                        b"POST /embed HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
                        b"Connection: close\r\nContent-Length: "
                        + str(size).encode()
                        + b"\r\n\r\n"
                        + body
                    )
                    with http.client.HTTPResponse(sock) as res:
                        res.begin()
                        require(res.status == 200, "TEI failure")
                        response = res.read(1 << 20)
                vectors = json.loads(response)
                require(
                    len(vectors) == len(batch)
                    and all(
                        len(v) == 384 and abs(math.hypot(*v) - 1) < 0.001
                        for v in vectors
                    ),
                    "invalid vector",
                )
                events.append(
                    dict(
                        inputs=[bench.sha(v.encode()) for v in batch],
                        ms=(time.monotonic() - start) * 1000,
                    )
                )
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(response)))
                self.end_headers()
                self.wfile.write(response)
            except (
                OSError,
                ValueError,
                TypeError,
                KeyError,
                http.client.HTTPException,
            ):
                events.append({"error": "TEI request failed"})
                self.send_error(502)

    with socketserver.UnixStreamServer(str(path), Handler) as server:
        path.chmod(0o600)
        thread = threading.Thread(
            target=server.serve_forever, args=(0.02,), daemon=True
        )
        thread.start()
        try:
            yield path, events
        finally:
            server.shutdown()
            thread.join()


def configure(directory, records, upstream):
    snapshot = {
        "Heads": {},
        "Records": {bench.sha(bench.encode(r)): r for r in records},
    }
    (directory / "state.json").write_bytes(bench.encode(snapshot))
    if upstream is not None:
        with (directory / "search.json").open("xb") as f:
            os.fchmod(f.fileno(), 0o600)
            f.write(
                bench.encode(dict(version=1, projects=[PROJECT], socket=str(upstream)))
            )


def request(proc, seq, case, limit):
    args = dict(query=case.query, project_id=case.project, limit=limit)
    if case.date:
        args["as_of"] = case.date
    msg = dict(
        jsonrpc="2.0",
        id=seq,
        method="tools/call",
        params=dict(name="twinctx_search", arguments=args),
    )
    deadline = time.monotonic() + TIMEOUT
    proc.stdin.write(bench.encode(msg) + b"\n")
    proc.stdin.flush()
    raw = bytearray()
    while not raw.endswith(b"\n"):
        left = deadline - time.monotonic()
        if left <= 0 or not select.select([proc.stdout], [], [], left)[0]:
            raise TimeoutError
        chunk = os.read(proc.stdout.fileno(), 65536)
        require(chunk and len(raw) + len(chunk) <= 1 << 20, "bad MCP frame")
        raw.extend(chunk)
    reply = json.loads(raw)
    require(reply["jsonrpc"] == "2.0" and reply["id"] == seq, "MCP response mismatch")
    if "error" in reply or reply["result"]["isError"]:
        return None
    data = json.loads(reply["result"]["content"][0]["text"])
    hits = data.get("hits")
    if data.get("error") or not isinstance(hits, list):
        return None
    require(
        len(hits) <= limit and all(h["project_id"] == case.project for h in hits),
        "scope/limit error",
    )
    return [h["id"] for h in hits]


def first(ids, case):
    return next((rank for rank, key in enumerate(ids, 1) if key in case.expected), None)


def collect(binary, directory, cases, limit, events, use_index):
    cmd = [str(binary.resolve(strict=True)), "-dir", str(directory)]
    env = {"HOME": str(directory), "TMPDIR": str(directory), "PATH": os.defpath}
    if use_index:
        subprocess.run(
            [*cmd, "-index-search"],
            check=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            cwd=directory,
            env=env,
            timeout=600,
        )
        index = directory / INDEX
        require(
            events and index.is_file() and stat.S_IMODE(index.stat().st_mode) == 0o600,
            "missing index",
        )
    rows = []
    with subprocess.Popen(
        cmd,
        cwd=directory,
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ) as proc:
        try:
            for seq, case in enumerate(cases, 1):
                start = time.monotonic()
                before = len(events)
                ids = request(proc, seq, case, limit)
                for event in events[before:]:
                    event["seq"] = seq
                rows.append(
                    dict(
                        query=case.query,
                        ids=ids or [],
                        error="MCP" if ids is None else "",
                        rank=first(ids or [], case),
                        ms=(time.monotonic() - start) * 1000,
                    )
                )
            proc.stdin.close()
            require(proc.wait(timeout=TIMEOUT) == 0, "MCP failed")
        finally:
            if proc.poll() is None:
                proc.kill()
    return rows


def run(args):
    path = args.socket
    require(
        path.is_absolute()
        and path.resolve() == path
        and path.is_socket()
        and path.stat().st_uid == os.getuid(),
        "invalid TEI tunnel",
    )
    for group, (records, cases, limit) in inputs().items():
        for name in GO:
            binary = getattr(args, name)
            with tempfile.TemporaryDirectory(
                prefix="tc-", dir=str(Path(tempfile.gettempdir()).resolve())
            ) as tmp:
                directory = Path(tmp)
                if name == "candidate":
                    with trace_socket(directory, path, cases) as (
                        proxy,
                        events,
                    ):
                        configure(directory, records, proxy)
                        rows = collect(binary, directory, cases, limit, events, True)
                    (args.dir / (group + "-trace.jsonl")).write_bytes(lines(events))
                else:
                    configure(directory, records, None)
                    rows = collect(binary, directory, cases, limit, [], False)
                (args.dir / f"{name}-{group}.jsonl").write_bytes(lines(rows))
                stats = summary(rows, cases, {r["id"] for r in records}, limit)
                stats.pop("ranks")
                print(name, group, stats, flush=True)


def summary(rows, cases, population, limit):
    ranks, times = [], []
    errors = 0
    for row, case in zip(rows, cases, strict=True):
        ids = row["ids"]
        ms = row["ms"]
        require(
            row["query"] == case.query
            and isinstance(ids, list)
            and len(ids) <= limit
            and set(ids) <= population
            and type(ms) in (int, float)
            and math.isfinite(ms)
            and ms >= 0,
            "wrong question, latency or sources",
        )
        rank = first(ids, case)
        require(
            (rank is None and row["rank"] is None)
            or (type(row["rank"]) is int and row["rank"] == rank),
            "reported rank changed",
        )
        if row["error"]:
            errors += 1
        ranks.append(None if row["error"] else rank)
        times.append(ms)
    return dict(
        questions=len(rows),
        errors=errors,
        top1=ranks.count(1) / max(1, sum(bool(c.expected) for c in cases)),
        topk=sum(bool(r) for r in ranks) / max(1, sum(bool(c.expected) for c in cases)),
        k=limit,
        ranks=ranks,
        max_ms=max(times),
        p95_ms=sorted(times)[math.ceil(0.95 * len(times)) - 1],
    )


def compare(results):
    a, b = (results[name] for name in FUNES)
    candidate = results["candidate-visible"]
    require(
        all(
            (r == 1, bool(r)) == (s == 1, bool(s))
            for r, s in zip(a["ranks"], b["ranks"], strict=True)
        ),
        "Funes not reproducible",
    )
    return (
        all(info["errors"] == 0 for info in results.values())
        and all(
            results[n + "-" + g]["max_ms"] < TIMEOUT * 1000
            for n in GO
            for g in ("full", "visible")
        )
        and candidate["top1"] >= a["top1"]
        and candidate["topk"] >= a["topk"]
        and results["baseline-full"]["paraphrase"] == 25
        and results["candidate-full"]["paraphrase"] > 25
        and all(results[n + "-full"]["controls_ok"] for n in GO)
    )


def verify_trace(events, cases):
    expected_docs = {
        bench.sha(("passage: " + d["text"]).encode()) for d in inputs()["visible"][0]
    }
    indexed = []
    queries = set()
    for event in events:
        require(
            "error" not in event
            and event["inputs"]
            and math.isfinite(event["ms"])
            and event["ms"] >= 0,
            "TEI failure",
        )
        if "seq" not in event:
            require(not queries, "index call after retrieval")
            indexed.extend(event["inputs"])
            continue
        seq = event["seq"]
        require(
            type(seq) is int and 1 <= seq <= len(cases) and seq not in queries,
            "invalid or repeated query",
        )
        case = cases[seq - 1]
        require(
            case.project == PROJECT
            and not case.date
            and event["ms"] < 2000
            and event["inputs"] == [bench.sha(("query: " + case.query).encode())],
            "invalid TEI query",
        )
        queries.add(seq)
    require(
        set(indexed) == expected_docs and len(indexed) == len(expected_docs),
        "wrong TEI population",
    )
    require(
        all(
            i in queries
            for i, c in enumerate(cases, 1)
            if c.category in {"facts", "paraphrase", "relations", "multi"}
        ),
        "missing semantic calls",
    )


def report(args, frozen):
    require(
        frozen["funes"] == reference(read(args.dir / "funes-after.json")),
        "Funes snapshot changed",
    )
    results = {}
    hashes = {}

    def fetch(name):
        data = (args.dir / (name + ".jsonl")).read_bytes()
        hashes[name] = bench.sha(data)
        return [json.loads(line) for line in data.splitlines()]

    for group, (records, cases, limit) in inputs().items():
        verify_trace(fetch(group + "-trace"), cases)
        names = [f"{n}-{group}" for n in GO]
        if group == "visible":
            names.extend(FUNES)
        for name in names:
            rows = fetch(name)
            info = summary(rows, cases, {r["id"] for r in records}, limit)
            if group == "full":
                paraphrases = [
                    rank
                    for rank, case in zip(info["ranks"], cases)
                    if case.category == "paraphrase"
                ]
                require(len(paraphrases) == 75, "paraphrase set changed")
                info["paraphrase"] = sum(bool(r) for r in paraphrases)
                scopes = {r["id"]: r["project_id"] for r in records}
                info["controls_ok"] = all(
                    all(
                        scopes[k] == c.project
                        and not k.startswith("disputed-")
                        and (c.date or not k.startswith("early-"))
                        for k in row["ids"]
                    )
                    and (c.category not in ("absent", "conflict") or not row["ids"])
                    and (
                        c.category not in ("temporal", "isolation")
                        or (rank == 1 and c.stale not in row["ids"])
                    )
                    for row, c, rank in zip(rows, cases, info["ranks"])
                )
            results[name] = info
    return dict(
        manifest=frozen, sha256=hashes, results=results, passed=compare(results)
    )


def execute(args):
    directory = args.dir
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    frozen = directory / "manifest.json"
    result = directory / "report.json"
    if args.mode == "probe":
        require(not frozen.exists(), "use an empty probe directory")
        run(args)
        return True
    if args.mode == "freeze":
        require(
            not any(
                (directory / name).exists()
                for name in (
                    "funes-after.json",
                    "funes-repeat.jsonl",
                    "report.json",
                    "candidate-full.jsonl",
                    "baseline-full.jsonl",
                )
            ),
            "preexisting results",
        )
        require(
            not list(directory.glob("*-visible.jsonl"))
            and not (directory / "funes.jsonl").exists(),
            "freeze before any search",
        )
        data = bench.encode(manifest(args, freeze=True))
        with frozen.open("xb") as file:
            file.write(data)
        print("manifest", bench.sha(data))
        return True
    config = read(frozen)
    require(config == manifest(args), "manifest mismatch")
    if args.mode == "run":
        require(not result.exists(), "results already recorded")
        run(args)
        require(config == manifest(args), "build or corpus changed during run")
        return True
    expected = report(args, config)
    if args.mode == "report":
        with result.open("xb") as file:
            file.write(bench.encode(expected))
    require(read(result) == expected, "reported measurements do not match raw results")
    print(
        json.dumps(
            {
                k: {m: v for m, v in row.items() if m != "ranks"}
                for k, row in expected["results"].items()
            },
            sort_keys=True,
        )
    )
    print("PASS" if expected["passed"] else "FAIL")
    return expected["passed"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["freeze", "run", "report", "verify", "probe"])
    for name in ("dir", "baseline", "candidate", "socket"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    try:
        return 0 if execute(args) else 1
    except (
        ValueError,
        TypeError,
        KeyError,
        OSError,
        AttributeError,
        IndexError,
        subprocess.SubprocessError,
    ) as exc:
        print("incomplete benchmark:", type(exc).__name__, file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
