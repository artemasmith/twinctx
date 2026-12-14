"""Run from a checkout on macOS or Linux with Go and Python 3.11+."""

import json
import os
from pathlib import Path
import platform
import resource
import sqlite3
from statistics import median
import subprocess
import sys
import tempfile
from time import perf_counter

HERE = Path(__file__).resolve().parent


def python_store():
    from stores.sqlite import SqliteStore
    from twinctx.memory import MemoryDraft, remember

    if Path("index.db").exists() or os.environ.get("TWINCTX_MEMORY_CANON") != str(
        Path.cwd() / "atoms.jsonl"
    ):
        raise RuntimeError("Run with compare.py in a fresh benchmark directory")
    data = json.load(sys.stdin)
    texts = data["Texts"]
    store = SqliteStore("index.db")
    result = {"sqlite": sqlite3.sqlite_version}
    start = perf_counter()
    for i, text in enumerate(texts):
        remember(
            store,
            MemoryDraft(
                text, about="sample", identity=f"A:{i + 1}", valid_from="2026-01-01"
            ),
        )
    result["write_ms"] = 1000 * (perf_counter() - start)
    start = perf_counter()
    for i in data["Queries"]:
        ids = [key for key, _ in store.bm25(f"keyword{i:04d}", 2)]
        if ids != [f"A:{i + 1}"] or store.get(ids)[ids[0]].text != texts[i]:
            raise RuntimeError("invalid search result")
    result["search_ms"] = 1000 * (perf_counter() - start)
    start = perf_counter()
    for _ in range(data["Reads"]):
        rows = store.memories()
        if len(rows) != len(texts) or any(
            row.text != texts[int(row.id[2:]) - 1] for row in rows
        ):
            raise RuntimeError("invalid row count or contents")
    result["read_ms"] = 1000 * (perf_counter() - start)
    result["wal_bytes"] = Path("index.db-wal").stat().st_size
    store.db.close()
    usage = resource.getrusage(resource.RUSAGE_SELF)
    result["peak_rss"] = usage.ru_maxrss
    result["cpu_ms"] = (usage.ru_utime + usage.ru_stime) * 1000
    print(json.dumps(result))


def run(command, payload):
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory).resolve()
        journal = path / "atoms.jsonl"
        env = dict(
            PATH=os.environ["PATH"],
            HOME=str(path),
            HARNESS_HOME=str(path),
            PYTHONPATH=str(HERE.parents[2] / "context"),
            TWINCTX_MEMORY_CANON=str(journal),
            TWINCTX_STORE="sqlite",
            TWINCTX_EMBED="none",
        )
        start = perf_counter()
        raw = subprocess.check_output(command, input=payload, env=env, cwd=path)
        elapsed = (perf_counter() - start) * 1000
        result = json.loads(raw)
        result["elapsed_ms"] = elapsed
        result["rss_bytes"] = result.pop("peak_rss") * (
            1 if sys.platform == "darwin" else 1024
        )
        result["db_bytes"] = (path / "index.db").stat().st_size
        result["journal_bytes"] = journal.stat().st_size if journal.exists() else 0
        result["disk_bytes"] = result["db_bytes"] + result["journal_bytes"]
        return result


def compare():
    payload = json.dumps(
        dict(
            Texts=[f"pilot storage keyword{i:04d}" for i in range(1000)],
            Queries=[(i * 137) % 1000 for i in range(200)],
            Reads=10,
        )
    ).encode()
    with tempfile.TemporaryDirectory() as directory:
        binary = str(Path(directory) / "bench")
        subprocess.run(["go", "build", "-o", binary, "."], cwd=HERE, check=True)
        commands = {
            "go": [binary],
            "python": [sys.executable, "-B", str(HERE / "compare.py"), "worker"],
        }
        samples = {name: [] for name in commands}
        for i in range(6):
            for name in ("go", "python") if i % 2 == 0 else ("python", "go"):
                samples[name].append(run(commands[name], payload))
        medians = {
            name: {k: median(s[k] for s in group) for k in group[0] if k != "sqlite"}
            for name, group in samples.items()
        }
        print(
            json.dumps(
                dict(
                    platform=platform.platform(),
                    python=platform.python_version(),
                    go=subprocess.check_output(["go", "version"], text=True).strip(),
                    medians=medians,
                    samples=samples,
                ),
                indent=2,
            )
        )


if __name__ == "__main__":
    if sys.argv[1:] == ["worker"]:
        python_store()
    else:
        compare()
