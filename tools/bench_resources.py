"""Measure isolated TwinCtx daemons on the immutable Bench corpus (Mac/Linux)."""

import argparse
import importlib
import json
import os
import platform
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

bench = importlib.import_module("bench")


def rss_mib(pid):
    value = subprocess.check_output(
        ["/bin/ps", "-p", str(pid), "-o", "rss="], timeout=3, stderr=subprocess.DEVNULL
    )
    rss = int(value)
    if rss <= 0:
        raise RuntimeError("daemon unavailable")
    return rss / 1024


def stop(daemon):
    # wait4 returns the high-water RSS of this exact service, excluding the proxy.
    daemon.kill()
    _, status, usage = os.wait4(daemon.pid, 0)
    daemon.returncode = os.waitstatus_to_exitcode(status)
    return usage.ru_maxrss / (1024**2 if sys.platform == "darwin" else 1024)


def load(command, env, cases):
    hits, times = [], []
    with subprocess.Popen(
        command,
        cwd=env["HOME"],
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ) as proxy:
        try:
            for i, q in enumerate(cases[:50], 1):
                if bench.request(proxy, i, q, 10) is None:
                    raise RuntimeError("failed warmup")
            for i, q in enumerate(cases, 51):
                start = time.perf_counter_ns()
                hits.append(bench.request(proxy, i, q, 10))
                times.append((time.perf_counter_ns() - start) / 1e6)
            proxy.stdin.close()
            if proxy.wait(timeout=10):
                raise RuntimeError("proxy failed")
        finally:
            if proxy.poll() is None:
                proxy.kill()
    return bench.evaluate(cases, hits, times)


def measure(binary, records, cases):
    binary = binary.resolve(strict=True)
    digest = bench.sha(binary.read_bytes())
    snapshot = {
        "Heads": {},
        "Records": {bench.sha(bench.encode(r)): r for r in records},
    }
    with tempfile.TemporaryDirectory(prefix="tc-") as tmp:
        root = Path(tmp)
        (root / "state.json").write_bytes(bench.encode(snapshot))
        (root / "service.json").write_bytes(b'{"port":0}')
        (root / "service.json").chmod(0o600)
        env = {"HOME": tmp, "TMPDIR": tmp, "PATH": os.defpath}
        command = [str(binary), "-dir", tmp]
        with subprocess.Popen(
            [*command, "-daemon"],
            env=env,
            cwd=tmp,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ) as daemon:
            try:
                deadline = time.monotonic() + 10
                while not (root / "service.sock").is_socket():
                    if time.monotonic() > deadline or daemon.poll() is not None:
                        raise RuntimeError("daemon unavailable")
                    time.sleep(0.02)
                metrics = load(command, env, cases)
                first = time.monotonic() + 60
                samples = []
                for i in range(60):
                    time.sleep(max(0, first + i - time.monotonic()))
                    samples.append(rss_mib(daemon.pid))
                if daemon.poll() is not None:
                    raise RuntimeError("daemon exited")
                size = sum(f.stat().st_size for f in root.glob("index.db*"))
                if not size:
                    raise RuntimeError("no index")
            finally:
                if daemon.returncode is None:
                    peak = stop(daemon)
    return {
        **metrics,
        "binary_sha256": digest,
        "index_bytes": size,
        "rss_mib": statistics.median(samples),
        "samples_mib": samples,
        "peak_mib": peak,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--binary", type=Path)
    args = parser.parse_args()
    if not (
        (args.binary and not args.baseline and not args.candidate)
        or (args.baseline and args.candidate and not args.binary)
    ):
        parser.error("use --binary or --baseline and --candidate")
    records, cases = bench.corpus()
    report = dict(
        version=1,
        system=platform.system(),
        arch=platform.machine(),
        warmup=50,
        corpus_sha256=bench.sha(bench.encode([records, cases])),
        records=len(records),
        passed=False,
    )
    try:
        if args.binary:
            single = measure(args.binary, records, cases)
            report["single"] = single
            report["passed"] = (
                single["questions"] == 500
                and single["errors"] == single["foreign"] == single["stale"] == 0
                and single["rss_mib"] < 50
                and single["p95_ms"] < 100
            )
            print(json.dumps(report, sort_keys=True))
            return 0 if report["passed"] else 1
        before = measure(args.baseline, records, cases)
        after = measure(args.candidate, records, cases)
        delta = {
            k: after[k] - before[k]
            for k in [
                "hit_at_5",
                "recall_at_5",
                "mrr",
                "p50_ms",
                "p95_ms",
                "peak_mib",
                "rss_mib",
                "index_bytes",
            ]
        }
        valid = all(
            m["errors"] == m["foreign"] == m["stale"] == 0 and m["questions"] == 500
            for m in (before, after)
        )
        report.update(
            baseline=before,
            candidate=after,
            delta=delta,
            passed=valid
            and after["rss_mib"] < 50
            and after["p95_ms"] < 100
            and min(delta["mrr"], delta["recall_at_5"], delta["hit_at_5"]) >= 0,
        )
    except (
        OSError,
        ValueError,
        RuntimeError,
        AttributeError,
        TypeError,
        KeyError,
        IndexError,
        subprocess.SubprocessError,
    ):
        report["error"] = "incomplete resource measurement"
    print(json.dumps(report, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
