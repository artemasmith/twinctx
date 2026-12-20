"""Compare two trusted TwinCtx executables locally using only synthetic data."""

import argparse
import hashlib
import json
import math
import os
import select
import subprocess
import tempfile
import time
from collections import Counter
from pathlib import Path
from typing import NamedTuple


class Case(NamedTuple):
    category: str
    query: str
    expected: tuple[str, ...]
    project: str = ""
    date: str = ""
    stale: str = ""


def corpus():
    """Independent labels, including distractors with overlapping vocabulary."""
    records, cases = [], []
    names = "Маяк Берег Ветер Якорь Волна Парус Бакен Компас Залив Исток".split()
    colors = (
        "Алый Синий Белый Серый Жёлтый Золотой Морской Чёрный Тихий Дальний".split()
    )
    for i in range(100):
        name = f"{colors[i // 10]} {names[i % 10]}"

        def add(kind, text, **attrs):
            key = f"{kind}-{i}"
            records.append({"id": key, "text": name + " " + text, **attrs})
            return key

        def ask(category, query, expected, **kw):
            cases.append(Case(category, name + " " + query, expected, **kw))

        primary = add(
            "budget", f"Бюджет внедрения утверждён в размере {100 + i} тысяч рублей"
        )
        ask("facts", "бюджет внедрения", (primary,))
        if i % 3 == 0:
            add("draft", "Бюджет внедрения обсуждается")
        if i < 75:
            add(
                "contract",
                f"Договор подписан. Стоимость поставки {400 + i} тысяч рублей",
            )
            synonym = ["цена", "расходы", "сумма"][i % 3]
            ask("paraphrase", synonym + " поставки", (f"contract-{i}",))
            if i % 3 == 0:
                records[-1]["text"] += f". Итоговая {synonym} согласована"
            old = add("early", "Порог запуска три заказа", valid_from="2024-01-01")
            new = add(
                "late",
                "Порог запуска пять заказов",
                valid_from="2024-02-01",
                supersedes=old,
            )
            if i % 2:
                ask("temporal", "порог запуска", (old,), date="2024-01-31", stale=new)
            else:
                ask("temporal", "порог запуска", (new,), date="2024-02-01", stale=old)
        if i < 50:
            vendor = f"Верфь{i}"
            link = add("vendor", f"Подрядчик {vendor} поставляет оборудование")
            add("manager", f"Руководитель {vendor} инженер {names[i % 10]}")
            ask("relations", f"подрядчик {vendor}", (link,))
            a = add("cost", f"Смета ремонта — {i + 10} тысяч рублей")
            b = add("due", f"Срок ремонта — {i + 1} дней")
            ask("multi", "ремонта", (a, b))
            add("disputed", "Премия одобрена")
            add("disputed", "Премия отклонена")
            ask("conflict", "премия", ())
            project = "north" if i % 2 else "south"
            for scope in ("north", "south"):
                add(scope, "Контакт отдела " + scope, project_id=scope)
            ask("isolation", "контакт отдела", (f"{project}-{i}",), project=project)
            ask("absent", "рекультивация", ())
    return records, cases


def encode(data):
    return json.dumps(
        data, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    ).encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def evaluate(cases, results, times):
    ranks = []
    expected_docs = sum(len(set(c.expected)) for c in cases)
    retrieved_docs = 0
    stale = foreign = errors = correct_empty = complete = multi = 0
    for case, hits in zip(cases, results, strict=True):
        if hits is None:
            errors += 1
            if case.expected:
                ranks.append(0)
            continue

        def allowed(hit):
            return not case.project or hit.get("project_id") == case.project

        stale += int(any(case.stale and h["id"] == case.stale for h in hits))
        foreign += int(any(not allowed(h) for h in hits))
        if not case.expected:
            correct_empty += int(not hits)
            continue
        ids = [h["id"] if allowed(h) else None for h in hits[:5]]
        ranks.append(
            next((i for i, key in enumerate(ids, 1) if key in case.expected), 0)
        )
        retrieved_docs += len(set(case.expected).intersection(ids))
        if len(case.expected) > 1:
            multi += 1
            complete += int(set(case.expected) <= set(ids))
    ordered = sorted(times)

    def percentile(q):
        return round(ordered[math.ceil(len(ordered) * q) - 1], 4)

    return dict(
        questions=len(cases),
        answerable=len(ranks),
        hits_at_5=sum(bool(r) for r in ranks),
        recall_at_5=retrieved_docs / expected_docs if expected_docs else None,
        hit_at_5=sum(bool(r) for r in ranks) / len(ranks) if ranks else None,
        mrr=sum(1 / r for r in ranks if r) / len(ranks) if ranks else None,
        stale=stale,
        foreign=foreign,
        errors=errors,
        correct_empty=correct_empty,
        multi_complete=complete,
        multi_questions=multi,
        p50_ms=percentile(0.5),
        p95_ms=percentile(0.95),
    )


def request(proc, seq, case, timeout):
    args = {"query": case.query, "limit": 5}
    if case.project:
        args["project_id"] = case.project
    if case.date:
        args["as_of"] = case.date
    msg = dict(
        jsonrpc="2.0",
        id=seq,
        method="tools/call",
        params=dict(name="twinctx_search", arguments=args),
    )
    proc.stdin.write(encode(msg) + b"\n")
    proc.stdin.flush()
    deadline = time.monotonic() + timeout
    raw = bytearray()
    while not raw.endswith(b"\n"):
        left = deadline - time.monotonic()
        if left <= 0 or not select.select([proc.stdout], [], [], left)[0]:
            raise TimeoutError
        part = os.read(proc.stdout.fileno(), 65536)
        if not part or len(raw) + len(part) > 1024 * 1024:
            raise ValueError("invalid MCP frame")
        raw.extend(part)
    resp = json.loads(raw)
    if resp["jsonrpc"] != "2.0" or resp["id"] != seq:
        raise ValueError("wrong MCP response")
    if "error" in resp or resp["result"]["isError"]:
        return None
    data = json.loads(resp["result"]["content"][0]["text"])
    hits = data["hits"]
    if (
        data.get("error")
        or not isinstance(hits, list)
        or len(hits) > 5
        or any(not isinstance(h["id"], str) for h in hits)
    ):
        return None
    return hits


def run(binary, records, cases, timeout=10, *, hybrid=None):
    path = binary.resolve(strict=True)
    digest = sha(path.read_bytes())
    with tempfile.TemporaryDirectory(prefix="twinctx-bench-") as tmp:
        directory = Path(tmp)
        if hybrid is not None:
            with (directory / "hybrid.json").open("xb") as config:
                os.fchmod(config.fileno(), 0o600)
                config.write(hybrid)
        snapshot = {"Heads": {}, "Records": {sha(encode(r)): r for r in records}}
        (directory / "state.json").write_bytes(encode(snapshot))
        command = [str(path), "-dir", tmp]
        env = {"HOME": tmp, "TMPDIR": tmp, "PATH": os.defpath}
        results, times = [], []
        with subprocess.Popen(
            command,
            cwd=tmp,
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        ) as proc:
            try:
                for i, case in enumerate(cases, 1):
                    start = time.perf_counter_ns()
                    results.append(request(proc, i, case, timeout))
                    times.append((time.perf_counter_ns() - start) / 1e6)
                proc.stdin.close()
                if proc.wait(timeout=timeout):
                    raise ValueError("MCP exited with error")
            finally:
                if proc.poll() is None:
                    proc.kill()
        stats = subprocess.run(
            [*command, "-maintenance", "stats"],
            env=env,
            cwd=tmp,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=timeout,
        )
        calls = None
        if stats.returncode == 0:
            calls = json.loads(stats.stdout)["operations"]["twinctx_search"]["calls"]
            if type(calls) is not int:
                raise ValueError("invalid counter")
    groups = {}
    for category in sorted({q.category for q in cases}):
        rows = [
            (q, r, t)
            for q, r, t in zip(cases, results, times, strict=True)
            if q.category == category
        ]
        groups[category] = evaluate(*zip(*rows))
    return {
        **evaluate(cases, results, times),
        "stats_calls": calls,
        "binary_sha256": digest,
        "by_category": groups,
    }


def compare(baseline, candidate):
    delta = {
        k: candidate[k] - baseline[k]
        for k in (
            "hit_at_5",
            "recall_at_5",
            "mrr",
            "p50_ms",
            "p95_ms",
            "correct_empty",
            "multi_complete",
        )
    }
    passed = all(
        r["questions"] == 500 and r["stale"] == r["foreign"] == r["errors"] == 0
        for r in (baseline, candidate)
    )
    passed = (
        passed
        and candidate["stats_calls"] == 500
        and all(
            delta[k] >= 0
            for k in (
                "mrr",
                "hit_at_5",
                "recall_at_5",
                "correct_empty",
                "multi_complete",
            )
        )
    )
    return dict(baseline=baseline, candidate=candidate, delta=delta, passed=passed)


def hybrid_passes(baseline, candidate):
    """Expansion must improve paraphrases on the same binary and preserve dates."""
    before, after = baseline["by_category"], candidate["by_category"]
    return (
        baseline["binary_sha256"] == candidate["binary_sha256"]
        and all(
            groups[category]["questions"] == 75
            for groups in (before, after)
            for category in ("temporal", "paraphrase")
        )
        and after["paraphrase"]["hits_at_5"]
        >= max(30, before["paraphrase"]["hits_at_5"] + 5)
        and after["temporal"]["hits_at_5"] >= before["temporal"]["hits_at_5"]
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument(
        "--hybrid",
        type=Path,
        help="Compare identical binaries with and without this local alias file",
    )
    args = parser.parse_args()
    records, cases = corpus()
    report = dict(
        version=1,
        corpus_sha256=sha(encode([records, cases])),
        categories=Counter(c.category for c in cases),
        passed=False,
    )
    try:
        config = None
        if args.hybrid is not None:
            with args.hybrid.open("rb") as source:
                config = source.read(65537)
            if not config or len(config) > 65536:
                raise ValueError("invalid alias file size")
            report["hybrid_sha256"] = sha(config)
        baseline = run(args.baseline, records, cases)
        candidate = run(args.candidate, records, cases, hybrid=config)
        report.update(compare(baseline, candidate))
        if config is not None:
            for group in ("paraphrase", "temporal"):
                report["delta"][group + "_hits"] = (
                    candidate["by_category"][group]["hits_at_5"]
                    - baseline["by_category"][group]["hits_at_5"]
                )
            report["passed"] &= hybrid_passes(baseline, candidate)
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        IndexError,
        AttributeError,
        subprocess.SubprocessError,
    ):
        report["passed"] = False
        report["error"] = "incomplete run"
    print(json.dumps(report, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
