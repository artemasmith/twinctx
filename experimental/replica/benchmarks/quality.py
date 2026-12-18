"""Compare real local MCP searches and Codex hooks on isolated, labelled data.

Usage: python3 quality.py --baseline ./old-mcp --candidate ./new-mcp
Every timed call starts a CLI process against a warmed disk index. The token
estimate counts one token per four Unicode characters of irrelevant content.
"""

import argparse
import hashlib
import json
import math
import resource
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

THEMES = (
    "архив хранение копии проверка",
    "доставка тариф регион скидка",
    "команда график дежурства смена",
    "заказы оплата перевод возврат",
    "сервер память лимит перегрузка",
    "студия дизайн палитра эскиз",
    "релиз сборка пакет тестирование",
    "бюджет расходы выплаты отчёт",
    "платформа доступ пароль авторизация",
    "интервью вопросы кандидат результат",
)


def corpus():
    docs, questions = [], []
    for i, theme in enumerate(THEMES):
        topic, term, keyword, distractor = theme.split()

        def add(label, text, project="P"):
            docs.append(dict(id=f"{i}-{label}", project_id=project, text=text))

        decision = f"Решение: {topic} {term} {keyword} согласованы на квартал."
        add("decision", decision)
        add("copy", decision)
        add("foreign", f"{topic} {term} {keyword} приостановлены.", "Q")
        add("draft", f"{topic} {term} черновик без согласования.")
        add("aside", f"{distractor} описана в инструкции.")
        for query, answer in (
            (f"{term} {keyword}", True),
            (f"{topic} {term} {keyword}", True),
            (f"{topic} {keyword} {distractor}", True),
            (f"решение {topic} {keyword}", True),
            (f"{topic} вакцинация животных", False),
            (f"неизвестная галактика объект{i}", False),
        ):
            questions.append((query, decision if answer else ""))
    return docs, questions


def invoke(binary, directory, mode, query):
    cmd = [binary, "-dir", str(directory)]
    if mode == "hook":
        cmd.extend(["-recall", "codex"])
        request = dict(hook_event_name="UserPromptSubmit", project_id="P", prompt=query)
    else:
        request = dict(
            jsonrpc="2.0",
            id=1,
            method="tools/call",
            params=dict(
                name="twinctx_search",
                arguments=dict(project_id="P", query=query, limit=10),
            ),
        )
    result = json.loads(
        subprocess.check_output(
            cmd,
            input=json.dumps(request) + "\n",
            text=True,
            timeout=20,
            env={"HOME": str(directory), "TWINCTX_EMBED": "none"},
        )
    )
    if mode == "hook":
        if not result:
            return []
        context = result["hookSpecificOutput"]["additionalContext"]
        if "TwinCtx red" in context:
            raise RuntimeError("hook degraded")
        return [json.loads(line) for line in context.splitlines()[1:]]
    payload = json.loads(result["result"]["content"][0]["text"])
    if result["result"]["isError"] or payload["status"] == "degraded":
        raise RuntimeError("search degraded")
    return [item["text"] for item in payload["hits"]]


def measure(binary, mode):
    docs, questions = corpus()
    times = []
    correct = {1: 0, 3: 0, 10: 0}
    hits = noise = chars = extra = false_positives = 0
    positive = sum(bool(expected) for _, expected in questions)
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        (directory / "outbox.jsonl").write_text(
            "".join(json.dumps(doc) + "\n" for doc in docs)
        )
        (directory / "status.json").write_text(
            json.dumps(dict(OK=True, UTC=datetime.now(timezone.utc).isoformat()))
        )
        invoke(binary, directory, "mcp", "архив")
        for query, expected in questions:
            start = time.perf_counter_ns()
            rows = invoke(binary, directory, mode, query)
            times.append((time.perf_counter_ns() - start) / 1e6)
            # Duplicate copies are equivalent sources. Credit the first only.
            rank = rows.index(expected) + 1 if expected and expected in rows else 0
            for limit in correct:
                correct[limit] += int(0 < rank <= limit)
            false_positives += int(not expected and bool(rows))
            hits += len(rows)
            noise += len(rows) - int(bool(rank))
            chars += sum(map(len, rows))
            extra += sum(len(s) for n, s in enumerate(rows, start=1) if n != rank)
    times.sort()
    rss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    metrics = dict(
        hits=hits,
        chars=chars,
        false_positives=false_positives,
        precision_at_1=correct[1] / positive,
        recall_at_3=correct[3] / positive,
        noise_rate=noise / hits if hits else 0,
        extra_tokens_est=math.ceil(extra / 4),
        p50_ms=times[math.ceil(0.50 * len(times)) - 1],
        p95_ms=times[math.ceil(0.95 * len(times)) - 1],
        peak_rss_kib=rss / 1024 if sys.platform == "darwin" else rss,
    )
    if mode == "mcp":
        metrics["recall_at_10"] = correct[10] / positive
    return metrics


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--worker", choices=["hook", "mcp"], help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        print(json.dumps(measure(str(args.candidate.resolve()), args.worker)))
        return
    docs, questions = corpus()
    report = {
        "questions": len(questions),
        "positive": sum(bool(answer) for _, answer in questions),
        "fixture_sha256": hashlib.sha256(
            json.dumps([docs, questions]).encode()
        ).hexdigest(),
        "binary_sha256": {},
    }
    for label, path in (("baseline", args.baseline), ("candidate", args.candidate)):
        if not path:
            continue
        report["binary_sha256"][label] = hashlib.sha256(path.read_bytes()).hexdigest()
        # Fresh worker per measurement keeps peak RSS separate across versions.
        report[label] = {
            mode: json.loads(
                subprocess.check_output(
                    [sys.executable, __file__, "--worker", mode, "--candidate", path],
                    text=True,
                )
            )
            for mode in ("mcp", "hook")
        }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
