"""Compare diagnostics with origin/main, using one tool installation for both trees."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

BASE = "refs/remotes/origin/main"


def run(root, *args, findings=False):
    p = subprocess.run(args, cwd=root, stdout=subprocess.PIPE, text=True)
    if p.returncode and not (findings and p.returncode == 1 and p.stdout.strip()):
        p.check_returncode()
    return p.stdout


def scan(root, tool):
    def source(path, line):
        return (root / path).read_text().splitlines()[line - 1].strip()

    if tool == "lint":
        rows = json.loads(
            run(root, "ruff", "check", "--output-format=json", ".", findings=True)
        )
        for r in rows:
            path = Path(r["filename"]).relative_to(root)
            yield str(path), r["code"], r["message"], source(path, r["location"]["row"])
        path = ""
        for line in run(
            root, "ruff", "format", "--diff", ".", findings=True
        ).splitlines():
            if line.startswith("--- "):
                path = line[4:]
            elif line.startswith("-"):
                yield path, "format", line
    elif tool == "type":
        for line in run(root, "mypy", "--output=json", ".", findings=True).splitlines():
            r = json.loads(line)
            if r["severity"] == "error":
                yield r["file"], r["code"], r["message"], source(r["file"], r["line"])
    elif tool == "security":
        report = json.loads(
            run(root, "bandit", "-r", ".", "-ll", "-q", "-f", "json", findings=True)
        )
        if report["errors"] or not report["metrics"]["_totals"]["loc"]:
            raise RuntimeError("Incomplete Bandit scan")
        for r in report["results"]:
            yield (
                r["filename"],
                r["test_id"],
                r["issue_text"],
                source(r["filename"], r["line_number"]),
            )
    elif tool == "perf":
        rules = Path(os.environ["MSHIFT_ASSET_ROOT"]) / "semgrep-rules"
        report = json.loads(
            run(
                root,
                "semgrep",
                "--metrics=off",
                "--quiet",
                "--json",
                "--config",
                rules / "python-perf",
                "--config",
                rules / "licensing-seam-adherence",
                ".",
            )
        )
        if report["errors"] or not report["paths"]["scanned"]:
            raise RuntimeError("Incomplete Semgrep scan")
        for r in report["results"]:
            lines = (root / r["path"]).read_text().splitlines()
            yield (
                r["path"],
                r["check_id"],
                tuple(lines[r["start"]["line"] - 1 : r["end"]["line"]]),
            )
    else:
        raise ValueError(tool)


def compare(tool):
    repo = Path.cwd()
    base = run(repo, "git", "rev-parse", "--verify", BASE).strip()
    with tempfile.TemporaryDirectory() as tmp:
        old, current = (Path(tmp).resolve() / name for name in ("old", "current"))
        for tree, names in [
            (old, run(repo, "git", "ls-tree", "-rz", "--name-only", base)),
            (current, run(repo, "git", "ls-files", "-z")),
        ]:
            for name in names.split("\0"):
                if not name.endswith(
                    (".py", ".pyi", ".toml", "mypy.ini", ".ruff.toml")
                ):
                    continue
                dest = tree / name
                dest.parent.mkdir(parents=True, exist_ok=True)
                if tree == old:
                    dest.write_bytes(
                        subprocess.check_output(["git", "show", f"{base}:{name}"])
                    )
                elif (repo / name).exists():
                    shutil.copyfile(repo / name, dest)
        before, after = Counter(scan(old, tool)), Counter(scan(current, tool))
        added = after - before
        print(tool, base, before.total(), "->", after.total(), "new", added.total())
        for finding, count in added.items():
            print(count, *finding[:2])
        return bool(added)


def tests():
    python = Path(".venv/bin/python")
    with tempfile.TemporaryDirectory() as tmp:
        # Use the same compiler as experimental/replica/check.sh. Keep the
        # disposable HOME separate from the module and build caches.
        path = os.environ["PATH"]
        pinned = Path.home() / "Library/Caches/twinctx-go/1.27.5/go/bin"
        if (pinned / "go").is_file():
            path = str(pinned) + os.pathsep + path
        go = shutil.which("go", path=path)
        if not go:
            raise RuntimeError("Go is required for native package tests")
        caches = subprocess.check_output(
            [go, "env", "GOMODCACHE", "GOCACHE"], text=True
        ).splitlines()
        env = dict(
            PATH=path,
            GOMODCACHE=caches[0],
            GOCACHE=caches[1],
            HOME=tmp,
            HARNESS_HOME=tmp,
            PYTHONPATH=str(Path("context").resolve()),
            TWINCTX_STORE="sqlite",
            TWINCTX_EMBED="none",
        )
        subprocess.run(
            [
                str(python) if python.exists() else sys.executable,
                "-B",
                "-m",
                "pytest",
                "-q",
                "-rs",
                "tests",
            ],
            env=env,
            check=True,
        )


if __name__ == "__main__":
    if sys.argv[1] == "tests":
        tests()
    else:
        sys.exit(compare(sys.argv[1]))
