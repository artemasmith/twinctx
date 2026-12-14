"""SPEC:QUALITY-1. Old debt must not hide a new defect with the same error count."""

import shutil
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.skipif(not shutil.which("ruff"), reason="requires Ruff")
def test_baseline(tmp_path):
    script = Path(__file__).resolve().parents[1] / "tools" / "quality.py"

    def git(*args):
        subprocess.run(["git", *args], cwd=tmp_path, check=True)

    def check():
        return subprocess.run(
            [sys.executable, script, "lint"],
            cwd=tmp_path,
            text=True,
            capture_output=True,
        )

    git("init", "-q")
    file = tmp_path / "probe.py"
    file.write_text("import math\n")
    git("add", "probe.py")
    tree = subprocess.check_output(
        ["git", "write-tree"], cwd=tmp_path, text=True
    ).strip()
    commit = subprocess.check_output(
        [
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit-tree",
            tree,
            "-m",
            "baseline",
        ],
        cwd=tmp_path,
        text=True,
    ).strip()
    git("update-ref", "refs/remotes/origin/main", commit)
    file.write_text("# moved\nimport math\n")
    assert check().returncode == 0
    file.write_text("import sys\n")
    result = check()
    assert result.returncode == 1 and "probe.py F401" in result.stdout
    git("update-ref", "-d", "refs/remotes/origin/main")
    assert check().returncode != 0
