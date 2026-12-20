"""Real standalone binary in private, disposable profiles."""

import hashlib
import json
import shutil
import subprocess  # nosec B404
import sys
import tempfile
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def manifest(pkg):
    (pkg / "SHA256SUMS").write_text(
        "".join(
            hashlib.sha256((pkg / n).read_bytes()).hexdigest() + "  " + n + "\n"
            for n in ("install.py", "twinctx-mcp")
        )
    )


def install(pkg, profile, *opts, fail=False):
    p = subprocess.run(
        [sys.executable, str(pkg / "install.py"), "--profile", str(profile), *opts],
        text=True,
        capture_output=True,
        timeout=60,
    )  # nosec B603
    if fail:
        assert p.returncode and not p.stdout
        return {}
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout)


def search(profile, text):
    mcp = json.loads((profile / "mcp.json").read_text())["mcpServers"]["twinctx"]
    payload = {
        "id": 1,
        "jsonrpc": "2.0",
        "method": "tools/call",
        "params": {"name": "twinctx_search", "arguments": {"query": text}},
    }
    r = subprocess.run(
        [mcp["command"], *mcp["args"]],
        input=json.dumps(payload) + "\n",
        text=True,
        capture_output=True,
        check=True,
        timeout=10,
    )  # nosec B603
    return json.loads(json.loads(r.stdout)["result"]["content"][0]["text"])["hits"]


@pytest.fixture(scope="module")
def package():
    with tempfile.TemporaryDirectory(prefix="tc") as root:
        p = Path(root).resolve()
        shutil.copyfile(ROOT / "deploy/install.py", p / "install.py")
        subprocess.run(
            [
                "go",
                "build",
                "-tags",
                "sqlite_fts5",
                "-o",
                str(p / "twinctx-mcp"),
                "./cmd/twinctx-mcp",
            ],
            cwd=ROOT / "experimental/replica",
            check=True,
        )  # nosec B603 B607
        manifest(p)
        yield p


# SPEC:package/context/install
def test_local_install(package):
    ids = set()
    for i in range(3):
        profile = package / f"client {i}"
        start = time.monotonic()
        first = install(package, profile)
        try:
            text = json.loads((profile / "data/outbox.jsonl").read_text())["text"]
            assert search(profile, text)[0]["id"] == first["probe_id"]
            elapsed = time.monotonic() - start
            print("install_read_seconds", round(elapsed, 3))
            assert elapsed < 300
            ids.add(first["probe_id"])
            second = install(package, profile)
            assert first["pid"] == second["pid"] and second["action"] == "reconnect"
            assert len((profile / "data/outbox.jsonl").read_text().splitlines()) == 1
            assert search(profile, text)[0]["id"] == first["probe_id"]
        finally:
            install(package, profile, "--stop")
    assert len(ids) == 3


def test_interrupted_upgrade(package):
    profile = package / "upgrade"
    first = install(package, profile)
    try:
        text = json.loads((profile / "data/outbox.jsonl").read_text())["text"]
        before = (profile / "mcp.json").read_bytes()
        bad = package / "bad"
        bad.mkdir()
        shutil.copyfile(package / "install.py", bad / "install.py")
        (bad / "twinctx-mcp").write_bytes(b"not an executable")
        manifest(bad)
        install(bad, profile, fail=True)
        assert before == (profile / "mcp.json").read_bytes()
        assert search(profile, text)[0]["id"] == first["probe_id"]
        # Recover a persisted transaction after a hard interruption between
        # replacing the client fragment and committing the installation.
        install(package, profile, "--stop")
        (profile / "previous").write_bytes((profile / "bin/twinctx-mcp").read_bytes())
        (profile / "previous.json").write_bytes(before)
        (profile / "pending").write_text("true")
        (profile / "mcp.json").write_text("incomplete")
        assert install(package, profile)["action"] == "reconnect"
        assert not (profile / "pending").exists()
        assert search(profile, text)[0]["id"] == first["probe_id"]
        # Equivalent but distinct previous client config, allowing a real
        # rollback without altering the signed executable.
        (profile / "mcp.json").write_bytes(before + b"\n")
        install(package, profile)
        assert (profile / "mcp.json").read_bytes() == before
        assert install(package, profile, "--rollback")["action"] == "rollback"
        assert (profile / "mcp.json").read_bytes() == before + b"\n"
        assert search(profile, text)[0]["id"] == first["probe_id"]
    finally:
        install(package, profile, "--stop")


def test_refuses_other_profile(package):
    profile = package / "unmanaged"
    profile.mkdir(mode=0o700)
    (profile / "keep").write_text("unchanged")
    install(package, profile, fail=True)
    assert list(profile.iterdir()) == [profile / "keep"]
    link = package / "sym"
    link.symlink_to(profile)
    install(package, link, fail=True)
    assert (profile / "keep").read_text() == "unchanged"


def test_rollback_during_process_exit(package, monkeypatch):
    # On Darwin ps can lose argv between SIGTERM and process reaping.
    # Never relax the pre-signal identity check for that transient output.
    import runpy
    import signal
    import os

    profile = package / "exit"
    service = runpy.run_path(str(package / "install.py"))["Profile"](profile)
    first = install(package, profile)
    real_run = subprocess.run
    real_kill = os.kill
    sent = []

    def kill(pid, sig):
        assert pid == first["pid"] and sig == signal.SIGTERM
        real_kill(pid, sig)
        sent.append(pid)

    def run(cmd, *args, **kwargs):
        if cmd[0] == "/bin/ps" and sent and str(first["pid"]) in cmd:
            return subprocess.CompletedProcess(cmd, 0, "(twinctx-mcp)\n", "")
        return real_run(cmd, *args, **kwargs)

    try:
        (profile / "previous").write_bytes((package / "twinctx-mcp").read_bytes())
        (profile / "previous.json").write_bytes(
            (profile / "mcp.json").read_bytes() + b"\n"
        )
        with monkeypatch.context() as patch:
            patch.setattr(subprocess, "run", run)
            patch.setattr(os, "kill", kill)
            action, pid, probe = service.install(b"", True)
        assert action == "rollback" and pid != first["pid"]
        assert probe == first["probe_id"] and sent == [first["pid"]]
    finally:
        install(package, profile, "--stop")
