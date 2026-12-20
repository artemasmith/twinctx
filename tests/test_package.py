"""SPEC:package/context/candidate"""

import hashlib
import io
import subprocess
import sys
import tarfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CLI = [sys.executable, str(ROOT / "deploy/package.py")]


def test_candidate(tmp_path):
    subprocess.run([*CLI, "--version", "rc1", "--output", str(tmp_path)], check=True)
    (bundle,) = tmp_path.glob("twinctx-rc1-*.tar.gz")
    subprocess.run([*CLI, "--verify", str(bundle)], check=True)
    with tarfile.open(fileobj=io.BytesIO(bundle.read_bytes()), mode="r:gz") as tf:
        members = tf.getmembers()
        assert len({m.name for m in members}) == len(members)
        assert all(m.isfile() and "/" not in m.name for m in members)
        files = {m.name: tf.extractfile(m).read() for m in members}
        assert tf.getmember("twinctx-mcp").mode == 0o755
    required = {
        "LICENSE",
        "NOTICE",
        "install.py",
        "twinctx-mcp",
        "README.md",
        "REPORT.md",
        "PILOT.md",
        "VERSION",
        "GO-LICENSE",
        "SHA256SUMS",
    }
    assert required <= files.keys()
    assert all(k in required or k.startswith("dependency-") for k in files)
    assert len([k for k in files if k.endswith("-LICENSE")]) >= 7
    assert b"rc1" in files["VERSION"]
    assert "без памяти" in files["PILOT.md"].decode()
    assert "MRR" in files["REPORT.md"].decode()
    checks = files.pop("SHA256SUMS").decode().splitlines()
    assert sorted(checks) == sorted(
        hashlib.sha256(v).hexdigest() + "  " + k for k, v in files.items()
    )
    bundle.write_bytes(bundle.read_bytes()[:-1])
    assert subprocess.run([*CLI, "--verify", str(bundle)]).returncode != 0
