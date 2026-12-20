"""Offline installer for a single private TwinCtx profile."""

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess  # nosec B404
import sys
import tempfile
import time
from typing import Any


def require(ok: bool) -> None:
    if not ok:
        raise ValueError("invalid installation state")


def write(path: Path, contents: bytes, executable: bool = False) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(contents)
        if executable:
            os.fchmod(f.fileno(), 0o700)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


def save(path: Path, obj: Any) -> None:
    write(path, (json.dumps(obj) + "\n").encode())


def package_binary() -> bytes:
    base = Path(__file__).absolute().parent
    manifest = base / "SHA256SUMS"
    require(not manifest.is_symlink() and manifest.is_file())
    checks: dict[str, str] = {}
    for line in manifest.read_text().splitlines():
        digest, name = line.split("  ", 1)
        require(
            name not in checks
            and not Path(name).is_absolute()
            and ".." not in Path(name).parts
        )
        checks[name] = digest
    require({"install.py", "twinctx-mcp"} <= checks.keys())
    binary = b""
    for name, digest in checks.items():
        p = base / name
        require(
            not p.is_symlink()
            and p.is_file()
            and p.resolve().is_relative_to(base.resolve())
        )
        raw = p.read_bytes()
        require(hashlib.sha256(raw).hexdigest() == digest)
        if name == "twinctx-mcp":
            binary = raw
    return binary


def rpc(args: list[str], op: str, **kwargs: str) -> dict[str, Any]:
    data = {
        "id": 1,
        "jsonrpc": "2.0",
        "method": "tools/call",
        "params": {"name": "twinctx_" + op, "arguments": kwargs},
    }
    reply = subprocess.run(
        args,
        input=json.dumps(data) + "\n",
        capture_output=True,
        text=True,
        timeout=12,
        check=True,
    )  # nosec B603
    obj = json.loads(reply.stdout)["result"]
    require(not obj["isError"])
    return dict(json.loads(obj["content"][0]["text"]))


class Profile:
    def __init__(self, root: Path):
        self.root = root
        self.binary = root / "bin/twinctx-mcp"
        self.data = root / "data"
        self.config = root / "mcp.json"
        self.pidfile = root / "service.pid"
        self.probe = root / "probe.json"
        self.args = [str(self.binary), "-dir", str(self.data)]
        self.command = [*self.args, "-daemon"]

    def prepare(self) -> None:
        self.binary.parent.mkdir(exist_ok=True)
        self.data.mkdir(exist_ok=True)
        for path in (self.data, self.binary.parent):
            require(
                path.stat().st_uid == os.getuid() and not path.stat().st_mode & 0o077
            )
        for name, obj in (
            ("service.json", {"port": 0}),
            ("config.json", {"Sources": [str(self.data / "outbox.jsonl")]}),
        ):
            path = self.data / name
            if not path.exists():
                save(path, obj)
            require(json.loads(path.read_text()) == obj)
        (self.data / "outbox.jsonl").touch(exist_ok=True)

    def pid(self) -> int:
        if not self.pidfile.exists():
            return 0
        pid = int(self.pidfile.read_text())
        require(pid > 1)
        result = subprocess.run(
            ["/bin/ps", "-ww", "-p", str(pid), "-o", "command="],
            text=True,
            capture_output=True,
            timeout=5,
        )  # nosec B603
        if result.returncode or result.stdout.strip().startswith(
            ("<defunct>", "[twinctx-mcp] <defunct>")
        ):
            return 0
        require(result.stdout.strip() == " ".join(self.command))
        return pid

    def stop(self) -> None:
        pid = self.pid()
        if pid:
            os.kill(pid, signal.SIGTERM)
            # Darwin can transiently return only "(twinctx-mcp)" from
            # ps after SIGTERM. The daemon holds this lock throughout its
            # life. Wait for release instead of validating dying argv.
            with (self.data / "service.lock").open("ab") as lock:
                for _ in range(100):
                    try:
                        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        time.sleep(0.05)
                else:
                    raise TimeoutError()
        self.pidfile.unlink(missing_ok=True)

    def start(self) -> int:
        pid = self.pid()
        if pid:
            return pid
        # A killed daemon can leave its old socket behind. Only a fresh
        # listener created after this launch may service the probe.
        sock = self.data / "service.sock"
        with (self.data / "service.lock").open("ab") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if sock.is_socket():
                sock.unlink()
        child = subprocess.Popen(
            self.command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )  # nosec B603
        save(self.pidfile, child.pid)
        for _ in range(200):
            require(child.poll() is None)
            if (self.data / "service.sock").is_socket():
                return child.pid
            time.sleep(0.025)
        raise TimeoutError()

    def verify(self) -> str:
        if not self.probe.exists():
            save(self.probe, {"text": "tcprobe" + secrets.token_hex(16)})
        probe = json.loads(self.probe.read_text())
        text = probe["text"]
        hits = rpc(self.args, "search", query=text)["hits"]
        if not hits and "id" not in probe:
            probe["id"] = rpc(self.args, "remember", text=text)["id"]
            save(self.probe, probe)
            hits = rpc(self.args, "search", query=text)["hits"]
        require(
            len(hits) == 1
            and hits[0]["text"] == text
            and hits[0]["id"] == probe.get("id", hits[0]["id"])
        )
        if "id" not in probe:
            probe["id"] = hits[0]["id"]
            save(self.probe, probe)
        return str(probe["id"])

    def switch(self, binary: bytes, config: bytes) -> tuple[int, str]:
        self.stop()
        write(self.binary, binary, True)
        write(self.config, config)
        pid = self.start()
        return pid, self.verify()

    def install(self, binary: bytes, rollback: bool) -> tuple[str, int, str]:
        self.prepare()
        old = self.root / "previous"
        fragment = self.root / "previous.json"
        pending = self.root / "pending"
        if pending.exists():
            self.switch(old.read_bytes(), fragment.read_bytes())
            pending.unlink()
        if rollback:
            binary = old.read_bytes()
            config = fragment.read_bytes()
        else:
            config = (
                json.dumps(
                    {
                        "mcpServers": {
                            "twinctx": {"command": self.args[0], "args": self.args[1:]}
                        }
                    }
                )
                + "\n"
            ).encode()
        if (
            self.binary.exists()
            and self.config.exists()
            and self.binary.read_bytes() == binary
            and self.config.read_bytes() == config
        ):
            return "reconnect", self.start(), self.verify()
        if self.binary.exists() and self.config.exists() and self.probe.exists():
            write(old, self.binary.read_bytes())
            write(fragment, self.config.read_bytes())
            save(pending, True)
        try:
            pid, probe_id = self.switch(binary, config)
        except BaseException:
            if pending.exists():
                self.switch(old.read_bytes(), fragment.read_bytes())
                pending.unlink()
            else:
                self.stop()
            raise
        pending.unlink(missing_ok=True)
        return "rollback" if rollback else "install", pid, probe_id


def main() -> None:
    start = time.monotonic()
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", type=Path, required=True)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--stop", action="store_true")
    modes.add_argument("--rollback", action="store_true")
    opts = parser.parse_args()
    os.umask(0o077)
    binary = b"" if opts.stop or opts.rollback else package_binary()
    root = opts.profile
    require(root.is_absolute() and not root.is_symlink())
    root = root.resolve()
    if not opts.stop and not opts.rollback:
        root.mkdir(parents=True, exist_ok=True)
    require(
        root.is_dir()
        and root.stat().st_uid == os.getuid()
        and not root.stat().st_mode & 0o077
    )
    marker = root / ".twinctx-install"
    require(not marker.is_symlink())
    if not marker.exists():
        require(not opts.stop and not opts.rollback and not any(root.iterdir()))
        with marker.open("x") as f:
            f.write("twinctx-local-v1")
    require(marker.is_file() and marker.read_text() == "twinctx-local-v1")
    with marker.open("r+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for path in root.rglob("*"):
            require(
                not path.is_symlink()
                and (
                    path.is_dir()
                    or (path.is_file() and path.stat().st_nlink == 1)
                    or (path == root / "data/service.sock" and path.is_socket())
                )
            )
        profile = Profile(root)
        if opts.stop:
            profile.stop()
            print(json.dumps({"action": "stop"}))
            return
        action, pid, probe_id = profile.install(binary, opts.rollback)
        print(
            json.dumps(
                dict(
                    action=action,
                    profile=str(root),
                    pid=pid,
                    mcp=str(profile.config),
                    probe_id=probe_id,
                    elapsed_ms=round((time.monotonic() - start) * 1000),
                )
            )
        )


if __name__ == "__main__":
    try:
        main()
    except (
        ValueError,
        KeyError,
        OSError,
        subprocess.SubprocessError,
        TypeError,
        IndexError,
    ) as err:
        sys.exit("Installation failed: " + type(err).__name__)
