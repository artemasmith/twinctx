"""Build a private native bundle from the pinned Go module, without user files."""

import argparse
import hashlib
import io
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[1]
MODULE = ROOT / "experimental/replica"


def go(*args):
    return subprocess.check_output(
        ["go", *args], cwd=MODULE, env={**os.environ, "GOWORK": "off"}, text=True
    ).strip()


def line(data, name):
    return f"{hashlib.sha256(data).hexdigest()}  {name}\n"


def build(output, version):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", version):
        raise ValueError("invalid version")
    system, arch, host, cpu, go_root = go(
        "env", "GOOS", "GOARCH", "GOHOSTOS", "GOHOSTARCH", "GOROOT"
    ).splitlines()
    if (
        system not in ("darwin", "linux")
        or arch not in ("arm64", "amd64")
        or (system, arch) != (host, cpu)
    ):
        raise ValueError("native builds only")
    go("mod", "verify")
    files = {name: (ROOT / name).read_bytes() for name in ("LICENSE", "NOTICE")}
    files["GO-LICENSE"] = (Path(go_root) / "LICENSE").read_bytes()
    files["install.py"] = (ROOT / "deploy/install.py").read_bytes()
    for name in ["README", "REPORT", "PILOT"]:
        files[name + ".md"] = (ROOT / f"docs/package/{name}.md").read_bytes()
    info = [version, system, arch, go("version")]
    # Package notices for the modules actually linked on this target.
    modules = go(
        "list",
        "-tags",
        "sqlite_fts5",
        "-deps",
        "-f",
        "{{with .Module}}{{if not .Main}}{{.Path}}@{{.Version}}|{{.Dir}}{{end}}{{end}}",
        "./cmd/twinctx-mcp",
    )
    for i, record in enumerate(sorted(set(modules.splitlines()))):
        if not record:
            continue
        module, dirname = record.split("|")
        if not dirname:
            raise ValueError("missing dependency")
        prefix = f"dependency-{i}"
        info.append(f"{prefix} {module}")
        for name in ["LICENSE", "NOTICE"]:
            path = Path(dirname) / name
            if name == "LICENSE" or path.is_file():
                files[f"{prefix}-{name}"] = path.read_bytes()
    files["VERSION"] = ("\n".join(info) + "\n").encode()
    with tempfile.TemporaryDirectory() as tmp:
        exe = Path(tmp) / "twinctx-mcp"
        go(
            "build",
            "-trimpath",
            "-buildvcs=false",
            "-tags",
            "sqlite_fts5",
            "-o",
            str(exe),
            "./cmd/twinctx-mcp",
        )
        files[exe.name] = exe.read_bytes()
    files["SHA256SUMS"] = "".join(line(files[n], n) for n in sorted(files)).encode()
    output.mkdir(parents=True, exist_ok=True, mode=0o700)
    bundle = output / f"twinctx-{version}-{system}-{arch}.tar.gz"
    with bundle.open("xb") as stream, tarfile.open(fileobj=stream, mode="w:gz") as tar:
        for name, data in sorted(files.items()):
            entry = tarfile.TarInfo(name)
            entry.mode = 0o755 if name == "twinctx-mcp" else 0o644
            entry.size = len(data)
            tar.addfile(entry, io.BytesIO(data))
    with Path(str(bundle) + ".sha256").open("x") as checksum:
        checksum.write(line(bundle.read_bytes(), bundle.name))
    print(bundle)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--version")
    parser.add_argument("--verify", type=Path)
    args = parser.parse_args()
    if args.verify and not (args.output or args.version):
        if Path(str(args.verify) + ".sha256").read_text() != line(
            args.verify.read_bytes(), args.verify.name
        ):
            parser.error("checksum mismatch")
        print("OK")
    elif args.output and args.version and not args.verify:
        build(args.output, args.version)
    else:
        parser.error("use --output DIR --version VERSION or --verify ARCHIVE")


if __name__ == "__main__":
    main()
