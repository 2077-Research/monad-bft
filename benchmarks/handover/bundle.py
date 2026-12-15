"""Package the validator, proof tools and fixtures for a fresh handover run."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess

from devnet import command

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
REFERENCE = False
STOCK = "7383ba5aa6880c4cc8e78c6425cbfb2a5c81a09a"
STOCK_EXECUTION = "833104bca023e02e7fa6fce0a47626c5b91c3372"


def version(runtime, name):
    output = subprocess.check_output(command(runtime, name, "--version"), text=True)
    return json.loads(output.split(" ", 1)[1])


def execution_version(runtime):
    output = subprocess.check_output(command(runtime, "monad", "--help"), text=True)
    return output.splitlines()[0].split()[1]


def copy_runtime(source, dest, programs):
    dest.mkdir()
    for name in ("ld-linux-x86-64.so.2", *programs):
        shutil.copy2(source / name, dest / name)
    for library in source.glob("*.so*"):
        shutil.copy2(library, dest / library.name)


def bundle(args):
    out = args.output.resolve()
    native = args.native_runtime.resolve()
    runtime = args.collision_runtime.resolve()
    release = args.target_dir.resolve() / "release"
    engine = "monadbft" if REFERENCE else "monad-node"
    stock = version(native, engine)
    if stock["commit"] != STOCK:
        raise ValueError(f"expected stock consensus {STOCK}, got {stock['commit']}")
    execution = subprocess.check_output(
        ["git", "rev-parse", "HEAD:monad-execution"], cwd=ROOT, text=True,
    ).strip()
    if execution_version(runtime) != execution:
        raise ValueError(f"Collision runtime must use execution revision {execution}")
    if not REFERENCE and execution_version(native) != STOCK_EXECUTION:
        raise ValueError(f"stock runtime must use execution revision {STOCK_EXECUTION}")

    out.mkdir()
    native_programs = [engine, "monad-keystore", "sign-name-record"]
    if not REFERENCE:
        native_programs.extend([
            "monad", "monad-mpt", "collision-submit", "collision-watch", "transfer-receipts",
        ])
    copy_runtime(native, out / "native", native_programs)
    copy_runtime(runtime, out / "collision", () if REFERENCE else ("monad",))
    shutil.copy2(release / "monad-node", out / "collision" / engine)
    collision = version(out / "collision", engine)
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    if collision["commit"] != head:
        raise ValueError(f"rebuild the Collision validator at checkout revision {head}")

    scripts = ["client.py", "cluster.py", "devnet.py", "loopback.py",
               "loopback.toml", "stream_smoke.py", "sweep.py"]
    if REFERENCE:
        output = subprocess.check_output(
            command(out / "collision", engine, "--reference-sends"), text=True,
        )
        (out / "reference-sends.json").write_text(
            json.dumps([line.split() for line in output.splitlines()]) + "\n"
        )
    else:
        scripts.extend(["ingress.py", "recovery_cases.py", "recovery-cases.json", "sends.json"])
    for name in scripts:
        shutil.copy2(HERE / name, out / name)
    for example in ("observer", "register_recovery"):
        shutil.copy2(release / "examples" / example, out / example)
    templates = out / "templates"
    templates.mkdir()
    for name in ("node.toml", "forkpoint.genesis.toml", "profile.json"):
        shutil.copy2(ROOT / "docker/devnet/monad/config" / name, templates / name)

    files = {}
    for path in sorted(p for p in out.rglob("*") if p.is_file()):
        with path.open("rb") as stream:
            files[str(path.relative_to(out))] = hashlib.file_digest(stream, "sha256").hexdigest()
    (out / "manifest.json").write_text(json.dumps({
        "stock_consensus": stock,
        "stock_execution": None if REFERENCE else STOCK_EXECUTION,
        "collision_consensus": collision,
        "collision_execution": execution,
        "sha256": files,
    }, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--target-dir", type=Path, default=ROOT / "target")
    parser.add_argument("--native-runtime", type=Path, required=True)
    parser.add_argument("--collision-runtime", type=Path, required=True)
    bundle(parser.parse_args())
