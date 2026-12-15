"""Prepare a fixed devnet roster, or run one full Monad validator on its assigned host."""
import argparse
from contextlib import ExitStack
import ipaddress
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import tomllib

from devnet import command, create_database, devnet_env, prepare

HERE = Path(__file__).resolve().parent
NATIVE = HERE/"native"
COLLISION = HERE/"collision"


def observer(reference):
    binary = HERE / "reference-observer"
    return binary if reference and binary.exists() else HERE / "observer"


def address(endpoint, offset):
    host, port = endpoint.rsplit(":", 1)
    host = ipaddress.IPv4Address(host)
    port = int(port) + offset
    if not 1 <= port <= 65535:
        raise ValueError("port out of range")
    return f"{host}:{port}"


def setup(args):
    config = tomllib.loads(args.inventory.read_text())
    tiers = {"primary": config["primary"]}
    if args.batch:
        tiers["wan"] = config["wan"]
    if args.batch < 0 or args.stall_ms < 0 or (not args.batch and args.stall_ms):
        raise ValueError("invalid checkpoint cadence or stall timeout")
    used = set()
    weights = {}
    for tier, peers in tiers.items():
        weights[tier] = config.get(f"{tier}_weights", [1] * len(peers))
        if not peers or len(weights[tier]) != len(peers) or any(
                type(w) is not int or not 0 < w < 2**64 for w in weights[tier]):
            raise ValueError(f"{tier} needs one positive stake per validator")
        for peer in peers:
            for offset in range(9 if args.batch else 8):
                endpoint = address(peer, offset)
                if endpoint in used:
                    raise ValueError(f"overlapping endpoint {endpoint}")
                used.add(endpoint)
    out = args.output.resolve()
    out.mkdir(mode=0o700)
    client = out/"client"
    client.mkdir()
    if args.reference:
        (client/"consensus-only").touch()
    for tier, peers in tiers.items():
        prepare(out/tier, peers, NATIVE, HERE/"templates", weights[tier])
        roster = client/f"{tier}.toml"
        shutil.copyfile(out/tier/"0/config/validators.toml", roster)
        if args.batch:
            validators = tomllib.loads(roster.read_text())["validator_sets"][0]["validators"]
            (client/f"{tier}.peers").write_text("".join(
                f'{v["node_id"]} {address(peer,8)}\n' for v,peer in zip(validators,peers,strict=True)))
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        control = Path(tmp)/"control"
        if args.stall_ms:
            stakes = weights["wan"]
            registration = [str(len(stakes))] if all(w == 1 for w in stakes) else ["--weights", *map(str, stakes)]
            subprocess.run([HERE/"register_recovery", control, *registration], check=True)
            shutil.copyfile(control/"committee", client/"committee")
        for tier, peers in tiers.items():
            for i, endpoint in enumerate(peers):
                node = out/tier/str(i)
                spec = dict(tier=tier, index=i, reference=args.reference, endpoint=endpoint, batch=args.batch, stall_ms=args.stall_ms,
                            wan=tiers.get("wan", []))
                (node/"node.json").write_text(json.dumps(spec, indent=2)+"\n")
                if args.batch:
                    for group in tiers:
                        shutil.copyfile(client/f"{group}.peers", node/f"{group}.peers")
                if tier == "wan":
                    shutil.copyfile(client/"primary.toml", node/"primary.toml")
                    if args.stall_ms:
                        (node/"control/ballots").mkdir(parents=True)
                        shutil.copyfile(control/"committee", node/"control/committee")
                        shutil.move(control/f"voter-{i}.key", node/"control")
    (client/"endpoints.json").write_text(json.dumps(tiers,indent=2)+"\n")


def node(directory):
    directory = directory.resolve()
    spec = json.loads((directory/"node.json").read_text())
    endpoint, i, k = spec["endpoint"], spec["index"], spec["batch"]
    wan = spec["tier"] == "wan"
    env = devnet_env()
    replay = directory/"replay"
    reference = spec.get("reference", False)
    if reference:
        env["MONADBFT_REFERENCE_LISTEN"] = address(endpoint,5)
        (directory/"ledger").mkdir(exist_ok=True)
        (directory/"ledger/wal").touch()
    elif not (directory/"test.db").exists():
        create_database(directory, NATIVE)
    if wan:
        if not replay.exists():
            replay.mkdir()
            if not reference:
                create_database(replay, NATIVE)
                info = subprocess.check_output(command(NATIVE,"collision-watch",replay/"test.db","--genesis-root"), env=env)
                tag, value = info.split()
                if tag != b"GENESIS": raise ValueError("missing EVM genesis commitment")
                (replay/"genesis-root").write_bytes(value)
            shutil.copyfile(directory/"primary.toml", replay/"validators.toml")
        env.update(MONAD_CHECKPOINT_DIR=str(replay), MONAD_CHECKPOINT_LISTEN=address(endpoint,2))
        if spec["stall_ms"]:
            env.update(COLLISION_CONTROL=str(directory/"control"), COLLISION_VOTER=str(i),
                       COLLISION_STALL_MS=str(spec["stall_ms"]), COLLISION_BALLOT_LISTEN=address(endpoint,3),
                       COLLISION_BALLOT_PEERS=",".join(address(p,3) for j,p in enumerate(spec["wan"]) if j!=i),
                       COLLISION_RECOVERY_LISTEN=address(endpoint,4))
    elif k:
        wan_peers = spec["wan"]
        targets = [wan_peers[(i + offset) % len(wan_peers)] for offset in range(min(2, len(wan_peers)))]
        env.update(MONAD_CHECKPOINT_BLOCKS=str(k),
                   MONAD_CHECKPOINT_PEERS=",".join(address(peer, 2) for peer in targets))
    if k:
        env["MONAD_STREAM_BIND"] = address(endpoint,8)
        if wan:
            sources = [s.rsplit(" ", 1)[1] for group in ("wan", "primary")
                       for s in (directory/f"{group}.peers").read_text().splitlines()]
            env["MONAD_CHECKPOINT_PROOF_PEERS"]=",".join(address(p,6) for p in spec["wan"] if p!=endpoint)
            env.update(MONAD_STREAM_PRIMARY=str(directory/"primary.peers"), MONAD_STREAM_WAN=str(directory/"wan.peers"),
                       MONAD_STREAM_REPAIR=",".join(s for s in sources if s != address(endpoint,8)))
        else:
            env["MONAD_STREAM_PUBLISH"] = str(directory/"wan.peers")
    if (directory/"hold-repair").exists(): env["MONAD_TEST_WITHHOLD_SECOND"]=str(directory/"hold-repair")
    processes = []
    def start(name, argv, cwd, stack):
        log = stack.enter_context((directory/(name+".log")).open("ab"))
        p = subprocess.Popen(argv,cwd=cwd,env=env,stdin=subprocess.DEVNULL,stdout=log,stderr=log,start_new_session=True)
        processes.append((name,p))
    def check():
        for name,p in processes:
            if p.poll() is not None: raise RuntimeError(f"{name} exited with {p.returncode}, see {directory}")
    def stop(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, stop)
    with ExitStack() as stack:
        try:
            executors = [] if reference else [(directory,COLLISION if wan else NATIVE)]
            if wan and not reference: executors.append((replay,COLLISION))
            for cwd, runtime in executors:
                opts = ["--statesync","statesync.sock"] if cwd==directory else []
                start("execution" if cwd==directory else "replay",
                      command(runtime,"monad","--chain","monad_devnet","--db","test.db","--block_db",cwd/"ledger",
                              "--disable-sq-thread-cpu","--log_level","ERROR",*opts),cwd,stack)
            start("consensus",command(COLLISION if k else NATIVE,"monadbft" if reference else "monad-node","--secp-identity","config/id-secp",
                "--bls-identity","config/id-bls","--node-config","config/node.toml","--forkpoint-config","config/forkpoint.genesis.toml",
                "--validators-path","config/validators.toml","--persisted-peers-path","config/peers.toml","--statesync-ipc-path","statesync.sock",
                "--wal-path","wal","--mempool-ipc-path","mempool.sock","--control-panel-ipc-path","control.sock",
                "--ledger-path",directory/"ledger","--triedb-path","test.db"),directory,stack)
            start("order-proofs",[observer(reference),"serve",directory/"ledger",address(endpoint,6)],directory,stack)
            if not reference:
                start("execution-proofs",command(NATIVE,"transfer-receipts",(replay if wan else directory)/"test.db",
                  "--listen",address(endpoint,7)),directory,stack)
            if not wan and not reference:
                start("ingress",[sys.executable,HERE/"ingress.py",address(endpoint,5),
                                 *command(NATIVE,"collision-submit","mempool.sock")],directory,stack)
            while True:
                check()
                time.sleep(.2)
        except KeyboardInterrupt:
            pass
        finally:
            for _,p in reversed(processes):
                try: os.killpg(p.pid,signal.SIGTERM)
                except ProcessLookupError: pass
            for _,p in processes:
                try: p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(p.pid,signal.SIGKILL)
                    p.wait()


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest="action",required=True)
    init=sub.add_parser("setup")
    init.add_argument("inventory",type=Path)
    init.add_argument("output",type=Path)
    init.add_argument("--reference", action="store_true", help="use the bundled consensus-only workload")
    init.add_argument("--batch",type=int,default=0)
    init.add_argument("--stall-ms",type=int,default=0)
    run=sub.add_parser("node")
    run.add_argument("directory",type=Path)
    args=parser.parse_args()
    if args.action=="setup": setup(args)
    else: node(args.directory)
