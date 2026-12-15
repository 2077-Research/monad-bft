"""Smoke-test a relocatable cluster bundle by launching its real per-host commands on loopback."""
import argparse
import asyncio
from contextlib import ExitStack
import os
from pathlib import Path
import signal
import sys
import time
import tempfile
import json
from stream_smoke import release_repair, verify

from cluster import HERE, address, observer


async def stop(nodes):
    for p in nodes:
        if p.returncode is None:
            p.send_signal(signal.SIGTERM)
    await asyncio.gather(*(p.wait() for p in nodes))


async def run(args,work):
    async def launch(*cmd,stdout=None):
        return await asyncio.create_subprocess_exec(*cmd,stdin=asyncio.subprocess.DEVNULL,stdout=stdout)
    processes=[]
    wan_nodes=[]
    logs=ExitStack()
    cfg=work/"nodes"
    cluster=[sys.executable,HERE/"cluster.py"]
    envs=await launch(*cluster,"setup",HERE/"loopback.toml",cfg,"--batch",str(args.batch),
                      "--stall-ms",str(args.stall_ms or 12000) if args.cut else "0",
                      *(["--reference"] if args.reference else []))
    if await envs.wait(): raise RuntimeError("roster setup failed")
    async def launch_tier(tier, skip=(), suffix=""):
        group=[]
        for node in sorted((cfg/tier).iterdir()):
            if node.name in skip: continue
            log=logs.enter_context((args.output/f"{tier}-{node.name}{suffix}.log").open("x"))
            p=await launch(*cluster,"node",node,stdout=log)
            processes.append(p)
            group.append(p)
        return group
    try:
        if args.stream:
            os.environ["MONAD_STREAM_DUMP"]=str(args.output/"checkpoint.rlp")
            os.environ["RUST_LOG"]="error,collision_stream=debug"
            gate = cfg/"wan/0/hold-repair"
            gate.touch()
            wan_nodes = await launch_tier("wan", skip=("3",))
            peers = json.loads((cfg/"client/endpoints.json").read_text())["wan"]
            for peer in peers[:3]:
                host,port=address(peer,8).rsplit(":",1)
                while True:
                    if any(p.returncode is not None for p in wan_nodes): raise RuntimeError("WAN startup failed")
                    try:
                        _,w=await asyncio.open_connection(host,int(port))
                        w.close()
                        await w.wait_closed()
                        break
                    except OSError: await asyncio.sleep(.1)
        elif args.batch and args.reference:
            wan_nodes = await launch_tier("wan")
        primary=await launch_tier("primary")
        endpoint=json.loads((cfg/"client/endpoints.json").read_text())["primary"][0]
        roster=cfg/"client/primary.toml"
        while True:
            check=await asyncio.create_subprocess_exec(observer(args.reference),"native","tcp://"+address(endpoint,6),
                roster,roster,"1","-","--once",stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.DEVNULL)
            out,_=await check.communicate()
            if any(p.returncode is not None for p in primary): raise RuntimeError("primary startup failed")
            if check.returncode==0 and b"BLOCK native " in out: break
            await asyncio.sleep(.5)
        if args.stream:
            await release_repair(cfg/"wan/0/consensus.log", gate, args.output)
            wan_nodes.extend(await launch_tier("wan", skip=("0","1","2")))
        elif args.batch and not args.reference: wan_nodes=await launch_tier("wan")
        # The client needs only its public roster directory, sample signed sends and network addresses.
        driver = "recovery_cases.py" if args.recovery_cases else "client.py"
        cmd=[sys.executable,HERE/driver,cfg/"client"]
        if args.cut and not args.recovery_cases: cmd.append("--recover")
        client=await launch(*cmd,stdout=asyncio.subprocess.PIPE)
        processes.append(client)
        cut_at = takeover_at = recovery_at = None
        with (args.output/"client.log").open("x") as log:
            while line:=await client.stdout.readline():
                observed_at = time.monotonic_ns()
                msg=line.decode().strip()
                print(msg,flush=True)
                print(msg,file=log,flush=True)
                if msg=="Ready for primary cut":
                    cut_at = observed_at
                    (args.output/"cut.monotonic-ns").write_text(str(cut_at)+"\n")
                    await stop(primary)
                elif msg.startswith("Verified WAN takeover at "):
                    takeover_at = observed_at
                elif msg == "Verified first recovery receipt":
                    recovery_at = observed_at
        if await client.wait() or (cut_at is not None) != args.cut:
            raise RuntimeError("client smoke verification failed")
        if args.cut:
            if takeover_at is None or recovery_at is None or not cut_at < takeover_at <= recovery_at:
                raise RuntimeError("missing or out-of-order failover measurements")
            (args.output/"timing.json").write_text(json.dumps({
                "stall_ms": args.stall_ms or 12000,
                "cut_monotonic_ns": cut_at,
                "verified_takeover_monotonic_ns": takeover_at,
                "first_verified_recovery_monotonic_ns": recovery_at,
                "cut_to_verified_takeover_ms": (takeover_at - cut_at) / 1_000_000,
                "cut_to_first_verified_recovery_ms": (recovery_at - cut_at) / 1_000_000,
            }, indent=2) + "\n")
        if any(p.returncode is not None for p in wan_nodes):
            raise RuntimeError("a WAN supervisor exited before the receipt")
        if args.restart_voter:
            voter = cfg / "wan" / "0"
            custody = voter / "replay" / "custody"
            await stop([wan_nodes[0]])
            before = (custody / "votes.rlp").stat().st_size
            cursor = (custody / "finalized.rlp").read_bytes()
            os.environ.setdefault("RUST_LOG", "warn,monad_checkpoint=debug")
            resumed, = await launch_tier("wan", skip=[p.name for p in voter.parent.iterdir() if p != voter],
                                         suffix="-restart")
            async with asyncio.timeout(45):
                while (custody / "votes.rlp").stat().st_size <= before:
                    if resumed.returncode is not None: raise RuntimeError("restarted voter exited")
                    await asyncio.sleep(.1)
            after = (custody / "votes.rlp").stat().st_size
            print(f"Restarted WAN voter 0 protected new work in the same journal ({before} to {after} bytes)", flush=True)
            (args.output / "restart.json").write_text(json.dumps({
                "voter": 0, "saved_cursor_rlp": cursor.hex(), "journal_before": before, "journal_after": after}) + "\n")
    finally:
        await stop(processes)
        for tier in ("primary","wan"):
            for node in (cfg/tier).glob("*"):
                for log in node.glob("*.log"):
                    if log.stat().st_size:
                        import shutil
                        shutil.copy2(log,args.output/f"{tier}-{node.name}-{log.name}")
        logs.close()
    if args.stream: verify(args.output, observer(args.reference))


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output",type=Path)
    parser.add_argument("--batch",type=int,default=0)
    parser.add_argument("--reference",action="store_true")
    parser.add_argument("--cut",action="store_true")
    parser.add_argument("--stall-ms",type=int,help="stall window for a primary cut")
    parser.add_argument("--stream",action="store_true",help="check early RaptorCast delivery and withheld block repair")
    parser.add_argument("--recovery-cases", action="store_true", help="exercise rejected and multi-transaction native EVM blocks")
    parser.add_argument("--restart-voter", action="store_true", help="reopen voter zero on the same ledger after recovery")
    args=parser.parse_args()
    if args.restart_voter and (not args.cut or args.reference): parser.error("--restart-voter requires a full-node cut")
    if args.recovery_cases and (not args.cut or args.reference): parser.error("--recovery-cases requires a full-node cut")
    if args.stream and (args.batch!=4 or args.cut): parser.error("the stream fault smoke uses --batch 4 without --cut")
    if args.cut and not args.batch: parser.error("a primary cut requires a WAN tier")
    if args.stall_ms is not None and (not args.cut or args.stall_ms <= 0):
        parser.error("--stall-ms requires a primary cut and a positive duration")
    args.output=args.output.resolve()
    args.output.mkdir(parents=True)
    with tempfile.TemporaryDirectory(dir=args.output) as temp:
        asyncio.run(asyncio.wait_for(run(args,Path(temp)),240))
