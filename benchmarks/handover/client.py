"""Submit a signed devnet transfer and independently verify the validator proofs over TCP."""
import argparse
import asyncio
import json
import os
from pathlib import Path

from cluster import HERE, NATIVE, address, observer
from devnet import command


def recovery_frame(parent, raw):
    size = len(raw)
    length = size.to_bytes(2, "big") if size <= 65535 else b"\x00\x00" + size.to_bytes(4, "big")
    return bytes.fromhex(parent) + length + raw


async def request(peer, payload, recovery=False):
    host, port = peer.rsplit(":",1)
    reader, writer = await asyncio.open_connection(host,int(port))
    try:
        if not recovery and (await reader.readline()).strip()!=b"READY":
            raise RuntimeError("primary ingress unavailable")
        writer.write(payload)
        await writer.drain()
        if recovery:
            if await reader.readexactly(1)!=b"\x01": raise RuntimeError("recovery input rejected")
        else:
            while row:=await reader.readline():
                if row.startswith(b"SENT "): return
            raise RuntimeError("submission connection closed")
    finally:
        writer.close()
        await writer.wait_closed()


async def client(directory, recovery, recovery_inputs=None, before_recovery=None, check_inflight=True):
    endpoints=json.loads((directory/"endpoints.json").read_text())
    reference = (directory/"consensus-only").exists()
    payment, successor, *extra=json.loads((HERE/("reference-sends.json" if reference else "sends.json")).read_text())
    collision="wan" in endpoints
    stages=["primary","hard"] if collision else ["native"]
    ready = {stage: asyncio.Event() for stage in stages}
    received = {stage: asyncio.Event() for stage in stages}
    recovery_inputs = [successor] if recovery_inputs is None else recovery_inputs
    confirmed = {tx_hash: asyncio.Event() for tx_hash, _ in recovery_inputs}
    inflight_primary=asyncio.Event()
    inflight_hard=asyncio.Event()
    takeover=asyncio.Queue()
    tasks=[]

    def mark_verified(stage, tx_hash, event):
        if stage == "hard" and tx_hash in confirmed and not any(
            receipt.is_set() for receipt in confirmed.values()
        ):
            print("Verified first recovery receipt", flush=True)
        event.set()

    async def watch(stage):
        tier="wan" if stage=="hard" else "primary"
        peer=endpoints[tier][0]
        env=dict(os.environ)
        if stage=="hard": env["MONAD_STREAM_BLOCK_PEER"]=",".join(address(p,8) for p in endpoints[tier])
        if (directory/"committee").exists(): env["COLLISION_CONTROL"]=str(directory)
        proof=await asyncio.create_subprocess_exec(observer(reference),stage,"tcp://"+",".join(address(p,6) for p in endpoints[tier]),
            directory/(tier+".toml"),directory/"primary.toml","1","-",env=env,stdout=asyncio.subprocess.PIPE)
        receipt=None
        try:
            if not reference:
                receipt=await asyncio.create_subprocess_exec(*command(NATIVE,"transfer-receipts","tcp://"+address(peer,7)),
                    stdin=asyncio.subprocess.PIPE,stdout=asyncio.subprocess.PIPE)
                if (await receipt.stdout.readline()).strip()!=b"READY": raise RuntimeError("execution verifier failed")
            blocks={}
            while line:=await proof.stdout.readline():
                row=line.decode().split()
                if row[0]=="COMPACT":
                    print(" ".join(row),flush=True)
                elif row[0]=="TAKEOVER":
                    await takeover.put(row[3])
                elif row[0]=="BLOCK":
                    if stage=="hard" and int(row[2])<=4: print(" ".join(row),flush=True)
                    ready[stage].set()
                    if reference: continue
                    blocks[int(row[2])]=[int(row[4]),[]]
                elif row[0]=="TX":
                    if not reference and (row[3] == payment[0] or row[3] in confirmed):
                        print(f"{stage} verified order of {row[3]} in block {row[2]}",flush=True)
                    if extra and row[3]==extra[0][0]:
                        (inflight_hard if stage=="hard" else inflight_primary).set()
                    if reference:
                        event = received[stage] if row[3]==payment[0] else confirmed.get(row[3]) if stage=="hard" else None
                        if event is not None:
                            print(f"{stage} verified order of {row[3]} in block {row[2]}",flush=True)
                            mark_verified(stage, row[3], event)
                    else:
                        blocks[int(row[2])][1].append(row[3])
                elif row[0]=="STATE" and not reference:
                    height=int(row[3])
                    if height not in blocks: continue
                    count,hashes=blocks.pop(height)
                    if count!=len(hashes): raise ValueError("incomplete authenticated source block")
                    wanted = {payment[0]: received[stage]}
                    if stage == "hard": wanted.update(confirmed)
                    targets = [(h, wanted[h]) for h in hashes if h in wanted]
                    if not targets: continue
                    query=" ".join([str(height),str(count),*row[4:7]])+"\n"
                    while True:
                        receipt.stdin.write(query.encode())
                        await receipt.stdin.drain()
                        response=(await receipt.stdout.readline()).decode().split()
                        if response!=["WAIT",str(height)]: break
                        await asyncio.sleep(.05)
                    if len(response)!=3 or response[:2]!=["VERIFIED",str(height)] or len(response[2])!=count:
                        raise ValueError("invalid execution evidence")
                    for h,event in targets:
                        if response[2][hashes.index(h)]!="1": raise ValueError("transfer reverted")
                        print(f"{stage} verified transfer {h} in application block {height}",flush=True)
                        mark_verified(stage, h, event)
            raise RuntimeError(f"{stage} order verifier exited")
        finally:
            for p in (proof,receipt):
                if p is not None and p.returncode is None:
                    p.terminate()
                    await p.wait()

    async def wait(awaitable):
        goal=asyncio.ensure_future(awaitable)
        try:
            done,_=await asyncio.wait([goal,*tasks],return_when=asyncio.FIRST_COMPLETED)
            for t in tasks:
                if t in done: t.result()
            return await goal
        finally:
            goal.cancel()

    try:
        for stage in stages: tasks.append(asyncio.create_task(watch(stage)))
        await wait(asyncio.gather(*(e.wait() for e in ready.values())))
        if reference:
            raw = bytes.fromhex(payment[1])
            await request(address(endpoints["primary"][0],5),len(raw).to_bytes(2,"big")+raw,True)
        else:
            await request(address(endpoints["primary"][0],5),(payment[1]+"\n").encode())
        if recovery and reference:
            await wait(received["primary"].wait())
            print("Primary receipt verified; hard receipt observed before cut request:", received["hard"].is_set(),flush=True)
        else:
            await wait(asyncio.gather(*(e.wait() for e in received.values())))
        if recovery:
            if not collision: raise ValueError("recovery requires WAN mode")
            if check_inflight and extra and not reference:
                await request(address(endpoints["primary"][0],5),(extra[0][1]+"\n").encode())
                await wait(inflight_primary.wait())
                if inflight_hard.is_set(): raise RuntimeError("in-flight transfer already hard at cut request")
                print(f"In flight at cut request: {extra[0][0]}",flush=True)
            primary=tasks.pop(0)
            primary.cancel()
            await asyncio.gather(primary,return_exceptions=True)
            print("Ready for primary cut",flush=True)
            parent=await wait(takeover.get())
            print(f"Verified WAN takeover at {parent}",flush=True)
            if before_recovery is not None:
                await before_recovery(parent, endpoints["wan"])
            async def submit(tx_hash, signed):
                raw = bytes.fromhex(signed.removeprefix("0x"))
                message = len(raw).to_bytes(2, "big") + raw if reference else recovery_frame(parent, raw)
                while not confirmed[tx_hash].is_set():
                    replies = await asyncio.gather(*(request(address(peer, 5 if reference else 4), message, True)
                                                     for peer in endpoints["wan"]), return_exceptions=True)
                    if any(result is None for result in replies): return
                    await asyncio.sleep(.1)
            await wait(asyncio.gather(*(submit(h, signed) for h, signed in recovery_inputs)))
            await wait(asyncio.gather(*(event.wait() for event in confirmed.values())))
    finally:
        for t in tasks: t.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory",type=Path)
    parser.add_argument("--recover",action="store_true")
    parser.add_argument("--timeout",type=int,default=120)
    args=parser.parse_args()
    asyncio.run(asyncio.wait_for(client(args.directory.resolve(),args.recover),args.timeout))
