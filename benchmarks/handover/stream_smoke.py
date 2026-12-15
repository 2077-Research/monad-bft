"""Check timestamps, compact checkpoint decoding, and native signing in the four-block smoke."""
import asyncio
import json
import subprocess
from pathlib import Path


def events(path):
    if not path.exists():
        return []
    rows = []
    for line in path.read_text(errors="replace").splitlines():
        if '"collision_stream"' not in line: continue
        try: obj = json.loads(line)
        except ValueError: continue  # the validator may still be writing the last line
        rows.append(dict(time=obj["timestamp"], **obj["fields"]))
    return rows


async def release_repair(log, gate, output):
    while True:
        rows = events(log)
        withheld = {r["id"] for r in rows if r["event"]=="withheld"}
        rejected = [r for r in rows if r["event"]=="protect" and not r["accepted"]
                    and any(block in r["reason"] for block in withheld)]
        if rejected:
            gate.unlink()
            (output/"repair-release.json").write_text(json.dumps(rejected[0])+"\n")
            return
        await asyncio.sleep(.05)


def verify(output, observer=None):
    import gzip
    if (output/"events.jsonl.gz").exists():
        raw = {}
        with gzip.open(output/"events.jsonl.gz","rt") as f:
            for line in f:
                item=json.loads(line)
                raw.setdefault(item["node"],[]).append(dict(time=item["timestamp"], **item["fields"]))
        node = lambda name: raw.get(name,[])
    else:
        node = lambda name: events(output/f"{name}-consensus.log")
    wan = {i: node(f"wan-{i}") for i in range(4)}
    primary = [dict(voter=i, **r) for i in range(4) for r in node(f"primary-{i}")]
    client = (output/"client.log").read_text().splitlines()
    first = next(x.split() for x in client if x.startswith("COMPACT ") and x.split()[2:4]==["1","4"])
    last = first[5]
    decoded = subprocess.check_output([observer or Path(__file__).with_name("observer"),"inspect",output/"checkpoint.rlp"],text=True)
    fields = dict(f.split("=",1) for f in decoded.split())
    assert fields["source_last"] == "0x"+last and fields["count"]=="4" and fields["bodies"]=="0"
    votes = {}
    for r in primary:
        if r["event"]=="signed_vote" and r["id"]=="0x"+last:
            voters = votes.setdefault(r["round"], {})
            voters[r["voter"]] = min(r["time"], voters.get(r["voter"], r["time"]))
    # The first QC naming block four requires three distinct equal-weight primary
    # signatures for the same round. Each trace is emitted before dispatch.
    quorum = min(sorted(voters.values())[2] for voters in votes.values() if len(voters)>=3)
    # Monad commits the parent on two adjacent QCs. Identify the exact
    # second QC from the wire record; voting for block four alone is earlier.
    commit_votes = {}
    for r in primary:
        if r["event"]=="signed_vote" and r["id"]==fields["proof_block"] and r["round"]==int(fields["proof_round"]):
            commit_votes[r["voter"]]=min(r["time"],commit_votes.get(r["voter"],r["time"]))
    proof_quorum = sorted(commit_votes.values())[2]
    originals = {int(r[2]): "0x"+r[3] for line in client if (r:=line.split())[:2]==["BLOCK","hard"]}
    assert originals[4] == "0x"+last
    early = None
    for i, rows in wan.items():
        streamed = [r for r in rows if r["event"] in ("received","streamed")]
        fourth = next((r for r in streamed if r["height"]==4 and r["id"]==originals[4]),None)
        if not fourth: continue
        pub = min(r["time"] for r in primary if r["event"]=="publish" and r["round"]==fourth["round"])
        source = [next((r for r in streamed if r["height"]==h and r["id"]==originals[h] and r["time"]<proof_quorum),None) for h in (1,2,3)]
        if all(source):
            early = dict(voter=i, receipts=source, fourth_proposal_publish=pub, earliest_fourth_block_quorum=quorum, commit_proof_quorum=proof_quorum,
                         proof_block=fields["proof_block"],proof_round=int(fields["proof_round"]))
            break
    assert early, "no voter reconstructed all three source blocks before the native commit proof could form"
    rows = wan[0]
    rejection = json.loads((output/"repair-release.json").read_text())
    withheld = next(r for r in rows if r["event"]=="withheld" and r["id"] in rejection["reason"])
    repaired = next(r for r in rows if r["event"]=="repaired" and r["id"]==withheld["id"])
    allowed = next(r for r in rows if r["event"]=="protect" and r["accepted"] and last in r["last"] and r["time"]>=repaired["time"])
    signed = next(r for r in rows if r["event"]=="signed_vote" and r["id"]==allowed["id"] and r["round"]==allowed["round"])
    assert rejection["time"] < repaired["time"] <= allowed["time"] <= signed["time"]
    assert not any(r["event"]=="signed_vote" and r["id"] in {rejection["id"],allowed["id"]}
                   and r["time"]<repaired["time"] for r in rows)
    custody = [next(r for r in rows if r["event"] in ("streamed","repaired") and r["id"]==originals[h]
                    and r["time"]<=signed["time"]) for h in (1,2,3,4)]
    evidence=dict(early=early, signer_custody=custody, compact=dict(first=1,last=4,parent=first[4],last_id=last,bytes=int(first[6]),
        source_bodies_in_record=int(fields["bodies"]),originals_verified=int(first[7])), withheld=withheld,rejected=rejection,repaired=repaired,
        allowed=allowed,signed=signed)
    (output/"stream.json").write_text(json.dumps(evidence,indent=2)+"\n")

if __name__ == "__main__":
    import argparse
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output",type=Path)
    parser.add_argument("--observer",type=Path)
    args=parser.parse_args()
    verify(args.output,args.observer)
