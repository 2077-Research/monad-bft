"""Full-node loopback client for a rejected EVM block followed by two valid transactions."""
import asyncio
import json
from pathlib import Path
import sys

from client import address, client, recovery_frame, request


async def run(directory):
    cases = json.loads(Path(__file__).with_name("recovery-cases.json").read_text())

    async def reject(parent, peers):
        _, signed = cases["invalid"]
        frame = recovery_frame(parent, bytes.fromhex(signed[2:]))
        # A proof can reach the client before a particular voter has installed the boundary.
        async def submit(peer):
            while True:
                try:
                    await request(address(peer, 4), frame, True)
                    return
                except (OSError, asyncio.IncompleteReadError):
                    await asyncio.sleep(.05)
        await asyncio.gather(*(submit(peer) for peer in peers))
        # Only this regression driver reads the private negative acknowledgements.
        # The two successful receipts come from the ordinary network proof client.
        voters = directory.parent / "wan"
        while not any(voters.glob("*/replay/ledger/rejected/*/*")):
            await asyncio.sleep(.05)
        print(f"Native executor rejected the {cases.get('reason', 'unfunded')} recovery input", flush=True)

    await asyncio.wait_for(client(directory, True, cases["valid"], reject, check_inflight=False), 150)


if __name__ == "__main__":
    asyncio.run(run(Path(sys.argv[1]).resolve()))
