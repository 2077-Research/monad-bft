# Collision handover on MonadBFT

## LAN-to-WAN failover results

The standalone MonadBFT reference runs one validator per process with native RaptorCast and the native pacemaker. The LAN certifies the order of signed inputs and streams the original proposals. WAN validators retain the originals, verify the compact checkpoint against its exact predecessor, and order it through native consensus. On takeover, the WAN can order a fresh input on the recovered history.

| Measurement | Result |
| --- | --- |
| Client-verified WAN takeover after a whole-LAN cut | Pending |
| First client-verified recovery order | Pending |

## Evidence and reproduction

- [Reproduction instructions and demo profiles](benchmarks/handover/README.md#reproduce)
- [Results and measurement conditions](benchmarks/handover/results/README.md)
- [Full Monad execution branch](https://github.com/2077-Research/monad-bft/tree/collision-full)

## Performance comparisons

Performance comparisons between Collision and stock MonadBFT are forthcoming.
