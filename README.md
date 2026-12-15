# Collision on Monad

## LAN-to-WAN failover results

Collision checkpoints native Monad blocks. WAN validators receive the original proposals through RaptorCast and replay the source chain with the C++ executor. The independent client checks ordered inclusion, the certified execution header, the receipt trie, and transfer success. After takeover, native Monad execution handles new WAN transactions on the recovered state.

In an archived whole-LAN cutoff with a 12 s stall window, the client verified WAN takeover after **14.407 s** and successful execution of a fresh transfer after **16.222 s**.

![Verified WAN takeover and first verified recovery execution times for three archived full Monad cutoffs.](handover.png)

| Stall window | Source blocks per checkpoint | Verified takeover | First verified recovery execution |
| ---: | ---: | ---: | ---: |
| 8 s | 3 | 11.736 s | 13.218 s |
| 12 s | 4 | 14.407 s | 16.222 s |

Each row is one trial on an earlier full-client build, with four LAN and four WAN validators on one host. Both intervals start at the cutoff. A repeated timing sweep of the current full-client build remains pending. [Measurement conditions and per-trial evidence](benchmarks/handover/results/README.md)

## Evidence and reproduction

- [Reproduction instructions and demo profiles](benchmarks/handover/README.md#reproduce)
- [Results and measurement conditions](benchmarks/handover/results/README.md)
- [Standalone MonadBFT proof branch](https://github.com/2077-Research/monad-bft/tree/collision-handover)

## Performance comparisons

Performance comparisons between Collision and stock Monad are forthcoming.
