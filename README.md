# Collision on Monad

## LAN-to-WAN failover results

Collision checkpoints native Monad blocks. WAN validators receive the original proposals through RaptorCast and replay the source chain with the C++ executor. The independent client checks ordered inclusion, the certified execution header, the receipt trie, and transfer success. After takeover, native Monad execution handles new WAN transactions on the recovered state.

| Measurement | Result |
| --- | --- |
| Client-verified WAN takeover after a whole-LAN cut | Pending |
| First client-verified recovery execution | Pending |

## Evidence and reproduction

- [Reproduction instructions and demo profiles](benchmarks/handover/README.md#reproduce)
- [Results and measurement conditions](benchmarks/handover/results/README.md)
- [Standalone MonadBFT proof branch](https://github.com/2077-Research/monad-bft/tree/collision-handover)

## Performance comparisons

Performance comparisons between Collision and stock Monad are forthcoming.
