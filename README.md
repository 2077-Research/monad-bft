# Collision handover on MonadBFT

## LAN-to-WAN failover results

**25 of 25 loopback cutoffs produced a client-verified fresh WAN input.** With a one-second stall window, the median was **1.162 s** to verified takeover and **1.217 s** to verified order of the first recovery input.

![Median time and full trial ranges for verified WAN takeover and first verified recovery order across five stall windows.](handover.png)

| Stall window | Trials passed | Verified takeover, median (range) | First verified recovery order, median (range) |
| ---: | ---: | ---: | ---: |
| 1 s | 5/5 | 1.162 s (1.138 s–1.192 s) | 1.217 s (1.194 s–1.252 s) |
| 2 s | 5/5 | 2.162 s (2.085 s–2.244 s) | 2.211 s (2.139 s–2.296 s) |
| 4 s | 5/5 | 4.134 s (4.124 s–4.521 s) | 4.189 s (4.185 s–4.576 s) |
| 8 s | 5/5 | 8.173 s (8.134 s–8.221 s) | 8.237 s (8.193 s–8.275 s) |
| 12 s | 5/5 | 12.155 s (12.131 s–12.303 s) | 12.210 s (12.199 s–12.357 s) |

The standalone MonadBFT reference runs one validator per process with native RaptorCast and the native pacemaker. The LAN certifies the order of signed inputs and streams the original proposals. WAN validators retain the originals, verify the compact checkpoint against its exact predecessor, and order it through native consensus. On takeover, the WAN can order a fresh input on the recovered history.

Both intervals start at the whole-LAN cutoff. The sweep used four LAN validators, four WAN validators, four source blocks per checkpoint and an automatic stall timer. [Measurement conditions](benchmarks/handover/results/README.md) · [Per-trial evidence](benchmarks/handover/results/sweep.json)

## Evidence and reproduction

- [Reproduction instructions and demo profiles](benchmarks/handover/README.md#reproduce)
- [Results and measurement conditions](benchmarks/handover/results/README.md)
- [Full Monad execution branch](https://github.com/2077-Research/monad-bft/tree/collision-full)

## Performance comparisons

Performance comparisons between Collision and stock MonadBFT are forthcoming.
