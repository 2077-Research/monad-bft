# Results

## Measurement conditions

The handover fixture uses four equal-weight LAN validators and four equal-weight WAN validators on one host. The repair and failover profiles use four source blocks per checkpoint. The automatic stall window defaults to twelve seconds. Each WAN voter runs native C++ replay. The client verifies the transfer's receipt against the execution header certified by consensus.

## Timing results

These archived runs used native C++ replay on an Intel Core i9-13900H workstation with CPU affinity 0–7 and zero injected delay. Each interval starts when the driver cuts all four primary validators. The client sends a fresh transaction on the recovered history after it verifies WAN takeover.

| Stall window | Blocks per checkpoint | Offered transfers/s | Verified takeover | First verified order | First verified execution |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 s | 3 | 160 | 11.736 s | 12.927 s | 13.218 s |
| 12 s | 4 | 120 | 14.407 s | 15.917 s | 16.222 s |
| 12 s, earlier build | 4 | 120 | 13.941 s | 15.595 s | 15.600 s |

The first two rows share validator revision `4ea745d7` and execution revision `a44586a1`. The earlier 12 s run has a different validator binary. A separate 12 s setup attempt took over at genesis before the cut. [Per-trial timings, event timestamps and binary digests](archived-failover.json)

## Measurements pending

A repeated timing sweep of the current full-client build and matched stock LAN, stock WAN and Collision throughput comparisons are pending.

Retain each trial's timing file, client output, validator logs and package manifest. Keep a failed or premature cutoff in the record. Geographic trials need independent hosts and matched offered load. [Reproduce](../README.md#reproduce)
