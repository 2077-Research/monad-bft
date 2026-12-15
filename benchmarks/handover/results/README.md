# Results

## Measurement conditions

The handover fixture uses four equal-weight LAN validators and four equal-weight WAN validators on one host. The repair and failover profiles use four source blocks per checkpoint. The automatic stall window defaults to twelve seconds. Each WAN voter runs native C++ replay. The client verifies the transfer's receipt against the execution header certified by consensus.

## Timing results

| Endpoint | Result |
| --- | --- |
| Cut to client-verified WAN authority | Pending |
| Cut to client-verified execution of a fresh WAN transfer | Pending |
| Matched stock LAN, stock WAN and Collision performance | Pending |

Retain each trial's timing file, client output, validator logs and package manifest. Keep a failed or premature cutoff in the record. Geographic trials need independent hosts and matched offered load. [Reproduce](../README.md#reproduce)
