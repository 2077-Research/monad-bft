# Results

## Measurement conditions

The sweep uses four equal-weight LAN validators and four equal-weight WAN validators on one Intel Core i9-13900H workstation. All processes share logical CPUs 0–7 and communicate over real loopback sockets with zero injected delay. Both tiers start before the client waits for readiness. The validators use four source blocks per checkpoint.

The automatic stall timer stays enabled during startup and resets as the hard application head advances. The client waits for a verified primary receipt before requesting the cut, then submits a fresh signed input after verifying WAN authority.

## Timing results

Both intervals start when the driver initiates the whole-LAN cutoff. Takeover ends when the independent client verifies WAN authority. The recovery interval ends when the client verifies hard order of the fresh input. The [root README](../../../README.md) reports the median and full range at each stall window.

The sweep interleaves 12, 8, 4, 2 and 1 s windows for five attempts per window. [Per-trial outcomes, timestamps and binary digests](sweep.json)

## Measurements pending

Matched stock LAN, stock WAN and Collision performance comparisons are pending.

Retain each trial's timing file, client output, validator logs and package manifest. Keep a failed or premature cutoff in the record. Geographic trials need independent hosts and matched offered load. [Reproduce](../README.md#reproduce)
