# MonadBFT handover

This fixture exercises Collision on the standalone MonadBFT reference. It uses separate processes, real TCP and UDP sockets, the native pacemaker, and a separate proof client. The bundled workload measures the order of signed inputs. See the [results and measurement conditions](results/README.md).

## Reproduce

Use x86-64 Linux, Python 3.11 or later, and the [pinned Rust toolchain](../../rust-toolchain.toml). The build links the native execution libraries. Use the compiler, CMake and CPU settings for the pinned execution source. The reference run uses an in-memory ledger.

The execution submodule pin is part of this branch. The bundled commits can hydrate a fresh checkout of the upstream execution repository. Run these commands from the branch root if the submodule checkout is empty.

```sh
git clone --no-checkout https://github.com/category-labs/monad.git monad-execution
git -C monad-execution fetch "$PWD/benchmarks/handover/execution.bundle" HEAD
git -C monad-execution checkout --detach FETCH_HEAD
git -C monad-execution submodule update --init --recursive
test "$(git -C monad-execution rev-parse HEAD)" = "$(git rev-parse HEAD:monad-execution)"
```

Build the validator and its independent tools from the same branch revision.

```sh
TRIEDB_TARGET=triedb_driver cargo build --locked --release -p monad-node --features consensus-reference
cargo build --locked --release -p monad-checkpoint --example observer --example register_recovery
```

Use a stock runtime directory with the standalone reference binary at `7383ba5a`, the key and name-record tools, and their loader and shared libraries. Use the Collision C++ runtime directory built at `a44586a1`. It supplies the loader and shared libraries, and its `monad --help` banner identifies the execution build. Both directories use the layout in the [bundle script](bundle.py). The existing research-workspace kits are `benchmarks/build/full-monad-package-72a300ab/native` and `benchmarks/build/monad-stream-release/collision`.

```sh
work=$(mktemp -d)
python3 benchmarks/handover/bundle.py "$work/package" \
  --native-runtime "$native_runtime" --collision-runtime "$collision_runtime"
python3 "$work/package/loopback.py" "$work/native" --reference
python3 "$work/package/loopback.py" "$work/one-block" --reference --batch 1
python3 "$work/package/loopback.py" "$work/repair" --reference --batch 4 --stream
python3 "$work/package/loopback.py" "$work/cut" --reference --batch 4 --cut
```

Run the cases serially because they use fixed loopback ports. Each case creates fresh rosters and ledgers. The package manifest records the source revisions and binary SHA-256 digests.

Run five cutoffs at each stall window to reproduce the timing summary.

```sh
taskset -c 0-7 python3 "$work/package/sweep.py" "$work/sweep" --reference
```

The sweep cycles through 12, 8, 4, 2 and 1 s, retains each attempt and writes `sweep.json` with the median and range of successful runs.

## Demo profiles and client receipts

The repair profile holds back the second original at one voter. It requires that voter to decline the checkpoint, recover the original and sign only after custody. The cut profile stops the whole LAN and submits a fresh input after the client verifies WAN authority. It uses a twelve-second automatic stall timer. You can set another window with `--stall-ms`. The timer runs from startup, so a takeover before the driver cuts the LAN is a failed cutoff trial.

The client verifies native adjacent quorum certificates, source ancestry and input inclusion. Its first recovery receipt proves hard order. A successful cut writes `timing.json` and the client and validator logs. Both reported durations start at the cutoff and end at the corresponding receipt observed on the driver’s monotonic clock.
