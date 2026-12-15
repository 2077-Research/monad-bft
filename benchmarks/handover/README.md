# Full Monad handover

This fixture runs the native Monad validator and C++ EVM. Each WAN voter maintains a separate execution database for replaying the certified LAN stream. The client independently verifies native consensus proofs and successful execution. See the [results and measurement conditions](results/README.md).

## Reproduce

Use an x86-64 Linux host with io_uring, 2,048 free two-MiB huge pages, Python 3.11 or later, and the [pinned Rust toolchain](../../rust-toolchain.toml). Use the compiler, CMake and CPU settings for the pinned execution source.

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
TRIEDB_TARGET=triedb_driver cargo build --locked --release -p monad-node
cargo build --locked --release -p monad-checkpoint --example observer --example register_recovery
```

Use stock runtime artifacts at consensus revision `7383ba5a` and execution revision `833104bc`. The runtime also supplies the devnet setup, submission, and receipt tools. The Collision runtime supplies the C++ daemon at `83bdc8f5`, its loader, and its shared libraries. The [bundle script](bundle.py) lists the required files and checks the embedded revisions. The existing research-workspace kits are `benchmarks/build/full-monad-package-72a300ab/native` and `benchmarks/build/full-monad-package-72a300ab/collision`.

```sh
work=$(mktemp -d)
python3 benchmarks/handover/bundle.py "$work/package" \
  --native-runtime "$native_runtime" --collision-runtime "$collision_runtime"
python3 "$work/package/loopback.py" "$work/native"
python3 "$work/package/loopback.py" "$work/one-block" --batch 1
python3 "$work/package/loopback.py" "$work/repair" --batch 4 --stream
python3 "$work/package/loopback.py" "$work/cut" --batch 4 --cut
```

Run the cases serially because they use fixed loopback ports. Each case creates fresh rosters, ledgers and execution state. The package manifest records the source revisions and binary SHA-256 digests.

To measure a median and range on the current full-client build, run five cutoffs with the 12 s stall window.

```sh
taskset -c 0-7 python3 "$work/package/sweep.py" "$work/sweep" --stall-ms 12000 --trials 5
```

The sweep retains each attempt and writes `sweep.json`. The archived load-driven runs used their own workload and recorded build revisions. [Archived trial details](results/README.md#timing-results)

## Demo profiles and client receipts

The repair profile holds back the second original at one voter and checks that the voter repairs it before signing. The cut profile gives the client a hard-verified transfer, submits another input, and stops the whole LAN. After the client verifies WAN authority, it submits a fresh signed send. Add `--restart-voter` to check that one WAN voter can resume on its existing ledger. The automatic stall timer defaults to twelve seconds. Use `--stall-ms` to set another window. The timer runs from startup, so a takeover before the driver cuts the LAN is a failed cutoff trial.

The client checks adjacent QCs, the certified delayed execution header, the receipt trie and transaction success. A successful cut writes `timing.json` and the client and validator logs. Both reported durations start at the cutoff and end at the corresponding receipt observed on the driver’s monotonic clock.
