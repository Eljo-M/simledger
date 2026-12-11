# SimLedger Benchmarks and Verification Metrics

Every number in this document was measured directly by executing SimLedger's test suite and CLI on the target Linux environment with zero synthetic estimates or mocked disk syncs.

## Test Environment

- **OS / Kernel**: Linux 6.12.105+ (`x86_64`)
- **CPU**: 2 vCPU (`nproc = 2`)
- **Go Toolchain**: `go1.19.8 linux/amd64`
- **Dependencies**: Go 1.19 standard library only (`0` external modules)

## 1. Real Multi-Node Local TCP + Fsynced Disk Benchmark

Each benchmark launches real Raft replicas in independent goroutines communicating over loopback TCP sockets (`127.0.0.1` ephemeral ports with 12-byte length-prefixed framing) and persisting every Raft hard-state update and log batch to local disk via `os.File.Sync()` (`fsync`).

After committing all ledger transfer operations and verifying double-entry invariants across live replicas, the benchmark abruptly kills the active Raft leader (`KillNode`) and measures wall-clock time until a new leader is elected by quorum and commits a post-failover ledger transfer.

### Measured Results

| Cluster Size | WAL Group-Commit Batch | Committed Ops | Elapsed | Throughput (TPS) | Speedup vs. Batch=1 | p50 Latency | p99 Latency | p99.9 Latency | Leader Failover Recovery |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 3 nodes | 1 op/batch | 500 | 1.519s | 329.2 TPS | 1.0x | 3.26 ms | 4.42 ms | 4.43 ms | 137.62 ms |
| 3 nodes | 16 ops/batch | 4,000 | 923ms | 4,331.7 TPS | 13.2x | 3.54 ms | 4.67 ms | 4.74 ms | 157.97 ms |
| 3 nodes | 32 ops/batch | 6,000 | 738ms | 8,129.7 TPS | 24.7x | 3.70 ms | 4.87 ms | 4.88 ms | 153.44 ms |
| 3 nodes | 64 ops/batch | 8,000 | 509ms | 15,707.5 TPS | 47.7x | 4.00 ms | 6.22 ms | 6.87 ms | 634.11 ms |
| 5 nodes | 32 ops/batch | 4,000 | 510ms | 7,836.3 TPS | 23.8x | 3.96 ms | 5.70 ms | 5.91 ms | 143.37 ms |

### Analysis

- **WAL Group-Commit Amortization**: With `batch=1`, every single ledger transfer pays a full leader `fsync` plus follower TCP RTT and follower `fsync`, capping throughput at `329.2 TPS` (`3.26 ms` p50). Increasing WAL group-commit batching to `64 ops/batch` amortizes the fixed `fsync` and network round-trip cost across 64 double-entry transfers, reaching `15,707.5 TPS` (a **47.7x** throughput increase) while adding only `0.74 ms` to p50 batch commit latency (`3.26 ms` to `4.00 ms`).
- **3-Node vs. 5-Node Quorum Overhead**: Expanding from a 3-node cluster (quorum = 2) to a 5-node cluster (quorum = 3) at `batch=32` reduces throughput by only `3.6%` (`8,129.7 TPS` to `7,836.3 TPS`) and increases p50 latency by `0.26 ms` (`3.70 ms` to `3.96 ms`), because `AppendEntries` replication runs concurrently across peers.
- **Leader Crash / Failover Recovery**: With election timeouts configured in `[120 ms, 240 ms]` and heartbeat interval `25 ms`, single-round leader failover and post-failover write commit completed in `137.62 ms` to `157.97 ms` across 4 of 5 runs. In the `batch=64` run, two followers timed out simultaneously and split the first election round before converging on round 2 in `634.11 ms`.

## 2. Deterministic Simulation Fuzzer Throughput

Command:
```bash
./simledger fuzz --seeds 2000 --fault-profile nemesis
```

| Metric | Measured Value |
| :--- | :--- |
| Fault Profile | `nemesis` (6% drop, 4% dup, 10% reorder, 2.5% partition/tick, 60% asymmetric, 1.8% crash/tick, 55% torn WAL write, +/-60 ms clock skew) |
| Total Seeds | 2,000 |
| Pass / Fail | 2,000 / 0 |
| Wall-Clock Duration | 4.267s |
| Simulation Throughput | 468.7 seeds/sec |
| Committed Ledger Operations | 61,638 |
| Verified Linearizable Reads | 21,717 |
| Async Write-Repairs Executed | 18,444 |
| Network Partitions Injected | 5,965 |
| Sudden Node Crashes Injected | 5,327 |
| Torn WAL Tail Bytes Recovered | 52,650 bytes |
| Raft Snapshots Taken | 3,726 |

## 3. Five-Bug Injection Ablation Benchmark

Command:
```bash
./simledger ablation --seeds 200
```

Elapsed time for 1,000 adversarial simulation runs (200 seeds x 5 injected bugs): **3.028s** (`330.3 seeds/sec`).

| Injected Bug | Naive Unit Tests | SimLedger DST | Failing Seeds | Detection Rate | First Reproducing Seed |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `duplicate-debit-failover` | MISSED | CAUGHT | 101 / 200 | 50.5% | `10001` |
| `torn-wal-frame` | MISSED | CAUGHT | 153 / 200 | 76.5% | `10001` |
| `non-idempotent-replay` | MISSED | CAUGHT | 22 / 200 | 11.0% | `10018` |
| `split-brain-stale-read` | MISSED | CAUGHT | 53 / 200 | 26.5% | `10003` |
| `outbox-dual-write` | MISSED | CAUGHT | 200 / 200 | 100.0% | `10001` |
| **Overall** | **0 / 5 (0%)** | **5 / 5 (100%)** | **529 / 1,000** | **5 / 5 bugs** | - |

## 4. Race Detector Verification

Running the entire package test suite under Go's `-race` detector (`go test -count=1 -v -race ./...`, including 2,000 concurrent deterministic simulation seeds, the 5-bug ablation suite, and the real 3-node TCP+disk failover test) completed with **0 data races** and **100% pass rate** in `51.3s`.
