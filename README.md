# SimLedger

Deterministic-Simulation-Tested (DST) Raft Double-Entry Ledger and Idempotency Engine written in pure Go 1.19 (standard library only, zero external dependencies).

SimLedger runs the exact same Raft consensus engine, CRC32C write-ahead log, durable idempotency state machine, and immutable double-entry ledger both over real local TCP sockets with fsynced disk storage and inside a single-threaded, 64-bit seed-driven deterministic simulator inspired by FoundationDB and TigerBeetle.

## Why SimLedger

Financial infrastructure bugs rarely surface in single-node unit tests. They hide in the intersection of asymmetric network partitions, leader failovers during client retries, power-loss torn WAL frames, stale split-brain reads, and dual-write drift between an internal ledger and an external payment processor.

SimLedger eliminates non-determinism from distributed testing by abstracting time, networking, and durable storage behind three narrow interfaces (`Clock`, `Network`, `Storage`). Every simulation run is completely reproducible from a single 64-bit seed, enabling thousands of adversarial cluster lifetimes to execute in seconds while verifying strict linearizability and double-entry accounting invariants at every tick.

## Architecture

```
                         +------------------------------------------+
                         |           simledger CLI / Tests          |
                         |  fuzz | ablation | bench | reproduce     |
                         +---------------------+--------------------+
                                               |
            +----------------------------------+----------------------------------+
            |                                                                     |
            v                                                                     v
+-------------------------------+                                   +-----------------------------+
|  Deterministic Simulator      |                                   |  Real Multi-Node Cluster    |
|  (internal/sim, internal/verify)                                  |  (internal/cluster)         |
|  - SimClock (logical + skew)  |                                   |  - RealClock (OS monotonic) |
|  - SimNetwork (partitions,    |                                   |  - TCPNetwork (127.0.0.1)   |
|    drops, dups, reorder)      |                                   |  - RealStorage (os.File +   |
|  - SimStorage (staged vs      |                                   |    real fsync)              |
|    durable + torn writes)     |                                   +--------------+--------------+
|  - Nemesis Fault Injector     |                                                  |
|  - Linearizability Verifier   |                                                  |
+---------------+---------------+                                                  |
                |                                                                  |
                +--------------------------------+---------------------------------+
                                                 |
                                                 v
                       +---------------------------------------------------+
                       |  Identical Consensus + Storage + Ledger Core      |
                       |                                                   |
                       |  1. internal/raft: Election, Log Replication,     |
                       |     Term Safety, ReadIndex, Snapshot Compaction   |
                       |  2. internal/wal:  Append-Only CRC32C Frames,     |
                       |     Group-Commit Batching, Torn-Tail Recovery     |
                       |  3. internal/ledger: Immutable Double-Entry       |
                       |     Journal, Two-Phase Holds (hold -> post/void), |
                       |     Durable Idempotency (CLAIMED ->               |
                       |     PENDING_EXTERNAL -> COMMITTED | FAILED),      |
                       |     Async Processor Reconciliation & Write-Repair |
                       +---------------------------------------------------+
```

### Core Components

- **`internal/sim`**: Narrow `Clock`, `Network`, `Storage`, and `File` interfaces, a deterministic 64-bit SplitMix64/xorshift64* PRNG, the `Nemesis` fault injector (asymmetric partitions, packet drops/duplication/reordering, clock skew, torn WAL writes, node crashes/restarts), and production `RealClock`, `RealStorage`, and length-prefixed `TCPNetwork` implementations.
- **`internal/wal`**: Append-only binary WAL framed with `[4B Magic "SLWA"][4B Length][4B CRC32C][Payload]`. Supports single-fsync batched group-commit (`AppendBatch`), atomic snapshot compaction (`Rewrite`), and automatic torn-tail truncation on crash recovery.
- **`internal/raft`**: Full Raft consensus state machine featuring randomized election timeouts, leader election no-op entry (Raft Section 8), fast conflict backtracking, Figure 2 `lastMatchedIndex` commit safety, Figure 8 current-term commit restriction, quorum `ReadIndex` linearizable reads, and `InstallSnapshot` log compaction.
- **`internal/ledger`**: Immutable double-entry accounting engine enforcing `SUM(debits) == SUM(credits)`, strict fund conservation (`SUM(balances) == initialTotalFunds`), and zero negative balances on non-overdraft accounts (including pending holds). Implements atomic two-phase transfers (`PENDING -> POSTED | VOIDED`), durable idempotency (`CLAIMED -> PENDING_EXTERNAL -> COMMITTED | FAILED`) persisted prior to external processor calls, and an async reconciliation checker (`Reconcile`) that detects processor-vs-ledger drift and drives write-repair.
- **`internal/verify`**: Real-time linearizability checker, continuous per-tick Raft/WAL/ledger invariant verifier, replica convergence validator, and a 5-bug injection ablation harness comparing naive unit tests against SimLedger DST.
- **`internal/cluster` & `cmd/simledger`**: Real multi-node local TCP + disk cluster runner and CLI (`fuzz`, `ablation`, `bench`, `reproduce`).

## Measured Highlights

All measurements were executed directly on Linux 6.12 (`x86_64`, 2 vCPU, Go 1.19.8). Full tables and methodology are in [BENCHMARKS.md](BENCHMARKS.md) and [POSTMORTEMS.md](POSTMORTEMS.md).

### 1. Deterministic Simulation Fuzzing (2,000 Seeds, Nemesis Profile)

| Metric | Measured Result |
| :--- | :--- |
| Seeds Executed | 2,000 (2,000 passed, 0 failed) |
| Wall-Clock Runtime | 4.267s (468.7 seeds/sec) |
| Committed Ledger Operations | 61,638 |
| Verified Linearizable Reads | 21,717 |
| Async Write-Repairs Executed | 18,444 |
| Injected Network Partitions | 5,965 |
| Injected Node Crashes | 5,327 |
| Torn WAL Bytes Recovered via CRC32C | 52,650 bytes |
| Raft Snapshots Taken | 3,726 |

### 2. Five-Bug Injection Ablation (Naive Unit Tests vs. SimLedger DST)

| Injected Distributed-Ledger Bug | Naive Unit Tests | SimLedger DST (200 seeds/bug) | First Repro Seed |
| :--- | :--- | :--- | :--- |
| `duplicate-debit-failover` | MISSED | CAUGHT (101/200 seeds) | `10001` |
| `torn-wal-frame` | MISSED | CAUGHT (153/200 seeds) | `10001` |
| `non-idempotent-replay` | MISSED | CAUGHT (22/200 seeds) | `10018` |
| `split-brain-stale-read` | MISSED | CAUGHT (53/200 seeds) | `10003` |
| `outbox-dual-write` | MISSED | CAUGHT (200/200 seeds) | `10001` |
| **Total Caught** | **0 / 5** | **5 / 5** | - |

### 3. Real Multi-Node Local TCP + Fsynced Disk Benchmarks

| Cluster | WAL Batch Size | Throughput (TPS) | p50 Latency | p99 Latency | p99.9 Latency | Leader Failover Recovery |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 3 nodes | 1 op/batch | 329.2 TPS | 3.26 ms | 4.42 ms | 4.43 ms | 137.62 ms |
| 3 nodes | 16 ops/batch | 4,331.7 TPS | 3.54 ms | 4.67 ms | 4.74 ms | 157.97 ms |
| 3 nodes | 32 ops/batch | 8,129.7 TPS | 3.70 ms | 4.87 ms | 4.88 ms | 153.44 ms |
| 3 nodes | 64 ops/batch | 15,707.5 TPS | 4.00 ms | 6.22 ms | 6.87 ms | 634.11 ms |
| 5 nodes | 32 ops/batch | 7,836.3 TPS | 3.96 ms | 5.70 ms | 5.91 ms | 143.37 ms |

## Quick Start

```bash
# Run full test suite with Go race detector (includes 2,000 deterministic seeds and 5-bug ablation)
go test -v -race ./...

# Build the CLI
go build -o simledger ./cmd/simledger

# Run 2,000 deterministic Nemesis simulation seeds
./simledger fuzz --seeds 2000 --fault-profile nemesis

# Run the 5-bug ablation comparison (naive unit tests vs. SimLedger DST)
./simledger ablation --seeds 200

# Run a real 3-node local TCP + fsynced disk benchmark
./simledger bench --nodes 3 --ops 6000 --batch 32

# Reproduce a specific 64-bit seed and fault timeline
./simledger reproduce --seed 10003 --bug split-brain-stale-read
```

## Documentation

- [BENCHMARKS.md](BENCHMARKS.md): Detailed multi-node TCP/disk benchmark methodology, group-commit scaling analysis, failover breakdown, and fuzzer throughput.
- [POSTMORTEMS.md](POSTMORTEMS.md): Engineering postmortems with exact 64-bit reproducing seeds for real consensus bugs caught during development and the five classic distributed-ledger failure modes.

## License

MIT License (2026) - Eljo Mustafaj. See [LICENSE](LICENSE).
