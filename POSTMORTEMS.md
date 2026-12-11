# SimLedger Engineering Postmortems

This document records two categories of distributed systems failures caught by SimLedger's deterministic simulation engine:

1. **Part I**: Three real Raft consensus and liveness bugs caught in SimLedger's own initial implementation during its first 2,000-seed Nemesis fuzzer runs, along with exact root causes and fixes.
2. **Part II**: Reproducible postmortems with exact 64-bit seeds for the five classic distributed-ledger bugs in the ablation suite (`simledger ablation`).

---

## Part I: Real Consensus Bugs Caught During Development

### Postmortem 1: Stale Linearizable Read After Leader Crash-Restart (Missing Election No-Op)

- **Triggering Seed (pre-fix)**: `seed=7` (`nemesis` profile)
- **Observed Violation**:
  `linearizability violation (stale read): read op=13 on node=2 (term=9) invoked at tick 171 observed applied_index=0 < completed write op=2 applied_index=5 (returned tick 24)`
- **Root Cause**:
  In Raft, `commitIndex` is volatile state and resets to `0` upon node restart (when no snapshot has been persisted yet). When Node 2 crashed, recovered its WAL entries `1..5` from disk with `commitIndex=0`, and subsequently won an election in Term 9, it immediately accepted a `RequestLinearizableRead()` before committing any entry in Term 9. Because `readRequest.commitIndex` captured `0`, the quorum heartbeat confirmed a `ReadIndex` at `applied_index=0`, returning stale pre-write account balances.
- **Fix (`internal/raft/node.go`)**:
  Implemented the Raft Section 8 leader-read rule: `becomeLeader()` now appends a no-op log entry (`Command: nil`) in `CurrentTerm`, and `RequestLinearizableRead()` rejects reads with `ErrNotLeader` until `termAt(commitIndex) == currentTerm`.

### Postmortem 2: Raft Log Matching Violation via Unmatched Trailing Entries

- **Triggering Seed (pre-fix)**: `seed=1740` (`nemesis` profile)
- **Observed Violation**:
  `raft log matching violated at index 15 between node 1 (term 6) and node 2 (term 4)`
- **Root Cause**:
  In `handleAppendEntries`, the follower updated `commitIndex = min(msg.LeaderCommit, n.lastLogIndex())` and returned `resp.MatchIndex = n.lastLogIndex()`. When a partitioned follower retained uncommitted trailing entries from an earlier term beyond `msg.PrevLogIndex + len(msg.Entries)` and received an empty heartbeat (`len(msg.Entries) == 0`) with a high `LeaderCommit`, using `n.lastLogIndex()` prematurely committed those stale unmatched entries and falsely reported them as matched to the leader.
- **Fix (`internal/raft/node.go`)**:
  Enforced Raft Figure 2 Receiver Rule 5 strictly: computed `lastMatchedIndex := msg.PrevLogIndex + uint64(len(msg.Entries))`, bounded `commitIndex` by `min(msg.LeaderCommit, lastMatchedIndex)`, and reported `resp.MatchIndex = lastMatchedIndex`.

### Postmortem 3: InstallSnapshot Livelock on Saturated `matchIndex`

- **Triggering Seeds (pre-fix)**: `seed=207`, `seed=332`, `seed=1099` (`nemesis` profile)
- **Observed Violation**:
  `replica divergence on account acct-0: node 3={ID:acct-0 Balance:103228 PendingDebit:3539 PendingCredit:4123} vs node 1={ID:acct-0 Balance:105955 PendingDebit:0 PendingCredit:0}`
- **Root Cause**:
  `handleInstallSnapshotResp` only updated `n.nextIndex[peer] = msg.MatchIndex + 1` inside the guard `if msg.MatchIndex > n.matchIndex[peer]`. When a peer's `nextIndex` backed up to `<= snapshot.LastIncludedIndex` while `matchIndex` was already `>= snapshot.LastIncludedIndex`, `msg.MatchIndex > n.matchIndex[peer]` evaluated to `false`, leaving `nextIndex[peer]` stuck at `snapshot.LastIncludedIndex` forever in an infinite `InstallSnapshot` retry loop.
- **Fix (`internal/raft/node.go`)**:
  Decoupled `nextIndex` advancement from `matchIndex` monotonicity in both `handleInstallSnapshotResp` and `handleAppendEntriesResp`: whenever `msg.MatchIndex + 1 > n.nextIndex[peer]`, `nextIndex[peer]` advances unconditionally.

After applying these three fixes, all **2,000 / 2,000** Nemesis seeds pass with zero safety or convergence violations.

---

## Part II: Reproducible Postmortems for Five Classic Distributed-Ledger Bugs

Each failure below passes naive single-node happy-path unit tests (`0/5` caught) and is deterministically reproduced in milliseconds via `simledger reproduce`.

### 1. Duplicate Debit on Failover Retry (`duplicate-debit-failover`)

- **Reproduce**: `./simledger reproduce --seed 10001 --bug duplicate-debit-failover`
- **Fault Sequence**:
  - `tick=32 (330ms)`: `ISOLATE_NODE` isolated node 1 from cluster
  - `tick=33 (340ms)`: `CRASH_NODE` crashed node 3
  - `tick=47 (480ms)`: `RESTART_NODE` restarted node 3
  - `tick=92 (930ms)`: `ISOLATE_NODE` isolated node 1, triggering leader election in a new Raft term
- **Detected Violation**:
  `ledger invariant violated on node 3: idempotency violation: key "idemp-1-001" debited 2 times`
- **Why Naive Unit Tests Miss It**: Single-node tests execute retries within a single term (`term=1`), where in-memory or term-scoped dedup caches hide the bug. SimLedger forces leader failover across terms while clients retry in-flight keys.

### 2. Unchecked Torn WAL Frame (`torn-wal-frame`)

- **Reproduce**: `./simledger reproduce --seed 10001 --bug torn-wal-frame`
- **Fault Sequence**:
  - `tick=137 (1380ms)`: `CRASH_NODE` crashed node 2 (`torn_write_prob=0.55`), leaving a partial frame at the WAL tail
  - `tick=171 (1720ms)`: `RESTART_NODE` restarted node 2 and replayed `raft.wal` without CRC32C validation
- **Detected Violation**:
  `wal integrity violated on node 2: 1 corrupt frames decoded without CRC rejection`
- **Why Naive Unit Tests Miss It**: Standard unit tests cleanly close files and never simulate power loss mid-write between `write()` and `fsync()`.

### 3. Non-Idempotent Log Replay on Crash Recovery (`non-idempotent-replay`)

- **Reproduce**: `./simledger reproduce --seed 10018 --bug non-idempotent-replay`
- **Fault Sequence**:
  - `tick=179 (1800ms)`: `CRASH_NODE` crashed node 3
  - `tick=198 (1990ms)`: `CRASH_NODE` crashed node 1 after committing transfer `tx-18-036`
  - `tick=218 (2190ms)`: `RESTART_NODE` restarted node 1, replaying committed log entries without an idempotent `lastAppliedIndex` guard
- **Detected Violation**:
  `ledger invariant violated on node 1: idempotency violation: key "tx-18-036" debited 2 times`
- **Why Naive Unit Tests Miss It**: Happy-path tests do not crash and restart state machines mid-workload after log compaction or partial replay.

### 4. Split-Brain Stale Read (`split-brain-stale-read`)

- **Reproduce**: `./simledger reproduce --seed 10003 --bug split-brain-stale-read`
- **Fault Sequence**:
  - `tick=124 (1250ms)`: `ISOLATE_NODE` isolated node 1; majority elected a new leader and committed write `op=22` (`applied_index=21`, returned at `tick=122`)
  - `tick=173 (1740ms)`: `ASYMMETRIC_PARTITION` targeted node 1 while deposed leader node 2 still believed it held leadership in term 6
  - `tick=180`: Client issued linearizable read `op=36` to node 2 without quorum `ReadIndex` confirmation
- **Detected Violation**:
  `linearizability violation (stale read): read op=36 on node=2 (term=6) invoked at tick 180 observed applied_index=20 < completed write op=22 applied_index=21 (returned tick 122)`
- **Why Naive Unit Tests Miss It**: Without asymmetric partitions and concurrent leader terms, local leader reads appear linearizable.

### 5. Outbox Dual-Write Mismatch (`outbox-dual-write`)

- **Reproduce**: `./simledger reproduce --seed 10001 --bug outbox-dual-write`
- **Fault Sequence**:
  - Client invoked `ExternalProcessor.Charge` for `idemp-1-003` before durably committing `CLAIMED -> PENDING_EXTERNAL` in Raft
  - Subsequent partition/crash prevented the ledger write from ever committing while the external processor settled the charge
- **Detected Violation**:
  `processor-vs-ledger drift detected (3 items): key=idemp-1-003 reason=processor settled/recorded charge with no ledger idempotency record (outbox dual-write mismatch)`
- **Why Naive Unit Tests Miss It**: Without an external processor model and async reconciliation verifier running across crashes, dual-write gaps go completely unnoticed.
