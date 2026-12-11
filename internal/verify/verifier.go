package verify

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/Eljo-M/simledger/internal/ledger"
	"github.com/Eljo-M/simledger/internal/raft"
)

// HistoryOp records a single client write or linearizable read for real-time
// linearizability verification.
type HistoryOp struct {
	OpID            int
	Kind            string // "WRITE" or "READ"
	AccountID       string
	InvokeTick      int
	ReturnTick      int
	AppliedIndex    uint64
	ObservedBalance int64
	LeaderID        int
	Term            uint64
}

// CheckLinearizability verifies real-time visibility and monotonic read
// consistency across the recorded simulation history.
func CheckLinearizability(ops []HistoryOp) error {
	var writes []HistoryOp
	var reads []HistoryOp
	for _, op := range ops {
		if op.Kind == "WRITE" {
			writes = append(writes, op)
		} else if op.Kind == "READ" {
			reads = append(reads, op)
		}
	}

	// Rule 1: Any linearizable read invoked strictly after a write completed
	// must observe a state at least as fresh as that write's Raft index.
	for _, r := range reads {
		for _, w := range writes {
			if w.ReturnTick < r.InvokeTick && r.AppliedIndex < w.AppliedIndex {
				return fmt.Errorf(
					"linearizability violation (stale read): read op=%d on node=%d (term=%d) invoked at tick %d observed applied_index=%d < completed write op=%d applied_index=%d (returned tick %d)",
					r.OpID, r.LeaderID, r.Term, r.InvokeTick, r.AppliedIndex, w.OpID, w.AppliedIndex, w.ReturnTick,
				)
			}
		}
	}

	// Rule 2: Consecutive non-overlapping linearizable reads must be monotonic.
	for i := 0; i < len(reads); i++ {
		for j := 0; j < len(reads); j++ {
			if reads[i].ReturnTick < reads[j].InvokeTick && reads[j].AppliedIndex < reads[i].AppliedIndex {
				return fmt.Errorf(
					"linearizability violation (non-monotonic read): read op=%d (applied=%d) returned before read op=%d (applied=%d) started",
					reads[i].OpID, reads[i].AppliedIndex, reads[j].OpID, reads[j].AppliedIndex,
				)
			}
		}
	}
	return nil
}

// CheckStepInvariants runs continuous per-tick safety checks while faults are active.
func CheckStepInvariants(
	nodes map[int]*raft.Node,
	engines map[int]*ledger.Engine,
	crashed map[int]bool,
	leadersPerTerm map[uint64]map[int]bool,
) error {
	// 1. Raft Election Safety: at most one leader per term.
	for term, leaders := range leadersPerTerm {
		if len(leaders) > 1 {
			return fmt.Errorf("raft election safety violated in term %d: %d distinct leaders", term, len(leaders))
		}
	}

	// 2. WAL integrity and ledger invariants on every live node (sorted for deterministic errors).
	var liveIDs []int
	for id, n := range nodes {
		if crashed[id] || n == nil {
			continue
		}
		liveIDs = append(liveIDs, id)
	}
	sort.Ints(liveIDs)
	for _, id := range liveIDs {
		n := nodes[id]
		if n.CorruptWALRecords > 0 {
			return fmt.Errorf("wal integrity violated on node %d: %d corrupt frames decoded without CRC rejection", id, n.CorruptWALRecords)
		}
		if err := engines[id].CheckInvariants(); err != nil {
			return fmt.Errorf("ledger invariant violated on node %d: %w", id, err)
		}
	}

	// 3. Raft Log Matching / State Machine Safety across committed entries.
	for i := 0; i < len(liveIDs); i++ {
		nA := nodes[liveIDs[i]]
		for j := i + 1; j < len(liveIDs); j++ {
			nB := nodes[liveIDs[j]]
			minCommit := nA.CommitIndex()
			if nB.CommitIndex() < minCommit {
				minCommit = nB.CommitIndex()
			}
			for idx := uint64(1); idx <= minCommit; idx++ {
				eA, okA := nA.LogEntryAt(idx)
				eB, okB := nB.LogEntryAt(idx)
				if okA && okB {
					if eA.Term != eB.Term || !bytes.Equal(eA.Command, eB.Command) {
						return fmt.Errorf("raft log matching violated at index %d between node %d (term %d) and node %d (term %d)",
							idx, liveIDs[i], eA.Term, liveIDs[j], eB.Term)
					}
				}
			}
		}
	}
	return nil
}

// CheckFinalConvergence verifies that after partitions heal and crashed nodes
// restart, all replicas converge to identical account balances and zero
// unresolved processor-vs-ledger drift.
func CheckFinalConvergence(
	nodes map[int]*raft.Node,
	engines map[int]*ledger.Engine,
	proc *ledger.ExternalProcessor,
) error {
	ids := make([]int, 0, len(nodes))
	for id := range nodes {
		ids = append(ids, id)
	}
	sort.Ints(ids)

	var refID int
	var refAccts []ledger.Account
	for _, id := range ids {
		n := nodes[id]
		if n == nil {
			continue
		}
		if err := engines[id].CheckInvariants(); err != nil {
			return fmt.Errorf("final invariant check failed on node %d: %w", id, err)
		}
		accts := engines[id].AccountsSnapshot()
		if refID == 0 {
			refID = id
			refAccts = accts
			continue
		}
		if len(accts) != len(refAccts) {
			return fmt.Errorf("replica divergence: node %d has %d accounts, node %d has %d", id, len(accts), refID, len(refAccts))
		}
		for i := range accts {
			if accts[i] != refAccts[i] {
				return fmt.Errorf("replica divergence on account %s: node %d=%+v vs node %d=%+v",
					accts[i].ID, id, accts[i], refID, refAccts[i])
			}
		}
	}

	if refID != 0 && proc != nil {
		drifts := ledger.Reconcile(engines[refID], proc)
		if len(drifts) > 0 {
			return fmt.Errorf("processor-vs-ledger drift detected (%d items): key=%s reason=%s",
				len(drifts), drifts[0].IdempotencyKey, drifts[0].Reason)
		}
	}
	return nil
}
