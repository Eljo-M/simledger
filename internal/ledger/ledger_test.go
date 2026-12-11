package ledger

import (
	"testing"

	"github.com/Eljo-M/simledger/internal/sim"
)

func applyCmd(t *testing.T, eng *Engine, idx, term uint64, cmd Command) CommandResult {
	t.Helper()
	b, err := EncodeCommand(cmd)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	raw := eng.Apply(idx, term, b)
	res, err := DecodeResult(raw)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	return res
}

func TestTwoPhaseHoldPostVoidAndOverdraftGuard(t *testing.T) {
	eng := NewEngine(BugFlags{})
	applyCmd(t, eng, 1, 1, Command{Op: OpCreateAccount, AccountID: "alice", InitialBalance: 1000})
	applyCmd(t, eng, 2, 1, Command{Op: OpCreateAccount, AccountID: "bob", InitialBalance: 200})

	// Place a 700 hold.
	r1 := applyCmd(t, eng, 3, 1, Command{Op: OpHold, TransferID: "h1", FromAccount: "alice", ToAccount: "bob", Amount: 700})
	if !r1.OK {
		t.Fatalf("expected hold to succeed: %+v", r1)
	}

	// Second 400 hold must fail (available = 300 < 400).
	r2 := applyCmd(t, eng, 4, 1, Command{Op: OpHold, TransferID: "h2", FromAccount: "alice", ToAccount: "bob", Amount: 400})
	if r2.OK {
		t.Fatal("expected overdraft hold to fail")
	}

	// Post h1.
	r3 := applyCmd(t, eng, 5, 1, Command{Op: OpPost, TransferID: "h1"})
	if !r3.OK || r3.FromBalance != 300 || r3.ToBalance != 900 {
		t.Fatalf("unexpected post result: %+v", r3)
	}

	// Place and void h3.
	r4 := applyCmd(t, eng, 6, 1, Command{Op: OpHold, TransferID: "h3", FromAccount: "alice", ToAccount: "bob", Amount: 250})
	if !r4.OK {
		t.Fatalf("hold h3 failed: %+v", r4)
	}
	r5 := applyCmd(t, eng, 7, 1, Command{Op: OpVoid, TransferID: "h3"})
	if !r5.OK {
		t.Fatalf("void h3 failed: %+v", r5)
	}
	alice, _ := eng.AccountBalance("alice")
	if alice.Balance != 300 || alice.PendingDebit != 0 {
		t.Fatalf("unexpected alice account state: %+v", alice)
	}
	if err := eng.CheckInvariants(); err != nil {
		t.Fatalf("invariant check failed: %v", err)
	}
}

func TestIdempotencyLifecycleRetryAndReconcileWriteRepair(t *testing.T) {
	eng := NewEngine(BugFlags{})
	proc := NewExternalProcessor(sim.NewRand(11), 0.0, 1.0) // Always times out after settling

	applyCmd(t, eng, 1, 1, Command{Op: OpCreateAccount, AccountID: "buyer", InitialBalance: 5000})
	applyCmd(t, eng, 2, 1, Command{Op: OpCreateAccount, AccountID: "merchant", InitialBalance: 0})

	key := "pay-001"
	hash := RequestFingerprint("buyer", "merchant", 1500)

	// Step 1: Claim.
	c1 := applyCmd(t, eng, 3, 1, Command{
		Op: OpIdempClaim, IdempotencyKey: key, RequestHash: hash,
		FromAccount: "buyer", ToAccount: "merchant", Amount: 1500,
	})
	if !c1.OK || c1.State != IdempClaimed {
		t.Fatalf("claim failed: %+v", c1)
	}

	// Safe client retry with same key + hash returns idempotent CLAIMED.
	cRetry := applyCmd(t, eng, 4, 1, Command{
		Op: OpIdempClaim, IdempotencyKey: key, RequestHash: hash,
		FromAccount: "buyer", ToAccount: "merchant", Amount: 1500,
	})
	if !cRetry.OK || !cRetry.Idempotent {
		t.Fatalf("expected idempotent retry: %+v", cRetry)
	}

	// Conflicting payload reuse must fail.
	cConflict := applyCmd(t, eng, 5, 1, Command{
		Op: OpIdempClaim, IdempotencyKey: key, RequestHash: RequestFingerprint("buyer", "merchant", 9999),
		FromAccount: "buyer", ToAccount: "merchant", Amount: 9999,
	})
	if cConflict.OK {
		t.Fatal("expected conflicting idempotency key reuse to fail")
	}

	// Step 2: Persist PENDING_EXTERNAL before calling processor.
	p1 := applyCmd(t, eng, 6, 1, Command{Op: OpIdempMarkPendingExt, IdempotencyKey: key})
	if !p1.OK || p1.State != IdempPendingExternal {
		t.Fatalf("mark pending external failed: %+v", p1)
	}

	// Step 3: External call times out ambiguously (settled on processor).
	_, timedOut := proc.Charge(key, 1500)
	if !timedOut {
		t.Fatal("expected simulated ambiguous timeout")
	}

	// Step 4: Async reconciliation detects repairable drift and produces write-repair cmd.
	drifts := Reconcile(eng, proc)
	if len(drifts) != 1 || !drifts[0].Repairable || drifts[0].RepairCmd == nil {
		t.Fatalf("expected 1 repairable drift, got %+v", drifts)
	}

	// Apply write-repair command.
	repRes := applyCmd(t, eng, 7, 2, *drifts[0].RepairCmd)
	if !repRes.OK || repRes.State != IdempCommitted {
		t.Fatalf("write-repair failed: %+v", repRes)
	}

	// Reconciliation is now clean.
	if after := Reconcile(eng, proc); len(after) != 0 {
		t.Fatalf("expected zero drift after write-repair, got %+v", after)
	}
	if err := eng.CheckInvariants(); err != nil {
		t.Fatalf("invariants failed: %v", err)
	}
}
