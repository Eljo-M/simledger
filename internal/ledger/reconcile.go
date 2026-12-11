package ledger

import (
	"fmt"
	"sort"
	"sync"

	"github.com/Eljo-M/simledger/internal/sim"
)

// ExternalChargeStatus represents the authoritative state at an external payment
// processor (e.g., card network or ACH gateway).
type ExternalChargeStatus string

const (
	ExtUnknown  ExternalChargeStatus = "UNKNOWN"
	ExtSettled  ExternalChargeStatus = "SETTLED"
	ExtDeclined ExternalChargeStatus = "DECLINED"
)

// ExternalCharge is the processor's authoritative record for an idempotency key.
type ExternalCharge struct {
	IdempotencyKey string
	ExternalRef    string
	Amount         int64
	Status         ExternalChargeStatus
}

// ExternalProcessor deterministically simulates an external payment processor
// that honors idempotency keys and can inject ambiguous network timeouts (where
// the processor settled the charge even though the caller timed out).
type ExternalProcessor struct {
	mu          sync.Mutex
	rng         *sim.Rand
	declineProb float64
	timeoutProb float64
	seq         uint64
	records     map[string]ExternalCharge
}

// NewExternalProcessor creates a deterministic simulated payment processor.
func NewExternalProcessor(rng *sim.Rand, declineProb, timeoutProb float64) *ExternalProcessor {
	return &ExternalProcessor{
		rng:         rng,
		declineProb: declineProb,
		timeoutProb: timeoutProb,
		records:     make(map[string]ExternalCharge),
	}
}

// Charge executes an idempotent charge. Returns (charge, timedOut).
// When timedOut is true, the charge may already be settled on the processor;
// the ledger must use write-repair / reconciliation to converge safely.
func (p *ExternalProcessor) Charge(idempKey string, amount int64) (ExternalCharge, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if existing, ok := p.records[idempKey]; ok {
		return existing, false
	}

	p.seq++
	status := ExtSettled
	if p.rng != nil && p.rng.Chance(p.declineProb) {
		status = ExtDeclined
	}
	ch := ExternalCharge{
		IdempotencyKey: idempKey,
		ExternalRef:    fmt.Sprintf("ext-%06d", p.seq),
		Amount:         amount,
		Status:         status,
	}
	p.records[idempKey] = ch

	// Ambiguous timeout: processor persisted the outcome, caller lost the reply.
	if p.rng != nil && p.rng.Chance(p.timeoutProb) {
		return ExternalCharge{IdempotencyKey: idempKey, Status: ExtUnknown}, true
	}
	return ch, false
}

// Lookup queries the processor's authoritative status for an idempotency key.
func (p *ExternalProcessor) Lookup(idempKey string) (ExternalCharge, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ch, ok := p.records[idempKey]
	return ch, ok
}

// AllRecords returns a deterministic copy of all processor charges.
func (p *ExternalProcessor) AllRecords() map[string]ExternalCharge {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[string]ExternalCharge, len(p.records))
	for k, v := range p.records {
		out[k] = v
	}
	return out
}

// DriftItem describes a discrepancy between the external processor and ledger.
type DriftItem struct {
	IdempotencyKey string
	LedgerState    IdempotencyState
	ExternalStatus ExternalChargeStatus
	Reason         string
	Repairable     bool
	RepairCmd      *Command
}

// Reconcile compares the ledger's durable idempotency records against the
// external processor's authoritative records, surfacing both repairable in-flight
// items (for write-repair) and fatal dual-write drift.
func Reconcile(eng *Engine, proc *ExternalProcessor) []DriftItem {
	ledgerRecs := eng.IdempotencyRecords()
	procRecs := proc.AllRecords()

	keySet := make(map[string]bool, len(ledgerRecs)+len(procRecs))
	for k := range ledgerRecs {
		keySet[k] = true
	}
	for k := range procRecs {
		keySet[k] = true
	}

	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var drifts []DriftItem
	for _, k := range keys {
		lrec, hasL := ledgerRecs[k]
		prec, hasP := procRecs[k]

		if hasP && !hasL {
			drifts = append(drifts, DriftItem{
				IdempotencyKey: k,
				LedgerState:    "",
				ExternalStatus: prec.Status,
				Reason:         "processor settled/recorded charge with no ledger idempotency record (outbox dual-write mismatch)",
				Repairable:     false,
			})
			continue
		}

		if hasL && (lrec.State == IdempClaimed || lrec.State == IdempPendingExternal) {
			if hasP {
				cmd := Command{
					Op:             OpIdempComplete,
					IdempotencyKey: k,
					ExternalRef:    prec.ExternalRef,
					Success:        prec.Status == ExtSettled,
					FailureReason:  "declined by external processor",
				}
				drifts = append(drifts, DriftItem{
					IdempotencyKey: k,
					LedgerState:    lrec.State,
					ExternalStatus: prec.Status,
					Reason:         "in-flight ledger record lags settled external processor state (write-repairable)",
					Repairable:     true,
					RepairCmd:      &cmd,
				})
			} else {
				cmd := Command{
					Op:             OpIdempComplete,
					IdempotencyKey: k,
					Success:        false,
					FailureReason:  "abandoned before external processor call",
				}
				drifts = append(drifts, DriftItem{
					IdempotencyKey: k,
					LedgerState:    lrec.State,
					ExternalStatus: ExtUnknown,
					Reason:         "claimed ledger record never reached external processor (voidable via write-repair)",
					Repairable:     true,
					RepairCmd:      &cmd,
				})
			}
			continue
		}

		// Terminal mismatch checks.
		if hasL && lrec.State == IdempCommitted && (!hasP || prec.Status != ExtSettled) {
			if lrec.ExternalRef != "" {
				drifts = append(drifts, DriftItem{
					IdempotencyKey: k,
					LedgerState:    lrec.State,
					ExternalStatus: prec.Status,
					Reason:         "ledger committed external transfer not settled at processor",
					Repairable:     false,
				})
			}
		}
		if hasL && lrec.State == IdempFailed && hasP && prec.Status == ExtSettled {
			drifts = append(drifts, DriftItem{
				IdempotencyKey: k,
				LedgerState:    lrec.State,
				ExternalStatus: prec.Status,
				Reason:         "ledger marked FAILED while processor SETTLED charge",
				Repairable:     false,
			})
		}
	}
	return drifts
}
