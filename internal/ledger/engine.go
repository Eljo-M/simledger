package ledger

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
)

// RequestFingerprint computes a deterministic SHA-256 fingerprint for an
// idempotent transfer request so conflicting key reuse is rejected.
func RequestFingerprint(from, to string, amount int64) string {
	raw := fmt.Sprintf("%s|%s|%d", from, to, amount)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:16])
}

// Engine is the deterministic, Raft-replicated double-entry ledger and durable
// idempotency state machine.
type Engine struct {
	mu                 sync.RWMutex
	bugs               BugFlags
	lastAppliedIndex   uint64
	initialTotalFunds  int64
	nextJournalSeq     uint64
	accounts           map[string]*Account
	transfers          map[string]*Transfer
	idempotency        map[string]*IdempotencyRecord
	journal            []JournalEntry
	keyDebitExecutions map[string]int
}

type engineSnapshot struct {
	LastAppliedIndex   uint64                        `json:"last_applied_index"`
	InitialTotalFunds  int64                         `json:"initial_total_funds"`
	NextJournalSeq     uint64                        `json:"next_journal_seq"`
	Accounts           map[string]*Account           `json:"accounts"`
	Transfers          map[string]*Transfer          `json:"transfers"`
	Idempotency        map[string]*IdempotencyRecord `json:"idempotency"`
	Journal            []JournalEntry                `json:"journal"`
	KeyDebitExecutions map[string]int                `json:"key_debit_executions"`
}

// NewEngine creates an empty ledger state machine.
func NewEngine(bugs BugFlags) *Engine {
	return &Engine{
		bugs:               bugs,
		accounts:           make(map[string]*Account),
		transfers:          make(map[string]*Transfer),
		idempotency:        make(map[string]*IdempotencyRecord),
		keyDebitExecutions: make(map[string]int),
	}
}

// EncodeCommand marshals a Command for Raft proposal.
func EncodeCommand(cmd Command) ([]byte, error) {
	return json.Marshal(cmd)
}

// DecodeResult unmarshals a CommandResult returned by Apply.
func DecodeResult(raw []byte) (CommandResult, error) {
	var res CommandResult
	err := json.Unmarshal(raw, &res)
	return res, err
}

// Apply implements raft.StateMachine.Apply. Every committed Raft log entry
// mutates ledger state deterministically and returns a JSON CommandResult.
func (e *Engine) Apply(index uint64, term uint64, raw []byte) []byte {
	e.mu.Lock()
	defer e.mu.Unlock()

	if !e.bugs.NonIdempotentReplay && index > 0 && index <= e.lastAppliedIndex {
		return mustMarshalResult(CommandResult{OK: true, Idempotent: true})
	}

	var cmd Command
	if err := json.Unmarshal(raw, &cmd); err != nil {
		return mustMarshalResult(CommandResult{OK: false, Error: "invalid command json"})
	}

	var res CommandResult
	switch cmd.Op {
	case OpCreateAccount:
		res = e.applyCreateAccount(cmd)
	case OpTransfer:
		res = e.applyTransfer(index, term, cmd)
	case OpHold:
		res = e.applyHold(term, cmd)
	case OpPost:
		res = e.applyPost(index, cmd)
	case OpVoid:
		res = e.applyVoid(cmd)
	case OpIdempClaim:
		res = e.applyIdempClaim(index, term, cmd)
	case OpIdempMarkPendingExt:
		res = e.applyIdempMarkPendingExt(cmd)
	case OpIdempComplete:
		res = e.applyIdempComplete(index, term, cmd)
	default:
		res = CommandResult{OK: false, Error: "unknown operation"}
	}

	if index > e.lastAppliedIndex {
		e.lastAppliedIndex = index
	}
	return mustMarshalResult(res)
}

func (e *Engine) applyCreateAccount(cmd Command) CommandResult {
	if cmd.AccountID == "" {
		return CommandResult{OK: false, Error: "empty account_id"}
	}
	if existing, ok := e.accounts[cmd.AccountID]; ok {
		return CommandResult{OK: true, Idempotent: true, FromBalance: existing.Balance}
	}
	if !cmd.AllowOverdraft && cmd.InitialBalance < 0 {
		return CommandResult{OK: false, Error: "negative initial balance on non-overdraft account"}
	}
	e.accounts[cmd.AccountID] = &Account{
		ID:             cmd.AccountID,
		Balance:        cmd.InitialBalance,
		AllowOverdraft: cmd.AllowOverdraft,
	}
	e.initialTotalFunds += cmd.InitialBalance
	return CommandResult{OK: true, FromBalance: cmd.InitialBalance}
}

func (e *Engine) applyTransfer(index uint64, term uint64, cmd Command) CommandResult {
	if cmd.Amount <= 0 {
		return CommandResult{OK: false, Error: "amount must be positive"}
	}
	if cmd.FromAccount == cmd.ToAccount {
		return CommandResult{OK: false, Error: "self-transfer not permitted"}
	}
	from, ok1 := e.accounts[cmd.FromAccount]
	to, ok2 := e.accounts[cmd.ToAccount]
	if !ok1 || !ok2 {
		return CommandResult{OK: false, Error: "account not found"}
	}

	// Idempotency guard for direct transfers.
	if cmd.IdempotencyKey != "" {
		if rec, exists := e.idempotency[cmd.IdempotencyKey]; exists {
			// Intentional ablation bug: ignore idempotency on failover term change.
			if !(e.bugs.DuplicateDebitOnFailover && term > rec.ClaimedTerm) {
				if cmd.RequestHash != "" && rec.RequestHash != cmd.RequestHash {
					return CommandResult{OK: false, Error: "idempotency key payload mismatch"}
				}
				return CommandResult{
					OK:          rec.State == IdempCommitted,
					Idempotent:  true,
					State:       rec.State,
					TransferID:  rec.TransferID,
					FromBalance: from.Balance,
					ToBalance:   to.Balance,
				}
			}
		}
	}

	if !from.AllowOverdraft && from.AvailableBalance() < cmd.Amount {
		return CommandResult{OK: false, Error: "insufficient available funds"}
	}

	from.Balance -= cmd.Amount
	to.Balance += cmd.Amount

	seq := e.appendJournal(index, cmd.TransferID, cmd.IdempotencyKey, cmd.FromAccount, cmd.ToAccount, cmd.Amount)
	if cmd.TransferID != "" {
		e.transfers[cmd.TransferID] = &Transfer{
			ID:             cmd.TransferID,
			FromAccount:    cmd.FromAccount,
			ToAccount:      cmd.ToAccount,
			Amount:         cmd.Amount,
			Phase:          PhasePosted,
			IdempotencyKey: cmd.IdempotencyKey,
			Term:           term,
		}
	}
	if cmd.IdempotencyKey != "" {
		e.keyDebitExecutions[cmd.IdempotencyKey]++
		e.idempotency[cmd.IdempotencyKey] = &IdempotencyRecord{
			Key:          cmd.IdempotencyKey,
			RequestHash:  cmd.RequestHash,
			TransferID:   cmd.TransferID,
			FromAccount:  cmd.FromAccount,
			ToAccount:    cmd.ToAccount,
			Amount:       cmd.Amount,
			State:        IdempCommitted,
			ClaimedTerm:  term,
			AppliedCount: e.keyDebitExecutions[cmd.IdempotencyKey],
		}
	}

	return CommandResult{
		OK:          true,
		State:       IdempCommitted,
		TransferID:  cmd.TransferID,
		JournalSeq:  seq,
		FromBalance: from.Balance,
		ToBalance:   to.Balance,
	}
}

func (e *Engine) applyHold(term uint64, cmd Command) CommandResult {
	if cmd.TransferID == "" || cmd.Amount <= 0 || cmd.FromAccount == cmd.ToAccount {
		return CommandResult{OK: false, Error: "invalid hold parameters"}
	}
	if existing, ok := e.transfers[cmd.TransferID]; ok {
		return CommandResult{OK: true, Idempotent: true, TransferID: existing.ID}
	}
	from, ok1 := e.accounts[cmd.FromAccount]
	to, ok2 := e.accounts[cmd.ToAccount]
	if !ok1 || !ok2 {
		return CommandResult{OK: false, Error: "account not found"}
	}
	if !from.AllowOverdraft && from.AvailableBalance() < cmd.Amount {
		return CommandResult{OK: false, Error: "insufficient available funds for hold"}
	}

	from.PendingDebit += cmd.Amount
	to.PendingCredit += cmd.Amount
	e.transfers[cmd.TransferID] = &Transfer{
		ID:             cmd.TransferID,
		FromAccount:    cmd.FromAccount,
		ToAccount:      cmd.ToAccount,
		Amount:         cmd.Amount,
		Phase:          PhasePending,
		IdempotencyKey: cmd.IdempotencyKey,
		Term:           term,
	}
	return CommandResult{
		OK:          true,
		TransferID:  cmd.TransferID,
		FromBalance: from.Balance,
		ToBalance:   to.Balance,
	}
}

func (e *Engine) applyPost(index uint64, cmd Command) CommandResult {
	tr, ok := e.transfers[cmd.TransferID]
	if !ok {
		return CommandResult{OK: false, Error: "transfer not found"}
	}
	from := e.accounts[tr.FromAccount]
	to := e.accounts[tr.ToAccount]
	if tr.Phase == PhasePosted {
		return CommandResult{OK: true, Idempotent: true, TransferID: tr.ID, FromBalance: from.Balance, ToBalance: to.Balance}
	}
	if tr.Phase == PhaseVoided {
		return CommandResult{OK: false, Error: "cannot post voided transfer"}
	}

	from.PendingDebit -= tr.Amount
	to.PendingCredit -= tr.Amount
	from.Balance -= tr.Amount
	to.Balance += tr.Amount
	tr.Phase = PhasePosted

	seq := e.appendJournal(index, tr.ID, tr.IdempotencyKey, tr.FromAccount, tr.ToAccount, tr.Amount)
	if tr.IdempotencyKey != "" {
		e.keyDebitExecutions[tr.IdempotencyKey]++
	}
	return CommandResult{
		OK:          true,
		TransferID:  tr.ID,
		JournalSeq:  seq,
		FromBalance: from.Balance,
		ToBalance:   to.Balance,
	}
}

func (e *Engine) applyVoid(cmd Command) CommandResult {
	tr, ok := e.transfers[cmd.TransferID]
	if !ok {
		return CommandResult{OK: false, Error: "transfer not found"}
	}
	from := e.accounts[tr.FromAccount]
	to := e.accounts[tr.ToAccount]
	if tr.Phase == PhaseVoided {
		return CommandResult{OK: true, Idempotent: true, TransferID: tr.ID, FromBalance: from.Balance, ToBalance: to.Balance}
	}
	if tr.Phase == PhasePosted {
		return CommandResult{OK: false, Error: "cannot void posted transfer"}
	}

	from.PendingDebit -= tr.Amount
	to.PendingCredit -= tr.Amount
	tr.Phase = PhaseVoided
	return CommandResult{OK: true, TransferID: tr.ID, FromBalance: from.Balance, ToBalance: to.Balance}
}

func (e *Engine) applyIdempClaim(index uint64, term uint64, cmd Command) CommandResult {
	if cmd.IdempotencyKey == "" || cmd.Amount <= 0 {
		return CommandResult{OK: false, Error: "invalid idempotency claim"}
	}
	reqHash := cmd.RequestHash
	if reqHash == "" {
		reqHash = RequestFingerprint(cmd.FromAccount, cmd.ToAccount, cmd.Amount)
	}

	if rec, exists := e.idempotency[cmd.IdempotencyKey]; exists {
		// Intentional ablation bug: lose idempotency protection after leader failover.
		if e.bugs.DuplicateDebitOnFailover && term > rec.ClaimedTerm {
			from := e.accounts[cmd.FromAccount]
			to := e.accounts[cmd.ToAccount]
			if from != nil && to != nil && (from.AllowOverdraft || from.AvailableBalance() >= cmd.Amount) {
				from.Balance -= cmd.Amount
				to.Balance += cmd.Amount
				e.appendJournal(index, cmd.TransferID+"-dup", cmd.IdempotencyKey, cmd.FromAccount, cmd.ToAccount, cmd.Amount)
				e.keyDebitExecutions[cmd.IdempotencyKey]++
				rec.AppliedCount = e.keyDebitExecutions[cmd.IdempotencyKey]
				return CommandResult{OK: true, State: IdempCommitted, TransferID: rec.TransferID, FromBalance: from.Balance, ToBalance: to.Balance}
			}
		}
		if rec.RequestHash != reqHash {
			return CommandResult{OK: false, Error: "idempotency key conflict: request payload mismatch"}
		}
		return CommandResult{
			OK:         true,
			Idempotent: true,
			State:      rec.State,
			TransferID: rec.TransferID,
		}
	}

	transferID := cmd.TransferID
	if transferID == "" {
		transferID = "tr-" + cmd.IdempotencyKey
	}

	// Reserve funds via atomic two-phase hold so concurrent requests cannot overdraft.
	holdRes := e.applyHold(term, Command{
		Op:             OpHold,
		TransferID:     transferID,
		FromAccount:    cmd.FromAccount,
		ToAccount:      cmd.ToAccount,
		Amount:         cmd.Amount,
		IdempotencyKey: cmd.IdempotencyKey,
	})
	if !holdRes.OK {
		e.idempotency[cmd.IdempotencyKey] = &IdempotencyRecord{
			Key:          cmd.IdempotencyKey,
			RequestHash:  reqHash,
			TransferID:   transferID,
			FromAccount:  cmd.FromAccount,
			ToAccount:    cmd.ToAccount,
			Amount:       cmd.Amount,
			State:        IdempFailed,
			ErrorMessage: holdRes.Error,
			ClaimedTerm:  term,
		}
		return CommandResult{OK: false, State: IdempFailed, Error: holdRes.Error}
	}

	e.idempotency[cmd.IdempotencyKey] = &IdempotencyRecord{
		Key:         cmd.IdempotencyKey,
		RequestHash: reqHash,
		TransferID:  transferID,
		FromAccount: cmd.FromAccount,
		ToAccount:   cmd.ToAccount,
		Amount:      cmd.Amount,
		State:       IdempClaimed,
		ClaimedTerm: term,
	}
	return CommandResult{
		OK:         true,
		State:      IdempClaimed,
		TransferID: transferID,
	}
}

func (e *Engine) applyIdempMarkPendingExt(cmd Command) CommandResult {
	rec, ok := e.idempotency[cmd.IdempotencyKey]
	if !ok {
		return CommandResult{OK: false, Error: "idempotency key not claimed"}
	}
	if rec.State == IdempCommitted || rec.State == IdempFailed {
		return CommandResult{OK: true, Idempotent: true, State: rec.State, TransferID: rec.TransferID}
	}
	rec.State = IdempPendingExternal
	return CommandResult{OK: true, State: rec.State, TransferID: rec.TransferID}
}

func (e *Engine) applyIdempComplete(index uint64, term uint64, cmd Command) CommandResult {
	rec, ok := e.idempotency[cmd.IdempotencyKey]
	if !ok {
		return CommandResult{OK: false, Error: "idempotency key not found"}
	}
	if rec.State == IdempCommitted || rec.State == IdempFailed {
		// Intentional ablation bug: allow duplicate debit on failover replay.
		if e.bugs.DuplicateDebitOnFailover && cmd.Success && term > rec.ClaimedTerm {
			from := e.accounts[rec.FromAccount]
			to := e.accounts[rec.ToAccount]
			if from != nil && to != nil && (from.AllowOverdraft || from.AvailableBalance() >= rec.Amount) {
				from.Balance -= rec.Amount
				to.Balance += rec.Amount
				e.appendJournal(index, rec.TransferID+"-dup2", rec.Key, rec.FromAccount, rec.ToAccount, rec.Amount)
				e.keyDebitExecutions[rec.Key]++
				rec.AppliedCount = e.keyDebitExecutions[rec.Key]
			}
		}
		return CommandResult{OK: true, Idempotent: true, State: rec.State, TransferID: rec.TransferID}
	}

	if cmd.Success {
		postRes := e.applyPost(index, Command{Op: OpPost, TransferID: rec.TransferID})
		if !postRes.OK {
			return postRes
		}
		rec.State = IdempCommitted
		rec.ExternalRef = cmd.ExternalRef
		rec.AppliedCount = e.keyDebitExecutions[rec.Key]
		postRes.State = IdempCommitted
		return postRes
	}

	voidRes := e.applyVoid(Command{Op: OpVoid, TransferID: rec.TransferID})
	if !voidRes.OK {
		return voidRes
	}
	rec.State = IdempFailed
	rec.ErrorMessage = cmd.FailureReason
	voidRes.State = IdempFailed
	return voidRes
}

func (e *Engine) appendJournal(raftIdx uint64, transferID, idempKey, from, to string, amount int64) uint64 {
	e.nextJournalSeq++
	entry := JournalEntry{
		Seq:            e.nextJournalSeq,
		RaftIndex:      raftIdx,
		TransferID:     transferID,
		IdempotencyKey: idempKey,
		Postings: []Posting{
			{AccountID: from, Direction: "DEBIT", Amount: amount},
			{AccountID: to, Direction: "CREDIT", Amount: amount},
		},
	}
	e.journal = append(e.journal, entry)
	return entry.Seq
}

// Snapshot implements raft.StateMachine.Snapshot.
func (e *Engine) Snapshot() ([]byte, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	snap := engineSnapshot{
		LastAppliedIndex:   e.lastAppliedIndex,
		InitialTotalFunds:  e.initialTotalFunds,
		NextJournalSeq:     e.nextJournalSeq,
		Accounts:           e.accounts,
		Transfers:          e.transfers,
		Idempotency:        e.idempotency,
		Journal:            e.journal,
		KeyDebitExecutions: e.keyDebitExecutions,
	}
	return json.Marshal(snap)
}

// Restore implements raft.StateMachine.Restore.
func (e *Engine) Restore(data []byte) error {
	var snap engineSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if snap.Accounts == nil {
		snap.Accounts = make(map[string]*Account)
	}
	if snap.Transfers == nil {
		snap.Transfers = make(map[string]*Transfer)
	}
	if snap.Idempotency == nil {
		snap.Idempotency = make(map[string]*IdempotencyRecord)
	}
	if snap.KeyDebitExecutions == nil {
		snap.KeyDebitExecutions = make(map[string]int)
	}
	e.lastAppliedIndex = snap.LastAppliedIndex
	e.initialTotalFunds = snap.InitialTotalFunds
	e.nextJournalSeq = snap.NextJournalSeq
	e.accounts = snap.Accounts
	e.transfers = snap.Transfers
	e.idempotency = snap.Idempotency
	e.journal = snap.Journal
	e.keyDebitExecutions = snap.KeyDebitExecutions
	return nil
}

// ForceReplayForAblation intentionally re-applies the last committed transfer
// when NonIdempotentReplay bug injection is enabled.
func (e *Engine) ForceReplayForAblation(index uint64, term uint64, raw []byte) {
	if !e.bugs.NonIdempotentReplay {
		return
	}
	e.mu.Lock()
	var cmd Command
	if err := json.Unmarshal(raw, &cmd); err == nil && (cmd.Op == OpTransfer || cmd.Op == OpIdempComplete) {
		if cmd.FromAccount != "" && cmd.ToAccount != "" && cmd.Amount > 0 {
			if from, ok := e.accounts[cmd.FromAccount]; ok {
				if to, ok2 := e.accounts[cmd.ToAccount]; ok2 {
					from.Balance -= cmd.Amount
					to.Balance += cmd.Amount
					if cmd.IdempotencyKey != "" {
						e.keyDebitExecutions[cmd.IdempotencyKey]++
					}
				}
			}
		}
	}
	e.mu.Unlock()
}

// AccountBalance returns a copy of the account state and whether it exists.
func (e *Engine) AccountBalance(id string) (Account, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	a, ok := e.accounts[id]
	if !ok {
		return Account{}, false
	}
	return *a, true
}

// AccountsSnapshot returns a deterministic sorted copy of all accounts.
func (e *Engine) AccountsSnapshot() []Account {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]Account, 0, len(e.accounts))
	for _, a := range e.accounts {
		out = append(out, *a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// IdempotencyRecords returns a copy of all durable idempotency records.
func (e *Engine) IdempotencyRecords() map[string]IdempotencyRecord {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make(map[string]IdempotencyRecord, len(e.idempotency))
	for k, v := range e.idempotency {
		out[k] = *v
	}
	return out
}

// Journal returns a copy of the immutable double-entry journal.
func (e *Engine) Journal() []JournalEntry {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]JournalEntry, len(e.journal))
	copy(out, e.journal)
	return out
}

// KeyDebitCounts returns how many times each idempotency key caused a debit.
func (e *Engine) KeyDebitCounts() map[string]int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make(map[string]int, len(e.keyDebitExecutions))
	for k, v := range e.keyDebitExecutions {
		out[k] = v
	}
	return out
}

// CheckInvariants validates double-entry conservation of funds, zero negative
// balances on non-overdraft accounts, and at-most-once idempotent debits.
func (e *Engine) CheckInvariants() error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	var totalDebits, totalCredits int64
	for _, je := range e.journal {
		var entryDebits, entryCredits int64
		for _, p := range je.Postings {
			if p.Amount <= 0 {
				return fmt.Errorf("journal seq %d has non-positive posting amount %d", je.Seq, p.Amount)
			}
			switch p.Direction {
			case "DEBIT":
				entryDebits += p.Amount
			case "CREDIT":
				entryCredits += p.Amount
			default:
				return fmt.Errorf("journal seq %d has unknown direction %q", je.Seq, p.Direction)
			}
		}
		if entryDebits != entryCredits {
			return fmt.Errorf("journal seq %d unbalanced: debits=%d credits=%d", je.Seq, entryDebits, entryCredits)
		}
		totalDebits += entryDebits
		totalCredits += entryCredits
	}
	if totalDebits != totalCredits {
		return fmt.Errorf("global journal unbalanced: debits=%d credits=%d", totalDebits, totalCredits)
	}

	var sumBalances, sumPendingDebit, sumPendingCredit int64
	for _, a := range e.accounts {
		if !a.AllowOverdraft {
			if a.Balance < 0 {
				return fmt.Errorf("non-overdraft account %s has negative balance %d", a.ID, a.Balance)
			}
			if a.AvailableBalance() < 0 {
				return fmt.Errorf("non-overdraft account %s has negative available balance %d (bal=%d pending_debit=%d)",
					a.ID, a.AvailableBalance(), a.Balance, a.PendingDebit)
			}
		}
		if a.PendingDebit < 0 || a.PendingCredit < 0 {
			return fmt.Errorf("account %s has negative pending hold (debit=%d credit=%d)", a.ID, a.PendingDebit, a.PendingCredit)
		}
		sumBalances += a.Balance
		sumPendingDebit += a.PendingDebit
		sumPendingCredit += a.PendingCredit
	}
	if sumBalances != e.initialTotalFunds {
		return fmt.Errorf("conservation of funds violated: sum(balances)=%d initial=%d", sumBalances, e.initialTotalFunds)
	}
	if sumPendingDebit != sumPendingCredit {
		return fmt.Errorf("unbalanced pending holds: pending_debit=%d pending_credit=%d", sumPendingDebit, sumPendingCredit)
	}

	for key, cnt := range e.keyDebitExecutions {
		if cnt > 1 {
			return fmt.Errorf("idempotency violation: key %q debited %d times", key, cnt)
		}
	}
	return nil
}

func mustMarshalResult(res CommandResult) []byte {
	b, _ := json.Marshal(res)
	return b
}
