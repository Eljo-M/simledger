package ledger

// IdempotencyState models the durable request lifecycle persisted before any
// external payment processor side effect is triggered.
type IdempotencyState string

const (
	IdempClaimed         IdempotencyState = "CLAIMED"
	IdempPendingExternal IdempotencyState = "PENDING_EXTERNAL"
	IdempCommitted       IdempotencyState = "COMMITTED"
	IdempFailed          IdempotencyState = "FAILED"
)

// TransferPhase models the lifecycle of an atomic two-phase transfer.
type TransferPhase string

const (
	PhasePending TransferPhase = "PENDING"
	PhasePosted  TransferPhase = "POSTED"
	PhaseVoided  TransferPhase = "VOIDED"
)

// OpType identifies replicated ledger state machine commands.
type OpType string

const (
	OpCreateAccount       OpType = "CREATE_ACCOUNT"
	OpTransfer            OpType = "TRANSFER"
	OpHold                OpType = "HOLD"
	OpPost                OpType = "POST"
	OpVoid                OpType = "VOID"
	OpIdempClaim          OpType = "IDEMP_CLAIM"
	OpIdempMarkPendingExt OpType = "IDEMP_PENDING_EXTERNAL"
	OpIdempComplete       OpType = "IDEMP_COMPLETE"
)

// Account represents a single double-entry ledger account denominated in minor
// units (e.g., USD cents).
type Account struct {
	ID             string `json:"id"`
	Balance        int64  `json:"balance"`
	PendingDebit   int64  `json:"pending_debit"`
	PendingCredit  int64  `json:"pending_credit"`
	AllowOverdraft bool   `json:"allow_overdraft"`
}

// AvailableBalance returns funds available for new debits or holds.
func (a Account) AvailableBalance() int64 {
	return a.Balance - a.PendingDebit
}

// Posting is one leg of an immutable double-entry journal entry.
type Posting struct {
	AccountID string `json:"account_id"`
	Direction string `json:"direction"` // "DEBIT" or "CREDIT"
	Amount    int64  `json:"amount"`
}

// JournalEntry is an immutable, balanced double-entry accounting record.
type JournalEntry struct {
	Seq            uint64    `json:"seq"`
	RaftIndex      uint64    `json:"raft_index"`
	TransferID     string    `json:"transfer_id"`
	IdempotencyKey string    `json:"idempotency_key,omitempty"`
	Postings       []Posting `json:"postings"`
}

// Transfer tracks a single-phase or two-phase (hold -> post/void) movement.
type Transfer struct {
	ID             string        `json:"id"`
	FromAccount    string        `json:"from_account"`
	ToAccount      string        `json:"to_account"`
	Amount         int64         `json:"amount"`
	Phase          TransferPhase `json:"phase"`
	IdempotencyKey string        `json:"idempotency_key,omitempty"`
	Term           uint64        `json:"term"`
}

// IdempotencyRecord persists request ownership, payload fingerprint, lifecycle
// state, and outcome before external side effects occur.
type IdempotencyRecord struct {
	Key          string           `json:"key"`
	RequestHash  string           `json:"request_hash"`
	TransferID   string           `json:"transfer_id"`
	FromAccount  string           `json:"from_account"`
	ToAccount    string           `json:"to_account"`
	Amount       int64            `json:"amount"`
	State        IdempotencyState `json:"state"`
	ExternalRef  string           `json:"external_ref,omitempty"`
	ErrorMessage string           `json:"error_message,omitempty"`
	ClaimedTerm  uint64           `json:"claimed_term"`
	AppliedCount int              `json:"applied_count"`
}

// Command is the JSON-serialized payload replicated through Raft.
type Command struct {
	Op             OpType `json:"op"`
	AccountID      string `json:"account_id,omitempty"`
	InitialBalance int64  `json:"initial_balance,omitempty"`
	AllowOverdraft bool   `json:"allow_overdraft,omitempty"`
	TransferID     string `json:"transfer_id,omitempty"`
	FromAccount    string `json:"from_account,omitempty"`
	ToAccount      string `json:"to_account,omitempty"`
	Amount         int64  `json:"amount,omitempty"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	RequestHash    string `json:"request_hash,omitempty"`
	ExternalRef    string `json:"external_ref,omitempty"`
	Success        bool   `json:"success,omitempty"`
	FailureReason  string `json:"failure_reason,omitempty"`
}

// CommandResult is returned by Engine.Apply after committing a Command.
type CommandResult struct {
	OK          bool             `json:"ok"`
	Error       string           `json:"error,omitempty"`
	Idempotent  bool             `json:"idempotent,omitempty"`
	State       IdempotencyState `json:"state,omitempty"`
	TransferID  string           `json:"transfer_id,omitempty"`
	JournalSeq  uint64           `json:"journal_seq,omitempty"`
	FromBalance int64            `json:"from_balance,omitempty"`
	ToBalance   int64            `json:"to_balance,omitempty"`
}

// BugFlags holds optional fault-injection flags used strictly by the
// bug-injection ablation test suite. All fields are false in production.
type BugFlags struct {
	DuplicateDebitOnFailover bool
	NonIdempotentReplay      bool
	OutboxDualWriteMismatch  bool
}
