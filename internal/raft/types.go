package raft

// Role represents a Raft node's current consensus state.
type Role int

const (
	RoleFollower Role = iota
	RoleCandidate
	RoleLeader
)

func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "Follower"
	case RoleCandidate:
		return "Candidate"
	case RoleLeader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// LogEntry is a single replicated state machine command.
type LogEntry struct {
	Index   uint64 `json:"i"`
	Term    uint64 `json:"t"`
	Command []byte `json:"c,omitempty"`
}

// Snapshot holds compacted state machine bytes up through LastIncludedIndex.
type Snapshot struct {
	LastIncludedIndex uint64 `json:"idx"`
	LastIncludedTerm  uint64 `json:"term"`
	Data              []byte `json:"data"`
}

// MsgType identifies Raft wire RPC messages.
type MsgType uint8

const (
	MsgRequestVote MsgType = iota + 1
	MsgRequestVoteResp
	MsgAppendEntries
	MsgAppendEntriesResp
	MsgInstallSnapshot
	MsgInstallSnapshotResp
)

// Message is the wire-serialized Raft RPC envelope payload.
type Message struct {
	Type          MsgType    `json:"ty"`
	Term          uint64     `json:"tm"`
	From          int        `json:"fr"`
	To            int        `json:"to"`
	LastLogIndex  uint64     `json:"lli,omitempty"`
	LastLogTerm   uint64     `json:"llt,omitempty"`
	VoteGranted   bool       `json:"vg,omitempty"`
	PrevLogIndex  uint64     `json:"pli,omitempty"`
	PrevLogTerm   uint64     `json:"plt,omitempty"`
	Entries       []LogEntry `json:"en,omitempty"`
	LeaderCommit  uint64     `json:"lc,omitempty"`
	Success       bool       `json:"ok,omitempty"`
	MatchIndex    uint64     `json:"mi,omitempty"`
	ConflictIndex uint64     `json:"ci,omitempty"`
	ConflictTerm  uint64     `json:"ct,omitempty"`
	ReadSeq       uint64     `json:"rs,omitempty"`
	SnapshotIndex uint64     `json:"si,omitempty"`
	SnapshotTerm  uint64     `json:"st,omitempty"`
	SnapshotData  []byte     `json:"sd,omitempty"`
}

// WALRecordType distinguishes Raft WAL frames.
type WALRecordType uint8

const (
	WALHardState WALRecordType = iota + 1
	WALEntries
	WALTruncate
	WALSnapshot
)

// WALRecord is serialized into a single CRC32C WAL frame.
type WALRecord struct {
	Type          WALRecordType `json:"ty"`
	Term          uint64        `json:"tm,omitempty"`
	VotedFor      int           `json:"vf,omitempty"`
	Entries       []LogEntry    `json:"en,omitempty"`
	TruncateAfter uint64        `json:"ta,omitempty"`
	Snapshot      *Snapshot     `json:"sn,omitempty"`
}

// Config tunes Raft timers, log compaction, and optional ablation flags.
type Config struct {
	ID                int
	Peers             []int
	ElectionMinMs     int64
	ElectionMaxMs     int64
	HeartbeatMs       int64
	SnapshotThreshold uint64
	// Ablation hooks (all false in normal operation).
	DisableWALCRC         bool
	AllowStaleLeaderReads bool
	SkipWALSync           bool
}

// DefaultConfig returns tuned defaults for both simulation and local TCP benchmarks.
func DefaultConfig(id int, peers []int) Config {
	return Config{
		ID:                id,
		Peers:             append([]int(nil), peers...),
		ElectionMinMs:     120,
		ElectionMaxMs:     240,
		HeartbeatMs:       35,
		SnapshotThreshold: 80,
	}
}

// StateMachine is implemented by the ledger engine to receive committed Raft
// entries and handle snapshot creation/installation.
type StateMachine interface {
	Apply(index uint64, term uint64, cmd []byte) []byte
	Snapshot() ([]byte, error)
	Restore(data []byte) error
}
