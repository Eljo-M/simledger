package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/Eljo-M/simledger/internal/sim"
	"github.com/Eljo-M/simledger/internal/wal"
)

const walFileName = "raft.wal"

// ErrNotLeader is returned when a write or read is submitted to a non-leader
// or a newly elected leader that has not yet committed a current-term entry.
var ErrNotLeader = errors.New("raft: node is not leader")

// AppliedResult captures the state machine return value for a committed index.
type AppliedResult struct {
	Index  uint64
	Term   uint64
	Result []byte
}

// Node is a single Raft consensus replica that operates identically under
// deterministic simulation and real TCP/disk I/O.
type Node struct {
	cfg     Config
	clock   sim.Clock
	net     sim.Network
	storage sim.Storage
	rng     *sim.Rand
	wal     *wal.WAL
	sm      StateMachine

	// Persistent state (backed by CRC32C WAL).
	currentTerm uint64
	votedFor    int
	snapshot    Snapshot
	log         []LogEntry // entries strictly after snapshot.LastIncludedIndex

	// Volatile state.
	role        Role
	leaderID    int
	commitIndex uint64
	lastApplied uint64

	// Leader volatile state.
	nextIndex  map[int]uint64
	matchIndex map[int]uint64
	votes      map[int]bool

	// Linearizable read tracking (ReadIndex quorum).
	nextReadSeq      uint64
	pendingReads     map[uint64]*readRequest
	confirmedReadSeq uint64

	// Timers (in local clock ms).
	electionDeadlineMs int64
	lastHeartbeatMs    int64

	// Diagnostics & callbacks.
	AppliedCount       uint64
	SnapshotsTaken     uint64
	SnapshotsInstalled uint64
	CorruptWALRecords  uint64
	OnApply            func(res AppliedResult)
}

type readRequest struct {
	seq         uint64
	commitIndex uint64
	acks        map[int]bool
	confirmed   bool
}

// NewNode creates or recovers a Raft replica from its WAL storage.
func NewNode(cfg Config, clock sim.Clock, net sim.Network, storage sim.Storage, rng *sim.Rand, sm StateMachine) (*Node, error) {
	w, rawRecs, err := wal.Open(storage, walFileName, wal.Options{
		DisableCRCValidation: cfg.DisableWALCRC,
		SkipSyncOnAppend:     cfg.SkipWALSync,
	})
	if err != nil {
		return nil, fmt.Errorf("raft open wal: %w", err)
	}

	n := &Node{
		cfg:          cfg,
		clock:        clock,
		net:          net,
		storage:      storage,
		rng:          rng,
		wal:          w,
		sm:           sm,
		votedFor:     -1,
		leaderID:     -1,
		role:         RoleFollower,
		nextIndex:    make(map[int]uint64),
		matchIndex:   make(map[int]uint64),
		votes:        make(map[int]bool),
		pendingReads: make(map[uint64]*readRequest),
	}

	for _, raw := range rawRecs {
		var rec WALRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			n.CorruptWALRecords++
			if cfg.DisableWALCRC {
				continue
			}
			_ = w.Close()
			return nil, fmt.Errorf("raft wal decode: %w", err)
		}
		switch rec.Type {
		case WALHardState:
			n.currentTerm = rec.Term
			n.votedFor = rec.VotedFor
		case WALEntries:
			for _, e := range rec.Entries {
				if e.Index <= n.snapshot.LastIncludedIndex {
					continue
				}
				n.appendLogMemory(e)
			}
		case WALTruncate:
			n.truncateAfterMemory(rec.TruncateAfter)
		case WALSnapshot:
			if rec.Snapshot != nil && rec.Snapshot.LastIncludedIndex >= n.snapshot.LastIncludedIndex {
				n.snapshot = *rec.Snapshot
				n.compactLogMemory(n.snapshot.LastIncludedIndex)
			}
		}
	}

	if n.snapshot.LastIncludedIndex > 0 && n.sm != nil {
		if err := n.sm.Restore(n.snapshot.Data); err != nil {
			_ = w.Close()
			return nil, fmt.Errorf("raft restore snapshot: %w", err)
		}
		n.commitIndex = n.snapshot.LastIncludedIndex
		n.lastApplied = n.snapshot.LastIncludedIndex
	}

	n.resetElectionTimer()
	return n, nil
}

func (n *Node) ID() int             { return n.cfg.ID }
func (n *Node) Role() Role          { return n.role }
func (n *Node) Term() uint64        { return n.currentTerm }
func (n *Node) LeaderID() int       { return n.leaderID }
func (n *Node) CommitIndex() uint64 { return n.commitIndex }
func (n *Node) LastApplied() uint64 { return n.lastApplied }

func (n *Node) WALStats() (tornBytes int64, frames uint64, syncs uint64) {
	if n.wal == nil {
		return 0, 0, 0
	}
	return n.wal.RecoveredTornTailBytes, n.wal.FramesWritten, n.wal.SyncCalls
}

func (n *Node) Close() error {
	if n.wal != nil {
		return n.wal.Close()
	}
	return nil
}

func (n *Node) quorum() int { return len(n.cfg.Peers)/2 + 1 }

func (n *Node) lastLogIndex() uint64 {
	if len(n.log) == 0 {
		return n.snapshot.LastIncludedIndex
	}
	return n.log[len(n.log)-1].Index
}

func (n *Node) lastLogTerm() uint64 {
	if len(n.log) == 0 {
		return n.snapshot.LastIncludedTerm
	}
	return n.log[len(n.log)-1].Term
}

func (n *Node) termAt(index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	if index == n.snapshot.LastIncludedIndex {
		return n.snapshot.LastIncludedTerm, true
	}
	if index < n.snapshot.LastIncludedIndex {
		return 0, false
	}
	pos := int(index - n.snapshot.LastIncludedIndex - 1)
	if pos < 0 || pos >= len(n.log) {
		return 0, false
	}
	return n.log[pos].Term, true
}

func (n *Node) entryAt(index uint64) (LogEntry, bool) {
	if index <= n.snapshot.LastIncludedIndex {
		return LogEntry{}, false
	}
	pos := int(index - n.snapshot.LastIncludedIndex - 1)
	if pos < 0 || pos >= len(n.log) {
		return LogEntry{}, false
	}
	return n.log[pos], true
}

// LogEntryAt returns a copy of the log entry at index if present in memory.
func (n *Node) LogEntryAt(index uint64) (LogEntry, bool) {
	return n.entryAt(index)
}

func (n *Node) appendLogMemory(e LogEntry) {
	if e.Index <= n.snapshot.LastIncludedIndex {
		return
	}
	pos := int(e.Index - n.snapshot.LastIncludedIndex - 1)
	if pos < len(n.log) {
		n.log[pos] = e
	} else if pos == len(n.log) {
		n.log = append(n.log, e)
	}
}

func (n *Node) truncateAfterMemory(index uint64) {
	if index < n.snapshot.LastIncludedIndex {
		n.log = nil
		return
	}
	keep := int(index - n.snapshot.LastIncludedIndex)
	if keep < len(n.log) {
		n.log = n.log[:keep]
	}
}

func (n *Node) compactLogMemory(upToIndex uint64) {
	if upToIndex <= n.snapshot.LastIncludedIndex && len(n.log) > 0 && n.log[0].Index > upToIndex {
		return
	}
	cut := 0
	for cut < len(n.log) && n.log[cut].Index <= upToIndex {
		cut++
	}
	if cut > 0 {
		remaining := make([]LogEntry, len(n.log)-cut)
		copy(remaining, n.log[cut:])
		n.log = remaining
	}
}

func (n *Node) persistRecord(rec WALRecord) error {
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return n.wal.Append(b)
}

func (n *Node) persistHardState() error {
	return n.persistRecord(WALRecord{
		Type:     WALHardState,
		Term:     n.currentTerm,
		VotedFor: n.votedFor,
	})
}

func (n *Node) resetElectionTimer() {
	now := n.clock.NodeNow(n.cfg.ID)
	span := n.cfg.ElectionMaxMs - n.cfg.ElectionMinMs
	if span < 1 {
		span = 1
	}
	n.electionDeadlineMs = now + n.cfg.ElectionMinMs + n.rng.Int63n(span+1)
}

func (n *Node) send(msg Message) {
	msg.From = n.cfg.ID
	b, err := json.Marshal(msg)
	if err != nil {
		return
	}
	n.net.Send(sim.Envelope{
		From:    n.cfg.ID,
		To:      msg.To,
		Payload: b,
	})
}

// Tick drains incoming messages, advances election/heartbeat timers, and
// applies newly committed log entries.
func (n *Node) Tick() {
	for _, env := range n.net.Receive(n.cfg.ID) {
		n.Step(env)
	}

	now := n.clock.NodeNow(n.cfg.ID)
	if n.role == RoleLeader {
		if now-n.lastHeartbeatMs >= n.cfg.HeartbeatMs {
			n.broadcastAppendEntries(0)
			n.lastHeartbeatMs = now
		}
	} else if now >= n.electionDeadlineMs {
		n.startElection()
	}

	n.applyCommitted()
}

// Step processes a single incoming network envelope.
func (n *Node) Step(env sim.Envelope) {
	var msg Message
	if err := json.Unmarshal(env.Payload, &msg); err != nil {
		return
	}

	if msg.Term > n.currentTerm {
		n.becomeFollower(msg.Term, -1)
	}

	switch msg.Type {
	case MsgRequestVote:
		n.handleRequestVote(msg)
	case MsgRequestVoteResp:
		n.handleRequestVoteResp(msg)
	case MsgAppendEntries:
		n.handleAppendEntries(msg)
	case MsgAppendEntriesResp:
		n.handleAppendEntriesResp(msg)
	case MsgInstallSnapshot:
		n.handleInstallSnapshot(msg)
	case MsgInstallSnapshotResp:
		n.handleInstallSnapshotResp(msg)
	}
}

func (n *Node) becomeFollower(term uint64, leaderID int) {
	changed := term != n.currentTerm || n.votedFor != -1
	n.currentTerm = term
	n.votedFor = -1
	n.role = RoleFollower
	n.leaderID = leaderID
	n.pendingReads = make(map[uint64]*readRequest)
	if changed {
		_ = n.persistHardState()
	}
	n.resetElectionTimer()
}

func (n *Node) startElection() {
	n.currentTerm++
	n.role = RoleCandidate
	n.votedFor = n.cfg.ID
	n.leaderID = -1
	n.votes = map[int]bool{n.cfg.ID: true}
	_ = n.persistHardState()
	n.resetElectionTimer()

	if len(n.votes) >= n.quorum() {
		n.becomeLeader()
		return
	}

	lastIdx := n.lastLogIndex()
	lastTerm := n.lastLogTerm()
	for _, peer := range n.cfg.Peers {
		if peer == n.cfg.ID {
			continue
		}
		n.send(Message{
			Type:         MsgRequestVote,
			Term:         n.currentTerm,
			To:           peer,
			LastLogIndex: lastIdx,
			LastLogTerm:  lastTerm,
		})
	}
}

func (n *Node) becomeLeader() {
	n.role = RoleLeader
	n.leaderID = n.cfg.ID
	// Raft Section 8: append a no-op entry in CurrentTerm upon election so the
	// leader establishes an up-to-date commitIndex before serving ReadIndex.
	noop := LogEntry{
		Index: n.lastLogIndex() + 1,
		Term:  n.currentTerm,
	}
	if err := n.persistRecord(WALRecord{Type: WALEntries, Entries: []LogEntry{noop}}); err == nil {
		n.appendLogMemory(noop)
	}

	nextIdx := n.lastLogIndex() + 1
	for _, peer := range n.cfg.Peers {
		n.nextIndex[peer] = nextIdx
		n.matchIndex[peer] = 0
	}
	n.matchIndex[n.cfg.ID] = n.lastLogIndex()
	if len(n.cfg.Peers) == 1 {
		n.commitIndex = n.lastLogIndex()
	}
	n.lastHeartbeatMs = n.clock.NodeNow(n.cfg.ID)
	n.broadcastAppendEntries(0)
}

func (n *Node) handleRequestVote(msg Message) {
	resp := Message{
		Type: MsgRequestVoteResp,
		Term: n.currentTerm,
		To:   msg.From,
	}
	if msg.Term < n.currentTerm {
		n.send(resp)
		return
	}

	myLastTerm := n.lastLogTerm()
	myLastIdx := n.lastLogIndex()
	upToDate := msg.LastLogTerm > myLastTerm || (msg.LastLogTerm == myLastTerm && msg.LastLogIndex >= myLastIdx)

	if (n.votedFor == -1 || n.votedFor == msg.From) && upToDate {
		n.votedFor = msg.From
		_ = n.persistHardState()
		n.resetElectionTimer()
		resp.VoteGranted = true
	}
	n.send(resp)
}

func (n *Node) handleRequestVoteResp(msg Message) {
	if n.role != RoleCandidate || msg.Term != n.currentTerm {
		return
	}
	if msg.VoteGranted {
		n.votes[msg.From] = true
		if len(n.votes) >= n.quorum() {
			n.becomeLeader()
		}
	}
}

// Propose appends a single command to the leader's log and replicates it.
func (n *Node) Propose(cmd []byte) (uint64, uint64, error) {
	idxs, term, err := n.ProposeBatch([][]byte{cmd})
	if err != nil {
		return 0, 0, err
	}
	return idxs[0], term, nil
}

// ProposeBatch appends a batch of commands in a single WAL group-commit fsync
// and replicates them in one AppendEntries round.
func (n *Node) ProposeBatch(cmds [][]byte) ([]uint64, uint64, error) {
	if n.role != RoleLeader {
		return nil, 0, ErrNotLeader
	}
	if len(cmds) == 0 {
		return nil, n.currentTerm, nil
	}

	base := n.lastLogIndex()
	entries := make([]LogEntry, len(cmds))
	indices := make([]uint64, len(cmds))
	for i, c := range cmds {
		cp := make([]byte, len(c))
		copy(cp, c)
		idx := base + uint64(i) + 1
		entries[i] = LogEntry{
			Index:   idx,
			Term:    n.currentTerm,
			Command: cp,
		}
		indices[i] = idx
	}

	if err := n.persistRecord(WALRecord{
		Type:    WALEntries,
		Entries: entries,
	}); err != nil {
		return nil, 0, err
	}

	for _, e := range entries {
		n.appendLogMemory(e)
	}
	n.matchIndex[n.cfg.ID] = n.lastLogIndex()
	n.nextIndex[n.cfg.ID] = n.lastLogIndex() + 1

	if len(n.cfg.Peers) == 1 {
		n.commitIndex = n.lastLogIndex()
	} else {
		n.broadcastAppendEntries(0)
	}
	return indices, n.currentTerm, nil
}

// RequestLinearizableRead initiates a ReadIndex quorum check on the leader.
// Requires the leader to have committed an entry in CurrentTerm (Raft Section 8)
// unless AllowStaleLeaderReads ablation flag is enabled.
func (n *Node) RequestLinearizableRead() (uint64, bool, error) {
	if n.role != RoleLeader {
		return 0, false, ErrNotLeader
	}
	if n.cfg.AllowStaleLeaderReads || len(n.cfg.Peers) == 1 {
		return 0, true, nil
	}
	commitTerm, ok := n.termAt(n.commitIndex)
	if !ok || commitTerm != n.currentTerm {
		return 0, false, ErrNotLeader
	}
	n.nextReadSeq++
	seq := n.nextReadSeq
	n.pendingReads[seq] = &readRequest{
		seq:         seq,
		commitIndex: n.commitIndex,
		acks:        map[int]bool{n.cfg.ID: true},
	}
	n.broadcastAppendEntries(seq)
	return seq, false, nil
}

// IsReadConfirmed returns true once the ReadIndex quorum has acknowledged seq
// and the local state machine has applied through the read's commit index.
func (n *Node) IsReadConfirmed(seq uint64) bool {
	if n.role != RoleLeader {
		return false
	}
	req, ok := n.pendingReads[seq]
	if !ok {
		return false
	}
	if req.confirmed && n.lastApplied >= req.commitIndex {
		delete(n.pendingReads, seq)
		return true
	}
	return false
}

func (n *Node) broadcastAppendEntries(readSeq uint64) {
	for _, peer := range n.cfg.Peers {
		if peer == n.cfg.ID {
			continue
		}
		n.sendAppendEntriesTo(peer, readSeq)
	}
}

func (n *Node) sendAppendEntriesTo(peer int, readSeq uint64) {
	nextIdx := n.nextIndex[peer]
	if nextIdx <= n.snapshot.LastIncludedIndex {
		n.send(Message{
			Type:          MsgInstallSnapshot,
			Term:          n.currentTerm,
			To:            peer,
			SnapshotIndex: n.snapshot.LastIncludedIndex,
			SnapshotTerm:  n.snapshot.LastIncludedTerm,
			SnapshotData:  n.snapshot.Data,
		})
		return
	}

	prevIdx := nextIdx - 1
	prevTerm, _ := n.termAt(prevIdx)

	var entries []LogEntry
	lastIdx := n.lastLogIndex()
	if nextIdx <= lastIdx {
		start := int(nextIdx - n.snapshot.LastIncludedIndex - 1)
		if start < 0 {
			start = 0
		}
		end := len(n.log)
		if end-start > 64 {
			end = start + 64
		}
		entries = make([]LogEntry, end-start)
		copy(entries, n.log[start:end])
	}

	n.send(Message{
		Type:         MsgAppendEntries,
		Term:         n.currentTerm,
		To:           peer,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
		ReadSeq:      readSeq,
	})
}

func (n *Node) handleAppendEntries(msg Message) {
	resp := Message{
		Type:    MsgAppendEntriesResp,
		Term:    n.currentTerm,
		To:      msg.From,
		ReadSeq: msg.ReadSeq,
	}
	if msg.Term < n.currentTerm {
		n.send(resp)
		return
	}

	if n.role != RoleFollower || n.leaderID != msg.From {
		n.role = RoleFollower
		n.leaderID = msg.From
	}
	n.resetElectionTimer()

	if msg.PrevLogIndex > n.lastLogIndex() {
		resp.ConflictIndex = n.lastLogIndex() + 1
		n.send(resp)
		return
	}

	if msg.PrevLogIndex > 0 {
		prevTerm, ok := n.termAt(msg.PrevLogIndex)
		if !ok {
			resp.Success = true
			resp.MatchIndex = n.snapshot.LastIncludedIndex
			n.send(resp)
			return
		}
		if prevTerm != msg.PrevLogTerm {
			resp.ConflictTerm = prevTerm
			ci := msg.PrevLogIndex
			for ci > n.snapshot.LastIncludedIndex+1 {
				t, ok := n.termAt(ci - 1)
				if !ok || t != prevTerm {
					break
				}
				ci--
			}
			resp.ConflictIndex = ci
			n.send(resp)
			return
		}
	}

	var toAppend []LogEntry
	for i, e := range msg.Entries {
		if e.Index <= n.snapshot.LastIncludedIndex {
			continue
		}
		existingTerm, ok := n.termAt(e.Index)
		if ok && existingTerm != e.Term {
			n.truncateAfterMemory(e.Index - 1)
			_ = n.persistRecord(WALRecord{
				Type:          WALTruncate,
				TruncateAfter: e.Index - 1,
			})
			toAppend = append(toAppend, msg.Entries[i:]...)
			break
		}
		if !ok {
			toAppend = append(toAppend, msg.Entries[i:]...)
			break
		}
	}

	if len(toAppend) > 0 {
		if err := n.persistRecord(WALRecord{
			Type:    WALEntries,
			Entries: toAppend,
		}); err != nil {
			n.send(resp)
			return
		}
		for _, e := range toAppend {
			n.appendLogMemory(e)
		}
	}

	// Raft Figure 2 Receiver Rule 5: commitIndex = min(leaderCommit, lastNewIndex).
	// Using lastMatchedIndex (never n.lastLogIndex()) prevents committing stale
	// unmatched trailing entries from a prior term.
	lastMatchedIndex := msg.PrevLogIndex + uint64(len(msg.Entries))
	if msg.LeaderCommit > n.commitIndex {
		if msg.LeaderCommit < lastMatchedIndex {
			n.commitIndex = msg.LeaderCommit
		} else if lastMatchedIndex > n.commitIndex {
			n.commitIndex = lastMatchedIndex
		}
	}

	resp.Success = true
	resp.MatchIndex = lastMatchedIndex
	n.send(resp)
}

func (n *Node) handleAppendEntriesResp(msg Message) {
	if n.role != RoleLeader || msg.Term != n.currentTerm {
		return
	}

	if msg.Success {
		if msg.MatchIndex > n.matchIndex[msg.From] {
			n.matchIndex[msg.From] = msg.MatchIndex
		}
		if msg.MatchIndex+1 > n.nextIndex[msg.From] {
			n.nextIndex[msg.From] = msg.MatchIndex + 1
		}
		n.advanceCommitIndex()

		if msg.ReadSeq > 0 {
			if req, ok := n.pendingReads[msg.ReadSeq]; ok {
				req.acks[msg.From] = true
				if len(req.acks) >= n.quorum() {
					req.confirmed = true
					if msg.ReadSeq > n.confirmedReadSeq {
						n.confirmedReadSeq = msg.ReadSeq
					}
				}
			}
		}
		return
	}

	if msg.ConflictTerm > 0 {
		found := uint64(0)
		for i := len(n.log) - 1; i >= 0; i-- {
			if n.log[i].Term == msg.ConflictTerm {
				found = n.log[i].Index
				break
			}
		}
		if found > 0 {
			n.nextIndex[msg.From] = found + 1
		} else if msg.ConflictIndex > 0 {
			n.nextIndex[msg.From] = msg.ConflictIndex
		}
	} else if msg.ConflictIndex > 0 {
		n.nextIndex[msg.From] = msg.ConflictIndex
	} else if n.nextIndex[msg.From] > 1 {
		n.nextIndex[msg.From]--
	}
	if n.nextIndex[msg.From] < 1 {
		n.nextIndex[msg.From] = 1
	}
}

func (n *Node) advanceCommitIndex() {
	matches := make([]uint64, 0, len(n.cfg.Peers))
	for _, peer := range n.cfg.Peers {
		matches = append(matches, n.matchIndex[peer])
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	majorityIdx := matches[n.quorum()-1]
	if majorityIdx > n.commitIndex {
		if term, ok := n.termAt(majorityIdx); ok && term == n.currentTerm {
			n.commitIndex = majorityIdx
		}
	}
}

func (n *Node) handleInstallSnapshot(msg Message) {
	resp := Message{
		Type: MsgInstallSnapshotResp,
		Term: n.currentTerm,
		To:   msg.From,
	}
	if msg.Term < n.currentTerm {
		n.send(resp)
		return
	}
	n.role = RoleFollower
	n.leaderID = msg.From
	n.resetElectionTimer()

	if msg.SnapshotIndex <= n.snapshot.LastIncludedIndex || msg.SnapshotIndex <= n.commitIndex {
		resp.MatchIndex = n.commitIndex
		n.send(resp)
		return
	}

	snap := Snapshot{
		LastIncludedIndex: msg.SnapshotIndex,
		LastIncludedTerm:  msg.SnapshotTerm,
		Data:              append([]byte(nil), msg.SnapshotData...),
	}
	if n.sm != nil {
		if err := n.sm.Restore(snap.Data); err != nil {
			n.send(resp)
			return
		}
	}

	n.snapshot = snap
	n.compactLogMemory(snap.LastIncludedIndex)
	if n.commitIndex < snap.LastIncludedIndex {
		n.commitIndex = snap.LastIncludedIndex
	}
	if n.lastApplied < snap.LastIncludedIndex {
		n.lastApplied = snap.LastIncludedIndex
	}
	n.SnapshotsInstalled++
	_ = n.rewriteCompactedWAL()

	resp.MatchIndex = n.snapshot.LastIncludedIndex
	n.send(resp)
}

func (n *Node) handleInstallSnapshotResp(msg Message) {
	if n.role != RoleLeader || msg.Term != n.currentTerm {
		return
	}
	if msg.MatchIndex > n.matchIndex[msg.From] {
		n.matchIndex[msg.From] = msg.MatchIndex
	}
	if msg.MatchIndex+1 > n.nextIndex[msg.From] {
		n.nextIndex[msg.From] = msg.MatchIndex + 1
	}
}

func (n *Node) applyCommitted() {
	for n.lastApplied < n.commitIndex {
		next := n.lastApplied + 1
		e, ok := n.entryAt(next)
		if !ok {
			break
		}
		var res []byte
		if len(e.Command) > 0 && n.sm != nil {
			res = n.sm.Apply(e.Index, e.Term, e.Command)
		}
		n.lastApplied = next
		n.AppliedCount++
		if n.OnApply != nil {
			n.OnApply(AppliedResult{
				Index:  e.Index,
				Term:   e.Term,
				Result: res,
			})
		}
	}

	if n.cfg.SnapshotThreshold > 0 && n.sm != nil &&
		n.lastApplied > n.snapshot.LastIncludedIndex &&
		n.lastApplied-n.snapshot.LastIncludedIndex >= n.cfg.SnapshotThreshold {
		_ = n.compactTo(n.lastApplied)
	}
}

func (n *Node) compactTo(index uint64) error {
	term, ok := n.termAt(index)
	if !ok {
		return nil
	}
	data, err := n.sm.Snapshot()
	if err != nil {
		return err
	}
	n.snapshot = Snapshot{
		LastIncludedIndex: index,
		LastIncludedTerm:  term,
		Data:              data,
	}
	n.compactLogMemory(index)
	n.SnapshotsTaken++
	return n.rewriteCompactedWAL()
}

func (n *Node) rewriteCompactedWAL() error {
	var payloads [][]byte
	hs, err := json.Marshal(WALRecord{
		Type:     WALHardState,
		Term:     n.currentTerm,
		VotedFor: n.votedFor,
	})
	if err != nil {
		return err
	}
	payloads = append(payloads, hs)

	if n.snapshot.LastIncludedIndex > 0 {
		snapCopy := n.snapshot
		sb, err := json.Marshal(WALRecord{
			Type:     WALSnapshot,
			Snapshot: &snapCopy,
		})
		if err != nil {
			return err
		}
		payloads = append(payloads, sb)
	}

	if len(n.log) > 0 {
		eb, err := json.Marshal(WALRecord{
			Type:    WALEntries,
			Entries: n.log,
		})
		if err != nil {
			return err
		}
		payloads = append(payloads, eb)
	}
	return n.wal.Rewrite(payloads)
}
