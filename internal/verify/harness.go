package verify

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Eljo-M/simledger/internal/ledger"
	"github.com/Eljo-M/simledger/internal/raft"
	"github.com/Eljo-M/simledger/internal/sim"
)

// BugKind selects an optional intentional distributed-ledger bug for the
// ablation suite comparing naive unit tests vs. SimLedger DST.
type BugKind string

const (
	BugNone                     BugKind = "none"
	BugDuplicateDebitOnFailover BugKind = "duplicate-debit-failover"
	BugTornWALFrame             BugKind = "torn-wal-frame"
	BugNonIdempotentReplay      BugKind = "non-idempotent-replay"
	BugSplitBrainStaleRead      BugKind = "split-brain-stale-read"
	BugOutboxDualWriteMismatch  BugKind = "outbox-dual-write"
)

// AllAblationBugs returns the 5 classic distributed-ledger bugs in order.
func AllAblationBugs() []BugKind {
	return []BugKind{
		BugDuplicateDebitOnFailover,
		BugTornWALFrame,
		BugNonIdempotentReplay,
		BugSplitBrainStaleRead,
		BugOutboxDualWriteMismatch,
	}
}

// RunConfig configures a single deterministic simulation run.
type RunConfig struct {
	Seed        uint64
	ProfileName string
	Nodes       int
	ActiveTicks int
	HealTicks   int
	Bug         BugKind
}

// DefaultRunConfig returns the standard Nemesis simulation parameters.
func DefaultRunConfig(seed uint64) RunConfig {
	return RunConfig{
		Seed:        seed,
		ProfileName: "nemesis",
		Nodes:       3,
		ActiveTicks: 220,
		HealTicks:   280,
		Bug:         BugNone,
	}
}

// SimResult summarizes the outcome and metrics of a single seeded simulation.
type SimResult struct {
	Seed            uint64
	Profile         string
	Bug             BugKind
	Passed          bool
	Violation       string
	OpsProposed     int
	OpsCommitted    int
	ReadsVerified   int
	RepairsExecuted int
	TornWALBytes    int64
	Partitions      int
	Crashes         int
	Restarts        int
	SnapshotsTaken  uint64
	Events          []sim.FaultEvent
}

type inflightWrite struct {
	opID       int
	raftIndex  uint64
	invokeTick int
	accountID  string
	leaderID   int
	term       uint64
	done       bool
}

type inflightRead struct {
	opID       int
	readSeq    uint64
	leaderID   int
	term       uint64
	invokeTick int
	accountID  string
}

type paymentFlow struct {
	key        string
	from       string
	to         string
	amount     int64
	hash       string
	stage      int // 0=need_claim, 1=need_pending_ext, 2=need_charge, 3=need_complete, 4=done
	extRef     string
	extSuccess bool
}

// RunSimulation executes one completely deterministic, single-threaded
// simulation of a multi-node Raft + CRC32C WAL + Double-Entry Ledger cluster.
func RunSimulation(cfg RunConfig) SimResult {
	if cfg.Nodes < 3 {
		cfg.Nodes = 3
	}
	if cfg.ActiveTicks <= 0 {
		cfg.ActiveTicks = 220
	}
	if cfg.HealTicks <= 0 {
		cfg.HealTicks = 280
	}
	if cfg.ProfileName == "" {
		cfg.ProfileName = "nemesis"
	}

	profile := sim.ProfileByName(cfg.ProfileName)
	masterRng := sim.NewRand(cfg.Seed)
	clk := sim.NewSimClock()
	net := sim.NewSimNetwork(clk, sim.NewRand(masterRng.Uint64()), profile)

	peers := make([]int, cfg.Nodes)
	for i := 0; i < cfg.Nodes; i++ {
		peers[i] = i + 1
	}

	nemesis := sim.NewNemesis(sim.NewRand(masterRng.Uint64()), profile, peers, clk, net)
	proc := ledger.NewExternalProcessor(sim.NewRand(masterRng.Uint64()), 0.12, 0.25)

	storages := make(map[int]*sim.SimStorage, cfg.Nodes)
	nodes := make(map[int]*raft.Node, cfg.Nodes)
	engines := make(map[int]*ledger.Engine, cfg.Nodes)
	crashed := make(map[int]bool, cfg.Nodes)
	leadersPerTerm := make(map[uint64]map[int]bool)

	bugFlags := ledger.BugFlags{
		DuplicateDebitOnFailover: cfg.Bug == BugDuplicateDebitOnFailover,
		NonIdempotentReplay:      cfg.Bug == BugNonIdempotentReplay,
		OutboxDualWriteMismatch:  cfg.Bug == BugOutboxDualWriteMismatch,
	}

	makeNode := func(id int) (*raft.Node, *ledger.Engine, error) {
		rcfg := raft.DefaultConfig(id, peers)
		rcfg.SnapshotThreshold = 40
		rcfg.DisableWALCRC = cfg.Bug == BugTornWALFrame
		rcfg.AllowStaleLeaderReads = cfg.Bug == BugSplitBrainStaleRead
		eng := ledger.NewEngine(bugFlags)
		n, err := raft.NewNode(rcfg, clk, net, storages[id], sim.NewRand(masterRng.Uint64()), eng)
		return n, eng, err
	}

	for _, id := range peers {
		storages[id] = sim.NewSimStorage()
		n, eng, err := makeNode(id)
		if err != nil {
			return SimResult{Seed: cfg.Seed, Profile: cfg.ProfileName, Bug: cfg.Bug, Passed: false, Violation: err.Error()}
		}
		nodes[id] = n
		engines[id] = eng
	}

	res := SimResult{
		Seed:    cfg.Seed,
		Profile: cfg.ProfileName,
		Bug:     cfg.Bug,
	}

	accounts := []string{"acct-0", "acct-1", "acct-2", "acct-3"}
	accountsInitialized := false

	var history []HistoryOp
	var pendingWrites []*inflightWrite
	var pendingReads []*inflightRead
	var flows []*paymentFlow
	var lastTransferRaw []byte
	nextOpID := 1
	nextKeyID := 1

	recordLeader := func(n *raft.Node) {
		if n.Role() == raft.RoleLeader {
			t := n.Term()
			if leadersPerTerm[t] == nil {
				leadersPerTerm[t] = make(map[int]bool)
			}
			leadersPerTerm[t][n.ID()] = true
		}
	}

	findLeaders := func() []*raft.Node {
		var out []*raft.Node
		for _, id := range peers {
			if !crashed[id] && nodes[id] != nil && nodes[id].Role() == raft.RoleLeader {
				out = append(out, nodes[id])
			}
		}
		return out
	}

	primaryLeader := func() *raft.Node {
		var best *raft.Node
		for _, l := range findLeaders() {
			if best == nil || l.Term() > best.Term() {
				best = l
			}
		}
		return best
	}

	totalTicks := cfg.ActiveTicks + cfg.HealTicks
	for tick := 0; tick < totalTicks; tick++ {
		clk.Advance(10)
		healOnly := tick >= cfg.ActiveTicks

		if accountsInitialized {
			nemesis.Step(tick, healOnly,
				func(victim int) {
					crashed[victim] = true
					if nodes[victim] != nil {
						_ = nodes[victim].Close()
					}
					storages[victim].Crash(masterRng, profile.TornWriteProb)
					if masterRng.Chance(profile.TornWriteProb) {
						storages[victim].InjectTornTail("raft.wal", []byte{
							0x53, 0x4C, 0x57, 0x41, 0x00, 0x00, 0x00, 0x18,
							0xBA, 0xAD, 0xF0, 0x0D, '{', '"', 't', 'y', '"', ':',
						})
					}
				},
				func(victim int) {
					crashed[victim] = false
					n, eng, err := makeNode(victim)
					if err != nil {
						res.Violation = fmt.Sprintf("restart node %d failed: %v", victim, err)
						return
					}
					nodes[victim] = n
					engines[victim] = eng
					torn, _, _ := n.WALStats()
					res.TornWALBytes += torn
					if cfg.Bug == BugNonIdempotentReplay && len(lastTransferRaw) > 0 {
						eng.ForceReplayForAblation(n.LastApplied(), n.Term(), lastTransferRaw)
					}
				},
			)
		}
		if res.Violation != "" {
			break
		}

		for _, id := range peers {
			if crashed[id] || nodes[id] == nil {
				continue
			}
			nodes[id].Tick()
			recordLeader(nodes[id])
		}

		if err := CheckStepInvariants(nodes, engines, crashed, leadersPerTerm); err != nil {
			res.Violation = err.Error()
			break
		}

		// Record completed writes ONLY when the exact (index, term) entry applied.
		for _, pw := range pendingWrites {
			if pw.done {
				continue
			}
			for _, id := range peers {
				if crashed[id] || nodes[id] == nil || nodes[id].LastApplied() < pw.raftIndex {
					continue
				}
				e, ok := nodes[id].LogEntryAt(pw.raftIndex)
				if ok && e.Term != pw.term {
					// Overwritten in a later term; original proposal did not commit.
					pw.done = true
					break
				}
				if ok && e.Term == pw.term {
					pw.done = true
					res.OpsCommitted++
					acct, _ := engines[id].AccountBalance(pw.accountID)
					history = append(history, HistoryOp{
						OpID:            pw.opID,
						Kind:            "WRITE",
						AccountID:       pw.accountID,
						InvokeTick:      pw.invokeTick,
						ReturnTick:      tick,
						AppliedIndex:    pw.raftIndex,
						ObservedBalance: acct.Balance,
						LeaderID:        pw.leaderID,
						Term:            pw.term,
					})
					break
				}
			}
		}

		var stillPendingReads []*inflightRead
		for _, pr := range pendingReads {
			if crashed[pr.leaderID] || nodes[pr.leaderID] == nil || nodes[pr.leaderID].Role() != raft.RoleLeader {
				continue
			}
			if nodes[pr.leaderID].IsReadConfirmed(pr.readSeq) {
				acct, _ := engines[pr.leaderID].AccountBalance(pr.accountID)
				history = append(history, HistoryOp{
					OpID:            pr.opID,
					Kind:            "READ",
					AccountID:       pr.accountID,
					InvokeTick:      pr.invokeTick,
					ReturnTick:      tick,
					AppliedIndex:    nodes[pr.leaderID].LastApplied(),
					ObservedBalance: acct.Balance,
					LeaderID:        pr.leaderID,
					Term:            pr.term,
				})
				res.ReadsVerified++
			} else {
				stillPendingReads = append(stillPendingReads, pr)
			}
		}
		pendingReads = stillPendingReads

		leader := primaryLeader()
		if leader == nil {
			continue
		}

		if !accountsInitialized {
			var cmds [][]byte
			for _, acct := range accounts {
				b, _ := ledger.EncodeCommand(ledger.Command{
					Op:             ledger.OpCreateAccount,
					AccountID:      acct,
					InitialBalance: 100000,
				})
				cmds = append(cmds, b)
			}
			if _, _, err := leader.ProposeBatch(cmds); err == nil {
				accountsInitialized = true
			}
			continue
		}

		if !healOnly {
			// 1. Issue linearizable reads against every node that believes it is leader.
			if tick%9 == 0 {
				for _, candLeader := range findLeaders() {
					acctID := accounts[masterRng.Intn(len(accounts))]
					readSeq, imm, err := candLeader.RequestLinearizableRead()
					if err != nil {
						continue
					}
					opID := nextOpID
					nextOpID++
					if imm {
						acct, _ := engines[candLeader.ID()].AccountBalance(acctID)
						history = append(history, HistoryOp{
							OpID:            opID,
							Kind:            "READ",
							AccountID:       acctID,
							InvokeTick:      tick,
							ReturnTick:      tick,
							AppliedIndex:    candLeader.LastApplied(),
							ObservedBalance: acct.Balance,
							LeaderID:        candLeader.ID(),
							Term:            candLeader.Term(),
						})
						res.ReadsVerified++
					} else {
						pendingReads = append(pendingReads, &inflightRead{
							opID:       opID,
							readSeq:    readSeq,
							leaderID:   candLeader.ID(),
							term:       candLeader.Term(),
							invokeTick: tick,
							accountID:  acctID,
						})
					}
				}
			}

			// 2. Drive idempotent external payment flows and client retries.
			if tick%7 == 0 && len(flows) < 20 {
				fromIdx := masterRng.Intn(len(accounts))
				toIdx := (fromIdx + 1 + masterRng.Intn(len(accounts)-1)) % len(accounts)
				amt := int64(500 + masterRng.Intn(2500))
				key := fmt.Sprintf("idemp-%d-%03d", cfg.Seed%1000, nextKeyID)
				nextKeyID++
				flows = append(flows, &paymentFlow{
					key:    key,
					from:   accounts[fromIdx],
					to:     accounts[toIdx],
					amount: amt,
					hash:   ledger.RequestFingerprint(accounts[fromIdx], accounts[toIdx], amt),
				})
			}

			if tick%5 == 0 && len(flows) > 0 {
				fl := flows[masterRng.Intn(len(flows))]
				switch fl.stage {
				case 0:
					if cfg.Bug == BugOutboxDualWriteMismatch {
						proc.Charge(fl.key, fl.amount)
						fl.stage = 4
						break
					}
					b, _ := ledger.EncodeCommand(ledger.Command{
						Op:             ledger.OpIdempClaim,
						IdempotencyKey: fl.key,
						RequestHash:    fl.hash,
						FromAccount:    fl.from,
						ToAccount:      fl.to,
						Amount:         fl.amount,
					})
					if idx, term, err := leader.Propose(b); err == nil {
						res.OpsProposed++
						fl.stage = 1
						pendingWrites = append(pendingWrites, &inflightWrite{
							opID: nextOpID, raftIndex: idx, invokeTick: tick,
							accountID: fl.from, leaderID: leader.ID(), term: term,
						})
						nextOpID++
					}
				case 1:
					b, _ := ledger.EncodeCommand(ledger.Command{
						Op:             ledger.OpIdempMarkPendingExt,
						IdempotencyKey: fl.key,
					})
					if idx, term, err := leader.Propose(b); err == nil {
						res.OpsProposed++
						fl.stage = 2
						pendingWrites = append(pendingWrites, &inflightWrite{
							opID: nextOpID, raftIndex: idx, invokeTick: tick,
							accountID: fl.from, leaderID: leader.ID(), term: term,
						})
						nextOpID++
					}
				case 2:
					// Only invoke external processor after PENDING_EXTERNAL is durably committed.
					rec, exists := engines[leader.ID()].IdempotencyRecords()[fl.key]
					if exists && rec.State == ledger.IdempPendingExternal {
						ch, timedOut := proc.Charge(fl.key, fl.amount)
						if !timedOut {
							fl.extRef = ch.ExternalRef
							fl.extSuccess = ch.Status == ledger.ExtSettled
							fl.stage = 3
						}
					}
				case 3:
					b, _ := ledger.EncodeCommand(ledger.Command{
						Op:             ledger.OpIdempComplete,
						IdempotencyKey: fl.key,
						ExternalRef:    fl.extRef,
						Success:        fl.extSuccess,
						FailureReason:  "declined",
					})
					if idx, term, err := leader.Propose(b); err == nil {
						res.OpsProposed++
						fl.stage = 4
						lastTransferRaw = b
						pendingWrites = append(pendingWrites, &inflightWrite{
							opID: nextOpID, raftIndex: idx, invokeTick: tick,
							accountID: fl.from, leaderID: leader.ID(), term: term,
						})
						nextOpID++
					}
				case 4:
					b, _ := ledger.EncodeCommand(ledger.Command{
						Op:             ledger.OpIdempClaim,
						IdempotencyKey: fl.key,
						RequestHash:    fl.hash,
						FromAccount:    fl.from,
						ToAccount:      fl.to,
						Amount:         fl.amount,
					})
					if _, _, err := leader.Propose(b); err == nil {
						res.OpsProposed++
					}
				}
			}

			// 3. Direct idempotent transfers.
			if tick%11 == 0 {
				fromIdx := masterRng.Intn(len(accounts))
				toIdx := (fromIdx + 1) % len(accounts)
				amt := int64(200 + masterRng.Intn(800))
				key := fmt.Sprintf("tx-%d-%03d", cfg.Seed%1000, nextKeyID)
				nextKeyID++
				cmd := ledger.Command{
					Op:             ledger.OpTransfer,
					TransferID:     "t-" + key,
					FromAccount:    accounts[fromIdx],
					ToAccount:      accounts[toIdx],
					Amount:         amt,
					IdempotencyKey: key,
					RequestHash:    ledger.RequestFingerprint(accounts[fromIdx], accounts[toIdx], amt),
				}
				b, _ := ledger.EncodeCommand(cmd)
				if idx, term, err := leader.Propose(b); err == nil {
					res.OpsProposed++
					lastTransferRaw = b
					pendingWrites = append(pendingWrites, &inflightWrite{
						opID: nextOpID, raftIndex: idx, invokeTick: tick,
						accountID: cmd.FromAccount, leaderID: leader.ID(), term: term,
					})
					nextOpID++
				}
			}
		}

		// 4. Periodic async reconciliation & write-repair during heal phase.
		if healOnly && tick >= cfg.ActiveTicks+10 && (tick-cfg.ActiveTicks)%12 == 0 {
			drifts := ledger.Reconcile(engines[leader.ID()], proc)
			var repairs [][]byte
			for _, d := range drifts {
				if d.Repairable && d.RepairCmd != nil {
					b, _ := ledger.EncodeCommand(*d.RepairCmd)
					repairs = append(repairs, b)
				}
			}
			if len(repairs) > 0 {
				if _, _, err := leader.ProposeBatch(repairs); err == nil {
					res.RepairsExecuted += len(repairs)
				}
			} else if tick >= cfg.ActiveTicks+25 && len(drifts) == 0 {
				targetIdx := leader.CommitIndex()
				allCaughtUp := targetIdx > 0 && leader.LastApplied() == targetIdx
				for _, id := range peers {
					if crashed[id] || nodes[id] == nil || nodes[id].LastApplied() != targetIdx {
						allCaughtUp = false
						break
					}
				}
				if allCaughtUp {
					break
				}
			}
		}
	}

	if res.Violation == "" {
		if err := CheckLinearizability(history); err != nil {
			res.Violation = err.Error()
		}
	}
	if res.Violation == "" {
		if err := CheckFinalConvergence(nodes, engines, proc); err != nil {
			res.Violation = err.Error()
		}
	}

	for _, id := range peers {
		if nodes[id] != nil {
			res.SnapshotsTaken += nodes[id].SnapshotsTaken
			_ = nodes[id].Close()
		}
	}

	res.Passed = res.Violation == ""
	res.Partitions = nemesis.Partitions
	res.Crashes = nemesis.Crashes
	res.Restarts = nemesis.Restarts
	res.Events = nemesis.Events
	return res
}

// AblationResult compares naive single-node happy-path unit testing against
// SimLedger DST for one injected bug.
type AblationResult struct {
	Bug             BugKind
	NaiveUnitCaught bool
	DSTCaught       bool
	SeedsTested     int
	SeedsFailed     int
	FirstFailSeed   uint64
	SampleViolation string
}

// RunNaiveUnitTest executes a standard happy-path single-node unit test (no
// failovers, no torn crashes, no network partitions) with bug enabled.
func RunNaiveUnitTest(bug BugKind) error {
	eng := ledger.NewEngine(ledger.BugFlags{
		DuplicateDebitOnFailover: bug == BugDuplicateDebitOnFailover,
		NonIdempotentReplay:      bug == BugNonIdempotentReplay,
		OutboxDualWriteMismatch:  bug == BugOutboxDualWriteMismatch,
	})
	mustApply := func(idx uint64, cmd ledger.Command) ledger.CommandResult {
		b, _ := ledger.EncodeCommand(cmd)
		raw := eng.Apply(idx, 1, b)
		var r ledger.CommandResult
		_ = json.Unmarshal(raw, &r)
		return r
	}
	mustApply(1, ledger.Command{Op: ledger.OpCreateAccount, AccountID: "a", InitialBalance: 10000})
	mustApply(2, ledger.Command{Op: ledger.OpCreateAccount, AccountID: "b", InitialBalance: 0})
	key := "naive-key-1"
	hash := ledger.RequestFingerprint("a", "b", 1000)
	if r := mustApply(3, ledger.Command{Op: ledger.OpIdempClaim, IdempotencyKey: key, RequestHash: hash, FromAccount: "a", ToAccount: "b", Amount: 1000}); !r.OK {
		return fmt.Errorf("claim failed: %s", r.Error)
	}
	if r := mustApply(4, ledger.Command{Op: ledger.OpIdempClaim, IdempotencyKey: key, RequestHash: hash, FromAccount: "a", ToAccount: "b", Amount: 1000}); !r.OK || !r.Idempotent {
		return fmt.Errorf("retry failed: %+v", r)
	}
	if r := mustApply(5, ledger.Command{Op: ledger.OpIdempMarkPendingExt, IdempotencyKey: key}); !r.OK {
		return fmt.Errorf("mark pending failed: %s", r.Error)
	}
	if r := mustApply(6, ledger.Command{Op: ledger.OpIdempComplete, IdempotencyKey: key, ExternalRef: "ext-1", Success: true}); !r.OK {
		return fmt.Errorf("complete failed: %s", r.Error)
	}
	return eng.CheckInvariants()
}

// RunAblationSuite runs all 5 classic distributed-ledger bugs through both
// naive unit tests and SimLedger DST.
func RunAblationSuite(seedsPerBug int) []AblationResult {
	if seedsPerBug < 10 {
		seedsPerBug = 10
	}
	bugs := AllAblationBugs()
	results := make([]AblationResult, 0, len(bugs))
	for _, bug := range bugs {
		naiveErr := RunNaiveUnitTest(bug)
		ar := AblationResult{
			Bug:             bug,
			NaiveUnitCaught: naiveErr != nil,
			SeedsTested:     seedsPerBug,
		}
		for s := uint64(1); s <= uint64(seedsPerBug); s++ {
			cfg := DefaultRunConfig(10000 + s)
			cfg.Bug = bug
			out := RunSimulation(cfg)
			if !out.Passed {
				ar.SeedsFailed++
				if !ar.DSTCaught {
					ar.DSTCaught = true
					ar.FirstFailSeed = cfg.Seed
					ar.SampleViolation = trimViolation(out.Violation)
				}
			}
		}
		results = append(results, ar)
	}
	return results
}

func trimViolation(v string) string {
	v = strings.TrimSpace(v)
	if len(v) > 140 {
		return v[:137] + "..."
	}
	return v
}
