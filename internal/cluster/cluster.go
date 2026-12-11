package cluster

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/Eljo-M/simledger/internal/ledger"
	"github.com/Eljo-M/simledger/internal/raft"
	"github.com/Eljo-M/simledger/internal/sim"
)

type proposeReq struct {
	cmds [][]byte
	done chan proposeResp
}

type proposeResp struct {
	indices []uint64
	term    uint64
	err     error
}

type waitCommit struct {
	index uint64
	ch    chan struct{}
}

type replica struct {
	id        int
	dir       string
	node      *raft.Node
	eng       *ledger.Engine
	proposeCh chan proposeReq
	stopCh    chan struct{}
	stoppedCh chan struct{}
	mu        sync.Mutex
	role      raft.Role
	term      uint64
	lastApp   uint64
	waiters   map[uint64][]chan struct{}
	killed    bool
}

// LocalCluster runs a real multi-node Raft + CRC32C WAL + Ledger cluster over
// local TCP sockets and fsynced disk storage.
type LocalCluster struct {
	baseDir  string
	peers    []int
	clock    *sim.RealClock
	net      *sim.TCPNetwork
	replicas map[int]*replica
	mu       sync.Mutex
}

// Start creates and launches a real local TCP + disk cluster with numNodes replicas.
func Start(baseDir string, numNodes int) (*LocalCluster, error) {
	if numNodes < 1 {
		numNodes = 3
	}
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return nil, err
	}
	peers := make([]int, numNodes)
	for i := 0; i < numNodes; i++ {
		peers[i] = i + 1
	}

	tn, err := sim.NewTCPNetwork(peers)
	if err != nil {
		return nil, err
	}
	clk := sim.NewRealClock()

	c := &LocalCluster{
		baseDir:  baseDir,
		peers:    peers,
		clock:    clk,
		net:      tn,
		replicas: make(map[int]*replica, numNodes),
	}

	for _, id := range peers {
		if err := c.startReplica(id); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

func (c *LocalCluster) startReplica(id int) error {
	dir := filepath.Join(c.baseDir, fmt.Sprintf("node-%d", id))
	st, err := sim.NewRealStorage(dir)
	if err != nil {
		return err
	}
	cfg := raft.DefaultConfig(id, c.peers)
	cfg.ElectionMinMs = 120
	cfg.ElectionMaxMs = 240
	cfg.HeartbeatMs = 25
	cfg.SnapshotThreshold = 20000 // Keep high during throughput benchmarks

	eng := ledger.NewEngine(ledger.BugFlags{})
	node, err := raft.NewNode(cfg, c.clock, c.net, st, sim.NewRand(uint64(time.Now().UnixNano())+uint64(id)*7919), eng)
	if err != nil {
		return err
	}

	rep := &replica{
		id:        id,
		dir:       dir,
		node:      node,
		eng:       eng,
		proposeCh: make(chan proposeReq, 256),
		stopCh:    make(chan struct{}),
		stoppedCh: make(chan struct{}),
		waiters:   make(map[uint64][]chan struct{}),
	}

	node.OnApply = func(ar raft.AppliedResult) {
		rep.mu.Lock()
		rep.lastApp = ar.Index
		if chs, ok := rep.waiters[ar.Index]; ok {
			for _, ch := range chs {
				close(ch)
			}
			delete(rep.waiters, ar.Index)
		}
		rep.mu.Unlock()
	}

	c.mu.Lock()
	c.replicas[id] = rep
	c.mu.Unlock()

	go rep.run()
	return nil
}

func (r *replica) run() {
	defer close(r.stoppedCh)
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			_ = r.node.Close()
			return
		case req := <-r.proposeCh:
			indices, term, err := r.node.ProposeBatch(req.cmds)
			req.done <- proposeResp{indices: indices, term: term, err: err}
			r.node.Tick()
			r.syncStatus()
		case <-ticker.C:
			r.node.Tick()
			r.syncStatus()
		}
	}
}

func (r *replica) syncStatus() {
	r.mu.Lock()
	r.role = r.node.Role()
	r.term = r.node.Term()
	r.lastApp = r.node.LastApplied()
	r.mu.Unlock()
}

// WaitLeader blocks until a live leader is elected (optionally excluding excludeID).
func (c *LocalCluster) WaitLeader(timeout time.Duration, excludeID int) (int, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		var bestID int
		var bestTerm uint64
		for id, r := range c.replicas {
			if id == excludeID {
				continue
			}
			r.mu.Lock()
			if !r.killed && r.role == raft.RoleLeader && r.term >= bestTerm {
				bestTerm = r.term
				bestID = id
			}
			r.mu.Unlock()
		}
		c.mu.Unlock()
		if bestID != 0 {
			return bestID, nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return 0, errors.New("timed out waiting for leader")
}

// SubmitBatch proposes a batch of commands to the current leader and waits for
// Raft commit + state machine application.
func (c *LocalCluster) SubmitBatch(cmds [][]byte, timeout time.Duration) (time.Duration, error) {
	start := time.Now()
	leaderID, err := c.WaitLeader(timeout, 0)
	if err != nil {
		return 0, err
	}
	c.mu.Lock()
	rep := c.replicas[leaderID]
	c.mu.Unlock()

	respCh := make(chan proposeResp, 1)
	select {
	case rep.proposeCh <- proposeReq{cmds: cmds, done: respCh}:
	case <-time.After(timeout):
		return 0, errors.New("propose channel timeout")
	}

	var resp proposeResp
	select {
	case resp = <-respCh:
	case <-time.After(timeout):
		return 0, errors.New("propose response timeout")
	}
	if resp.err != nil {
		return 0, resp.err
	}
	if len(resp.indices) == 0 {
		return time.Since(start), nil
	}

	lastIdx := resp.indices[len(resp.indices)-1]
	waitCh := make(chan struct{})
	rep.mu.Lock()
	if rep.lastApp >= lastIdx {
		close(waitCh)
	} else {
		rep.waiters[lastIdx] = append(rep.waiters[lastIdx], waitCh)
	}
	rep.mu.Unlock()

	select {
	case <-waitCh:
		return time.Since(start), nil
	case <-time.After(timeout):
		return 0, fmt.Errorf("commit wait timeout at index %d", lastIdx)
	}
}

// KillNode abruptly stops a replica to benchmark real leader failover recovery.
func (c *LocalCluster) KillNode(id int) {
	c.mu.Lock()
	rep, ok := c.replicas[id]
	c.mu.Unlock()
	if !ok {
		return
	}
	rep.mu.Lock()
	if rep.killed {
		rep.mu.Unlock()
		return
	}
	rep.killed = true
	rep.mu.Unlock()
	close(rep.stopCh)
	<-rep.stoppedCh
}

// CheckAllInvariants checks ledger invariants on all live replicas.
func (c *LocalCluster) CheckAllInvariants() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, r := range c.replicas {
		r.mu.Lock()
		killed := r.killed
		r.mu.Unlock()
		if killed {
			continue
		}
		if err := r.eng.CheckInvariants(); err != nil {
			return fmt.Errorf("node %d: %w", id, err)
		}
	}
	return nil
}

// Close shuts down all replicas and closes the TCP network.
func (c *LocalCluster) Close() {
	c.mu.Lock()
	reps := make([]*replica, 0, len(c.replicas))
	for _, r := range c.replicas {
		reps = append(reps, r)
	}
	c.mu.Unlock()

	for _, r := range reps {
		r.mu.Lock()
		already := r.killed
		r.killed = true
		r.mu.Unlock()
		if !already {
			close(r.stopCh)
			<-r.stoppedCh
		}
	}
	_ = c.net.Close()
}

// BenchReport holds real measured throughput, latency percentiles, and failover recovery time.
type BenchReport struct {
	Nodes              int
	TotalOps           int
	BatchSize          int
	Elapsed            time.Duration
	TPS                float64
	P50LatencyMs       float64
	P99LatencyMs       float64
	P999LatencyMs      float64
	FailoverRecoveryMs float64
}

// RunBenchmark executes a real multi-node local TCP + fsynced disk benchmark
// measuring WAL group-commit TPS, p50/p99/p99.9 commit latency, and leader
// crash/failover recovery time.
func RunBenchmark(nodes, totalOps, batchSize int) (BenchReport, error) {
	if nodes < 1 {
		nodes = 3
	}
	if totalOps < 100 {
		totalOps = 1000
	}
	if batchSize < 1 {
		batchSize = 1
	}

	tmpDir, err := os.MkdirTemp("", "simledger-bench-*")
	if err != nil {
		return BenchReport{}, err
	}
	defer os.RemoveAll(tmpDir)

	cl, err := Start(tmpDir, nodes)
	if err != nil {
		return BenchReport{}, err
	}
	defer cl.Close()

	if _, err := cl.WaitLeader(3*time.Second, 0); err != nil {
		return BenchReport{}, err
	}

	// Seed 4 ledger accounts.
	var initCmds [][]byte
	for i := 0; i < 4; i++ {
		b, _ := ledger.EncodeCommand(ledger.Command{
			Op:             ledger.OpCreateAccount,
			AccountID:      fmt.Sprintf("bench-acct-%d", i),
			InitialBalance: 100000000,
		})
		initCmds = append(initCmds, b)
	}
	if _, err := cl.SubmitBatch(initCmds, 3*time.Second); err != nil {
		return BenchReport{}, fmt.Errorf("init accounts: %w", err)
	}

	var latencies []float64
	committed := 0
	start := time.Now()
	seq := 0

	for committed < totalOps {
		n := batchSize
		if committed+n > totalOps {
			n = totalOps - committed
		}
		cmds := make([][]byte, n)
		for i := 0; i < n; i++ {
			seq++
			from := fmt.Sprintf("bench-acct-%d", seq%4)
			to := fmt.Sprintf("bench-acct-%d", (seq+1)%4)
			key := fmt.Sprintf("bk-%d", seq)
			b, _ := ledger.EncodeCommand(ledger.Command{
				Op:             ledger.OpTransfer,
				TransferID:     "bt-" + key,
				FromAccount:    from,
				ToAccount:      to,
				Amount:         100,
				IdempotencyKey: key,
				RequestHash:    ledger.RequestFingerprint(from, to, 100),
			})
			cmds[i] = b
		}
		lat, err := cl.SubmitBatch(cmds, 3*time.Second)
		if err != nil {
			return BenchReport{}, fmt.Errorf("submit batch at op %d: %w", committed, err)
		}
		latencies = append(latencies, float64(lat.Microseconds())/1000.0)
		committed += n
	}
	elapsed := time.Since(start)

	// Verify invariants after load.
	if err := cl.CheckAllInvariants(); err != nil {
		return BenchReport{}, err
	}

	// Measure real leader crash -> failover -> first committed write recovery time.
	var failoverMs float64
	if nodes >= 3 {
		oldLeader, err := cl.WaitLeader(2*time.Second, 0)
		if err != nil {
			return BenchReport{}, err
		}
		failStart := time.Now()
		cl.KillNode(oldLeader)
		if _, err := cl.WaitLeader(3*time.Second, oldLeader); err != nil {
			return BenchReport{}, fmt.Errorf("failover election: %w", err)
		}
		seq++
		key := fmt.Sprintf("bk-failover-%d", seq)
		b, _ := ledger.EncodeCommand(ledger.Command{
			Op:             ledger.OpTransfer,
			TransferID:     "bt-" + key,
			FromAccount:    "bench-acct-0",
			ToAccount:      "bench-acct-1",
			Amount:         100,
			IdempotencyKey: key,
			RequestHash:    ledger.RequestFingerprint("bench-acct-0", "bench-acct-1", 100),
		})
		if _, err := cl.SubmitBatch([][]byte{b}, 3*time.Second); err != nil {
			return BenchReport{}, fmt.Errorf("post-failover commit: %w", err)
		}
		failoverMs = float64(time.Since(failStart).Microseconds()) / 1000.0
	}

	sort.Float64s(latencies)
	return BenchReport{
		Nodes:              nodes,
		TotalOps:           committed,
		BatchSize:          batchSize,
		Elapsed:            elapsed,
		TPS:                float64(committed) / elapsed.Seconds(),
		P50LatencyMs:       percentile(latencies, 0.50),
		P99LatencyMs:       percentile(latencies, 0.99),
		P999LatencyMs:      percentile(latencies, 0.999),
		FailoverRecoveryMs: failoverMs,
	}, nil
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
