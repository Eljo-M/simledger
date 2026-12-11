package raft

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/Eljo-M/simledger/internal/sim"
)

type kvSM struct {
	Applied []string
}

func (k *kvSM) Apply(_ uint64, _ uint64, cmd []byte) []byte {
	k.Applied = append(k.Applied, string(cmd))
	return []byte("ok")
}

func (k *kvSM) Snapshot() ([]byte, error) {
	return json.Marshal(k.Applied)
}

func (k *kvSM) Restore(data []byte) error {
	k.Applied = nil
	return json.Unmarshal(data, &k.Applied)
}

func TestRaftElectionReplicationAndCompaction(t *testing.T) {
	clk := sim.NewSimClock()
	rng := sim.NewRand(12345)
	net := sim.NewSimNetwork(clk, rng, sim.ProfileByName("calm"))
	peers := []int{1, 2, 3}

	nodes := make(map[int]*Node)
	sms := make(map[int]*kvSM)
	for _, id := range peers {
		cfg := DefaultConfig(id, peers)
		cfg.SnapshotThreshold = 10
		sm := &kvSM{}
		n, err := NewNode(cfg, clk, net, sim.NewSimStorage(), sim.NewRand(uint64(100+id)), sm)
		if err != nil {
			t.Fatalf("NewNode %d: %v", id, err)
		}
		nodes[id] = n
		sms[id] = sm
	}

	var leader *Node
	for tick := 0; tick < 100 && leader == nil; tick++ {
		clk.Advance(10)
		for _, id := range peers {
			nodes[id].Tick()
			if nodes[id].Role() == RoleLeader {
				leader = nodes[id]
			}
		}
	}
	if leader == nil {
		t.Fatal("failed to elect leader")
	}

	for i := 0; i < 15; i++ {
		if _, _, err := leader.Propose([]byte(fmt.Sprintf("cmd-%d", i))); err != nil {
			t.Fatalf("propose %d: %v", i, err)
		}
		for step := 0; step < 5; step++ {
			clk.Advance(5)
			for _, id := range peers {
				nodes[id].Tick()
			}
		}
	}

	for step := 0; step < 30; step++ {
		clk.Advance(10)
		for _, id := range peers {
			nodes[id].Tick()
		}
	}

	for _, id := range peers {
		if len(sms[id].Applied) != 15 {
			t.Fatalf("node %d applied %d entries, want 15", id, len(sms[id].Applied))
		}
		if nodes[id].SnapshotsTaken == 0 {
			t.Fatalf("node %d did not trigger snapshot compaction", id)
		}
	}
}

func TestRaftPartitionFailoverAndReadIndex(t *testing.T) {
	clk := sim.NewSimClock()
	rng := sim.NewRand(777)
	net := sim.NewSimNetwork(clk, rng, sim.ProfileByName("calm"))
	peers := []int{1, 2, 3}

	nodes := make(map[int]*Node)
	for _, id := range peers {
		n, err := NewNode(DefaultConfig(id, peers), clk, net, sim.NewSimStorage(), sim.NewRand(uint64(200+id)), &kvSM{})
		if err != nil {
			t.Fatalf("NewNode %d: %v", id, err)
		}
		nodes[id] = n
	}

	var leaderID int
	for tick := 0; tick < 100 && leaderID == 0; tick++ {
		clk.Advance(10)
		for _, id := range peers {
			nodes[id].Tick()
			if nodes[id].Role() == RoleLeader {
				leaderID = id
			}
		}
	}
	if leaderID == 0 {
		t.Fatal("no initial leader")
	}

	// Let leader commit its election no-op before partitioning.
	for step := 0; step < 10; step++ {
		clk.Advance(10)
		for _, id := range peers {
			nodes[id].Tick()
		}
	}

	for _, p := range peers {
		if p != leaderID {
			net.SetLinkBlocked(leaderID, p, true)
			net.SetLinkBlocked(p, leaderID, true)
		}
	}

	readSeq, immediate, err := nodes[leaderID].RequestLinearizableRead()
	if err != nil || immediate {
		t.Fatalf("expected non-immediate readIndex on partitioned leader, err=%v imm=%v", err, immediate)
	}

	var newLeaderID int
	for tick := 0; tick < 120; tick++ {
		clk.Advance(10)
		for _, id := range peers {
			nodes[id].Tick()
			if id != leaderID && nodes[id].Role() == RoleLeader {
				newLeaderID = id
			}
		}
	}
	if newLeaderID == 0 {
		t.Fatal("majority partition failed to elect new leader")
	}
	if nodes[leaderID].IsReadConfirmed(readSeq) {
		t.Fatal("partitioned stale leader falsely confirmed linearizable read")
	}
}
