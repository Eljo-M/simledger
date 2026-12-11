package sim

import "fmt"

// FaultProfile configures probabilities and bounds for deterministic fault injection.
type FaultProfile struct {
	Name              string
	MinLatencyMs      int64
	MaxLatencyMs      int64
	DropProb          float64
	DuplicateProb     float64
	ReorderProb       float64
	PartitionProb     float64
	AsymmetricProb    float64
	CrashProb         float64
	TornWriteProb     float64
	MaxClockSkewMs    int64
	PartitionDuration int
	CrashDuration     int
}

// ProfileByName returns a named fault profile ("calm", "moderate", "nemesis").
func ProfileByName(name string) FaultProfile {
	switch name {
	case "calm":
		return FaultProfile{
			Name:         "calm",
			MinLatencyMs: 1,
			MaxLatencyMs: 4,
		}
	case "moderate":
		return FaultProfile{
			Name:              "moderate",
			MinLatencyMs:      2,
			MaxLatencyMs:      12,
			DropProb:          0.03,
			DuplicateProb:     0.02,
			ReorderProb:       0.05,
			PartitionProb:     0.015,
			AsymmetricProb:    0.5,
			CrashProb:         0.01,
			TornWriteProb:     0.35,
			MaxClockSkewMs:    25,
			PartitionDuration: 35,
			CrashDuration:     25,
		}
	default:
		return FaultProfile{
			Name:              "nemesis",
			MinLatencyMs:      2,
			MaxLatencyMs:      18,
			DropProb:          0.06,
			DuplicateProb:     0.04,
			ReorderProb:       0.10,
			PartitionProb:     0.025,
			AsymmetricProb:    0.60,
			CrashProb:         0.018,
			TornWriteProb:     0.55,
			MaxClockSkewMs:    60,
			PartitionDuration: 45,
			CrashDuration:     30,
		}
	}
}

// FaultEvent records a single fault injected by the Nemesis for postmortem replay.
type FaultEvent struct {
	Tick        int
	TimeMs      int64
	Kind        string
	Description string
}

// Nemesis drives deterministic network partitions, node crashes/restarts,
// torn WAL writes, and clock skew during a simulation run.
type Nemesis struct {
	rng           *Rand
	profile       FaultProfile
	nodeIDs       []int
	clock         *SimClock
	net           *SimNetwork
	partHealTick  int
	crashHealTick map[int]int
	Events        []FaultEvent
	Partitions    int
	Crashes       int
	Restarts      int
	ClockSkews    int
}

// NewNemesis constructs a seeded fault injector.
func NewNemesis(rng *Rand, profile FaultProfile, nodeIDs []int, clock *SimClock, net *SimNetwork) *Nemesis {
	return &Nemesis{
		rng:           rng,
		profile:       profile,
		nodeIDs:       append([]int(nil), nodeIDs...),
		clock:         clock,
		net:           net,
		crashHealTick: make(map[int]int),
	}
}

// Step advances Nemesis by one simulation tick and returns the list of node IDs
// that crashed or restarted on this tick.
func (m *Nemesis) Step(tick int, healOnly bool, onCrash func(nodeID int), onRestart func(nodeID int)) {
	// 1. Heal expired partitions.
	if m.partHealTick > 0 && tick >= m.partHealTick {
		m.net.ClearPartitions()
		m.partHealTick = 0
		m.Events = append(m.Events, FaultEvent{
			Tick:        tick,
			TimeMs:      m.clock.Now(),
			Kind:        "HEAL_PARTITION",
			Description: "cleared all network partitions",
		})
	}

	// 2. Restart crashed nodes whose downtime elapsed (or immediately during healOnly).
	for _, id := range m.nodeIDs {
		healAt, crashed := m.crashHealTick[id]
		if crashed && (healOnly || tick >= healAt) {
			delete(m.crashHealTick, id)
			m.net.SetCrashed(id, false)
			m.Restarts++
			if onRestart != nil {
				onRestart(id)
			}
			m.Events = append(m.Events, FaultEvent{
				Tick:        tick,
				TimeMs:      m.clock.Now(),
				Kind:        "RESTART_NODE",
				Description: fmt.Sprintf("restarted node %d", id),
			})
		}
	}

	if healOnly {
		if m.partHealTick > 0 {
			m.net.ClearPartitions()
			m.partHealTick = 0
		}
		return
	}

	// 3. Inject asymmetric or symmetric network partition.
	if m.partHealTick == 0 && len(m.nodeIDs) >= 3 && m.rng.Chance(m.profile.PartitionProb) {
		victim := m.nodeIDs[m.rng.Intn(len(m.nodeIDs))]
		asymmetric := m.rng.Chance(m.profile.AsymmetricProb)
		if asymmetric {
			// Isolate victim from receiving from one peer or sending to majority.
			for _, peer := range m.nodeIDs {
				if peer == victim {
					continue
				}
				if m.rng.Chance(0.5) {
					m.net.SetLinkBlocked(victim, peer, true)
				} else {
					m.net.SetLinkBlocked(peer, victim, true)
				}
			}
			m.Events = append(m.Events, FaultEvent{
				Tick:        tick,
				TimeMs:      m.clock.Now(),
				Kind:        "ASYMMETRIC_PARTITION",
				Description: fmt.Sprintf("asymmetric partition targeting node %d", victim),
			})
		} else {
			for _, peer := range m.nodeIDs {
				if peer == victim {
					continue
				}
				m.net.SetLinkBlocked(victim, peer, true)
				m.net.SetLinkBlocked(peer, victim, true)
			}
			m.Events = append(m.Events, FaultEvent{
				Tick:        tick,
				TimeMs:      m.clock.Now(),
				Kind:        "ISOLATE_NODE",
				Description: fmt.Sprintf("isolated node %d from cluster", victim),
			})
		}
		dur := m.profile.PartitionDuration
		if dur < 10 {
			dur = 10
		}
		m.partHealTick = tick + 10 + m.rng.Intn(dur)
		m.Partitions++
	}

	// 4. Inject sudden node crash (keep at most 1 node crashed in a 3-node cluster
	// or floor((N-1)/2) nodes so quorum can recover cleanly).
	maxCrashed := (len(m.nodeIDs) - 1) / 2
	if len(m.crashHealTick) < maxCrashed && m.rng.Chance(m.profile.CrashProb) {
		victim := m.nodeIDs[m.rng.Intn(len(m.nodeIDs))]
		if _, already := m.crashHealTick[victim]; !already {
			m.net.SetCrashed(victim, true)
			dur := m.profile.CrashDuration
			if dur < 8 {
				dur = 8
			}
			m.crashHealTick[victim] = tick + 8 + m.rng.Intn(dur)
			m.Crashes++
			if onCrash != nil {
				onCrash(victim)
			}
			m.Events = append(m.Events, FaultEvent{
				Tick:        tick,
				TimeMs:      m.clock.Now(),
				Kind:        "CRASH_NODE",
				Description: fmt.Sprintf("crashed node %d (torn_write_prob=%.2f)", victim, m.profile.TornWriteProb),
			})
		}
	}

	// 5. Inject clock skew periodically.
	if m.profile.MaxClockSkewMs > 0 && tick%25 == 0 {
		victim := m.nodeIDs[m.rng.Intn(len(m.nodeIDs))]
		skew := m.rng.Int63n(2*m.profile.MaxClockSkewMs+1) - m.profile.MaxClockSkewMs
		m.clock.SetSkew(victim, skew)
		m.ClockSkews++
	}
}

// IsCrashed returns true if nodeID is currently crashed.
func (m *Nemesis) IsCrashed(nodeID int) bool {
	_, ok := m.crashHealTick[nodeID]
	return ok
}
