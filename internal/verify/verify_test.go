package verify

import (
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
)

func TestDeterminismReplayIdentical(t *testing.T) {
	cfg := DefaultRunConfig(987654321)
	r1 := RunSimulation(cfg)
	r2 := RunSimulation(cfg)
	if !r1.Passed || !r2.Passed {
		t.Fatalf("expected clean pass: r1=%q r2=%q", r1.Violation, r2.Violation)
	}
	if r1.OpsProposed != r2.OpsProposed || r1.OpsCommitted != r2.OpsCommitted ||
		r1.ReadsVerified != r2.ReadsVerified || r1.RepairsExecuted != r2.RepairsExecuted ||
		r1.Partitions != r2.Partitions || r1.Crashes != r2.Crashes ||
		r1.Restarts != r2.Restarts || r1.TornWALBytes != r2.TornWALBytes ||
		r1.SnapshotsTaken != r2.SnapshotsTaken || !reflect.DeepEqual(r1.Events, r2.Events) {
		t.Fatalf("non-deterministic simulation replay:\nr1=%+v\nr2=%+v", r1, r2)
	}
}

func TestDeterministicSimulation2000Seeds(t *testing.T) {
	const totalSeeds = 2000
	const workers = 4

	var nextSeed uint64
	var failed int64
	var wg sync.WaitGroup
	var firstErrMu sync.Mutex
	var firstErr string

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				s := atomic.AddUint64(&nextSeed, 1)
				if s > totalSeeds {
					return
				}
				cfg := DefaultRunConfig(s)
				cfg.ActiveTicks = 180
				cfg.HealTicks = 280
				res := RunSimulation(cfg)
				if !res.Passed {
					atomic.AddInt64(&failed, 1)
					firstErrMu.Lock()
					if firstErr == "" {
						firstErr = res.Violation
					}
					firstErrMu.Unlock()
					t.Errorf("seed %d failed: %s", s, res.Violation)
				}
			}
		}()
	}
	wg.Wait()
	if failed > 0 {
		t.Fatalf("%d/%d deterministic simulation seeds failed (first: %s)", failed, totalSeeds, firstErr)
	}
}

func TestBugInjectionAblation5of5Detected(t *testing.T) {
	results := RunAblationSuite(40)
	for _, r := range results {
		if r.NaiveUnitCaught {
			t.Errorf("expected naive unit test to miss %s", r.Bug)
		}
		if !r.DSTCaught {
			t.Errorf("SimLedger DST failed to detect injected bug %s across %d seeds", r.Bug, r.SeedsTested)
		}
	}
}
