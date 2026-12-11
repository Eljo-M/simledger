package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Eljo-M/simledger/internal/cluster"
	"github.com/Eljo-M/simledger/internal/verify"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "fuzz":
		runFuzz(os.Args[2:])
	case "ablation":
		runAblation(os.Args[2:])
	case "bench":
		runBench(os.Args[2:])
	case "reproduce":
		runReproduce(os.Args[2:])
	default:
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("SimLedger CLI - Deterministic-Simulation-Tested Raft Double-Entry Ledger")
	fmt.Println("")
	fmt.Println("Usage:")
	fmt.Println("  simledger fuzz      --seeds 2000 --fault-profile nemesis [--workers N]")
	fmt.Println("  simledger ablation  --seeds 100")
	fmt.Println("  simledger bench     --nodes 3 --ops 6000 --batch 32")
	fmt.Println("  simledger reproduce --seed <uint64> [--fault-profile nemesis] [--bug none]")
}

func runFuzz(args []string) {
	fs := flag.NewFlagSet("fuzz", flag.ExitOnError)
	seeds := fs.Int("seeds", 2000, "number of deterministic 64-bit seeds to run")
	profile := fs.String("fault-profile", "nemesis", "fault profile: calm, moderate, nemesis")
	workers := fs.Int("workers", runtime.NumCPU(), "parallel worker goroutines")
	activeTicks := fs.Int("ticks", 220, "active fault ticks per seed")
	healTicks := fs.Int("heal-ticks", 280, "healing and convergence ticks per seed")
	_ = fs.Parse(args)

	if *workers < 1 {
		*workers = 1
	}

	start := time.Now()
	var nextSeed uint64
	var passed int64
	var failed int64
	var totalOps int64
	var totalReads int64
	var totalRepairs int64
	var totalPartitions int64
	var totalCrashes int64
	var totalTornBytes int64
	var totalSnapshots uint64

	var failMu sync.Mutex
	var firstFail verify.SimResult

	var wg sync.WaitGroup
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				s := atomic.AddUint64(&nextSeed, 1)
				if int(s) > *seeds {
					return
				}
				cfg := verify.RunConfig{
					Seed:        s,
					ProfileName: *profile,
					Nodes:       3,
					ActiveTicks: *activeTicks,
					HealTicks:   *healTicks,
					Bug:         verify.BugNone,
				}
				res := verify.RunSimulation(cfg)
				atomic.AddInt64(&totalOps, int64(res.OpsCommitted))
				atomic.AddInt64(&totalReads, int64(res.ReadsVerified))
				atomic.AddInt64(&totalRepairs, int64(res.RepairsExecuted))
				atomic.AddInt64(&totalPartitions, int64(res.Partitions))
				atomic.AddInt64(&totalCrashes, int64(res.Crashes))
				atomic.AddInt64(&totalTornBytes, res.TornWALBytes)
				atomic.AddUint64(&totalSnapshots, res.SnapshotsTaken)

				if res.Passed {
					atomic.AddInt64(&passed, 1)
				} else {
					atomic.AddInt64(&failed, 1)
					failMu.Lock()
					if firstFail.Seed == 0 {
						firstFail = res
					}
					failMu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	fmt.Printf("SimLedger DST Fuzzer Complete\n")
	fmt.Printf("  Profile:            %s\n", *profile)
	fmt.Printf("  Seeds Executed:     %d (Passed: %d, Failed: %d)\n", *seeds, passed, failed)
	fmt.Printf("  Elapsed:            %s (%.1f seeds/sec)\n", elapsed.Round(time.Millisecond), float64(*seeds)/elapsed.Seconds())
	fmt.Printf("  Committed Ops:      %d\n", totalOps)
	fmt.Printf("  Linearizable Reads: %d\n", totalReads)
	fmt.Printf("  Write-Repairs:      %d\n", totalRepairs)
	fmt.Printf("  Injected Faults:    %d partitions, %d crashes, %d torn WAL bytes recovered, %d snapshots\n",
		totalPartitions, totalCrashes, totalTornBytes, totalSnapshots)

	if failed > 0 {
		fmt.Printf("FIRST FAILURE: seed=%d violation=%s\n", firstFail.Seed, firstFail.Violation)
		os.Exit(1)
	}
}

func runAblation(args []string) {
	fs := flag.NewFlagSet("ablation", flag.ExitOnError)
	seeds := fs.Int("seeds", 100, "seeds per injected bug")
	_ = fs.Parse(args)

	start := time.Now()
	results := verify.RunAblationSuite(*seeds)
	elapsed := time.Since(start)

	fmt.Printf("SimLedger 5-Bug Injection Ablation (%d seeds/bug, elapsed %s)\n", *seeds, elapsed.Round(time.Millisecond))
	fmt.Printf("%-28s | %-10s | %-10s | %-10s | %-12s | %s\n",
		"Injected Bug", "Naive Unit", "SimLedger", "Fail Rate", "Repro Seed", "Detected Invariant Violation")
	fmt.Println("--------------------------------------------------------------------------------------------------------------------")

	naiveHits := 0
	dstHits := 0
	for _, r := range results {
		naiveStr := "MISSED"
		if r.NaiveUnitCaught {
			naiveStr = "CAUGHT"
			naiveHits++
		}
		dstStr := "MISSED"
		if r.DSTCaught {
			dstStr = "CAUGHT"
			dstHits++
		}
		rate := fmt.Sprintf("%d/%d", r.SeedsFailed, r.SeedsTested)
		fmt.Printf("%-28s | %-10s | %-10s | %-10s | %-12d | %s\n",
			r.Bug, naiveStr, dstStr, rate, r.FirstFailSeed, r.SampleViolation)
	}
	fmt.Printf("\nSummary: Naive Unit Tests caught %d/%d | SimLedger DST caught %d/%d\n",
		naiveHits, len(results), dstHits, len(results))
	if dstHits != len(results) {
		os.Exit(1)
	}
}

func runBench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	nodes := fs.Int("nodes", 3, "number of Raft nodes")
	ops := fs.Int("ops", 4000, "total committed ledger operations")
	batch := fs.Int("batch", 32, "WAL group-commit batch size")
	_ = fs.Parse(args)

	rep, err := cluster.RunBenchmark(*nodes, *ops, *batch)
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchmark error: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("SimLedger Real Multi-Node TCP + Disk Benchmark\n")
	fmt.Printf("  Cluster Size:          %d nodes\n", rep.Nodes)
	fmt.Printf("  WAL Group-Commit Size: %d ops/batch\n", rep.BatchSize)
	fmt.Printf("  Committed Operations:  %d\n", rep.TotalOps)
	fmt.Printf("  Elapsed:               %s\n", rep.Elapsed.Round(time.Millisecond))
	fmt.Printf("  Throughput:            %.1f TPS\n", rep.TPS)
	fmt.Printf("  Commit Latency p50:    %.2f ms\n", rep.P50LatencyMs)
	fmt.Printf("  Commit Latency p99:    %.2f ms\n", rep.P99LatencyMs)
	fmt.Printf("  Commit Latency p99.9:  %.2f ms\n", rep.P999LatencyMs)
	if rep.Nodes >= 3 {
		fmt.Printf("  Leader Failover Time:  %.2f ms\n", rep.FailoverRecoveryMs)
	}
}

func runReproduce(args []string) {
	fs := flag.NewFlagSet("reproduce", flag.ExitOnError)
	seed := fs.Uint64("seed", 1, "64-bit simulation seed")
	profile := fs.String("fault-profile", "nemesis", "fault profile")
	bug := fs.String("bug", "none", "optional bug flag for postmortem reproduction")
	_ = fs.Parse(args)

	cfg := verify.DefaultRunConfig(*seed)
	cfg.ProfileName = *profile
	cfg.Bug = verify.BugKind(*bug)

	res := verify.RunSimulation(cfg)
	fmt.Printf("Reproduce seed=%d profile=%s bug=%s\n", res.Seed, res.Profile, res.Bug)
	fmt.Printf("  Passed:        %v\n", res.Passed)
	fmt.Printf("  Committed Ops: %d | Reads: %d | Repairs: %d\n", res.OpsCommitted, res.ReadsVerified, res.RepairsExecuted)
	fmt.Printf("  Faults:        %d partitions, %d crashes, %d restarts, %d torn WAL bytes\n",
		res.Partitions, res.Crashes, res.Restarts, res.TornWALBytes)
	if !res.Passed {
		fmt.Printf("  Violation:     %s\n", res.Violation)
	}
	limit := len(res.Events)
	if limit > 12 {
		limit = 12
	}
	if limit > 0 {
		fmt.Println("  Fault Timeline (first events):")
		for i := 0; i < limit; i++ {
			ev := res.Events[i]
			fmt.Printf("    [tick=%3d t=%4dms] %-22s %s\n", ev.Tick, ev.TimeMs, ev.Kind, ev.Description)
		}
	}
}
