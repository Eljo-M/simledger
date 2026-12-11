package cluster

import "testing"

func TestRealTCPDiskClusterBenchmarkAndFailover(t *testing.T) {
	rep, err := RunBenchmark(3, 300, 16)
	if err != nil {
		t.Fatalf("RunBenchmark failed: %v", err)
	}
	if rep.TotalOps != 300 {
		t.Fatalf("expected 300 committed ops, got %d", rep.TotalOps)
	}
	if rep.TPS <= 0 {
		t.Fatalf("expected positive TPS, got %.2f", rep.TPS)
	}
	if rep.FailoverRecoveryMs <= 0 {
		t.Fatalf("expected measured failover recovery time > 0, got %.2fms", rep.FailoverRecoveryMs)
	}
}
