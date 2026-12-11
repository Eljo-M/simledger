package sim

import (
	"bytes"
	"testing"
	"time"
)

func TestRandDeterminism(t *testing.T) {
	r1 := NewRand(424242)
	r2 := NewRand(424242)
	for i := 0; i < 100; i++ {
		if r1.Uint64() != r2.Uint64() {
			t.Fatalf("PRNG diverged at step %d", i)
		}
	}
}

func TestSimStorageTornWriteAndCrash(t *testing.T) {
	st := NewSimStorage()
	f, err := st.Open("wal.log")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := f.Append([]byte("durable-frame")); err != nil {
		t.Fatalf("append durable: %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("sync: %v", err)
	}
	if _, err := f.Append([]byte("unflushed-frame-payload")); err != nil {
		t.Fatalf("append unflushed: %v", err)
	}

	rng := NewRand(99)
	st.Crash(rng, 1.0)
	if st.TornWrites != 1 {
		t.Fatalf("expected 1 torn write, got %d", st.TornWrites)
	}

	f2, err := st.Open("wal.log")
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	raw, err := f2.ReadAll()
	if err != nil {
		t.Fatalf("readall: %v", err)
	}
	if !bytes.HasPrefix(raw, []byte("durable-frame")) {
		t.Fatalf("durable prefix lost after crash: %q", raw)
	}
	if len(raw) <= len("durable-frame") || len(raw) >= len("durable-frame")+len("unflushed-frame-payload") {
		t.Fatalf("expected torn write length between durable and full staged, got %d", len(raw))
	}
}

func TestSimNetworkAsymmetricPartitionAndOrdering(t *testing.T) {
	clk := NewSimClock()
	rng := NewRand(7)
	net := NewSimNetwork(clk, rng, ProfileByName("calm"))

	// Block 1 -> 2, keep 2 -> 1 open.
	net.SetLinkBlocked(1, 2, true)
	net.Send(Envelope{From: 1, To: 2, Payload: []byte("blocked")})
	net.Send(Envelope{From: 2, To: 1, Payload: []byte("allowed")})

	clk.Advance(20)
	if got := net.Receive(2); len(got) != 0 {
		t.Fatalf("expected 0 messages to node 2 across asymmetric block, got %d", len(got))
	}
	got1 := net.Receive(1)
	if len(got1) != 1 || string(got1[0].Payload) != "allowed" {
		t.Fatalf("expected allowed message to node 1, got %+v", got1)
	}
}

func TestTCPNetworkRoundTrip(t *testing.T) {
	tn, err := NewTCPNetwork([]int{1, 2})
	if err != nil {
		t.Fatalf("NewTCPNetwork: %v", err)
	}
	defer tn.Close()

	tn.Send(Envelope{From: 1, To: 2, Payload: []byte("ping-tcp")})
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		msgs := tn.Receive(2)
		if len(msgs) > 0 {
			if string(msgs[0].Payload) != "ping-tcp" || msgs[0].From != 1 {
				t.Fatalf("unexpected tcp message: %+v", msgs[0])
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("timed out waiting for TCP round-trip message on node 2")
}
