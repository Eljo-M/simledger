package wal

import (
	"bytes"
	"testing"

	"github.com/Eljo-M/simledger/internal/sim"
)

func TestWALAppendBatchAndReplay(t *testing.T) {
	st := sim.NewSimStorage()
	w, recs, err := Open(st, "raft.wal", Options{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if len(recs) != 0 {
		t.Fatalf("expected empty wal, got %d records", len(recs))
	}

	batch := [][]byte{[]byte("entry-1"), []byte("entry-2"), []byte("entry-3")}
	if err := w.AppendBatch(batch); err != nil {
		t.Fatalf("append batch: %v", err)
	}
	if w.SyncCalls != 1 {
		t.Fatalf("expected 1 group-commit sync, got %d", w.SyncCalls)
	}
	_ = w.Close()

	w2, recs2, err := Open(st, "raft.wal", Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer w2.Close()
	if len(recs2) != 3 {
		t.Fatalf("expected 3 records, got %d", len(recs2))
	}
	for i, want := range batch {
		if !bytes.Equal(recs2[i], want) {
			t.Fatalf("record %d mismatch: got %q want %q", i, recs2[i], want)
		}
	}
}

func TestWALTornTailRecovery(t *testing.T) {
	st := sim.NewSimStorage()
	w, _, err := Open(st, "raft.wal", Options{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := w.Append([]byte("durable-1")); err != nil {
		t.Fatalf("append 1: %v", err)
	}
	if err := w.Append([]byte("durable-2")); err != nil {
		t.Fatalf("append 2: %v", err)
	}
	validBefore := w.Size()
	_ = w.Close()

	// Inject a torn half-written frame with corrupt CRC at the tail.
	st.InjectTornTail("raft.wal", []byte{0x53, 0x4C, 0x57, 0x41, 0x00, 0x00, 0x00, 0x20, 0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02})

	w2, recs, err := Open(st, "raft.wal", Options{})
	if err != nil {
		t.Fatalf("reopen after torn tail: %v", err)
	}
	defer w2.Close()
	if len(recs) != 2 {
		t.Fatalf("expected 2 valid records after torn-tail recovery, got %d", len(recs))
	}
	if w2.RecoveredTornTailBytes != 14 {
		t.Fatalf("expected 14 recovered torn tail bytes, got %d", w2.RecoveredTornTailBytes)
	}
	if w2.Size() != validBefore {
		t.Fatalf("expected wal size %d after truncation, got %d", validBefore, w2.Size())
	}

	// Ensure subsequent appends succeed cleanly.
	if err := w2.Append([]byte("durable-3")); err != nil {
		t.Fatalf("append after recovery: %v", err)
	}
}

func TestWALRewriteCompaction(t *testing.T) {
	st := sim.NewSimStorage()
	w, _, err := Open(st, "raft.wal", Options{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for i := 0; i < 20; i++ {
		if err := w.Append([]byte("payload-before-compaction")); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	sizeBefore := w.Size()
	if err := w.Rewrite([][]byte{[]byte("compacted-meta"), []byte("tail-1")}); err != nil {
		t.Fatalf("rewrite: %v", err)
	}
	if w.Size() >= sizeBefore {
		t.Fatalf("expected compacted size < %d, got %d", sizeBefore, w.Size())
	}
	_ = w.Close()

	_, recs, err := Open(st, "raft.wal", Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if len(recs) != 2 || string(recs[0]) != "compacted-meta" || string(recs[1]) != "tail-1" {
		t.Fatalf("unexpected records after rewrite: %q", recs)
	}
}
