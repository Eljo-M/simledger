package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/Eljo-M/simledger/internal/sim"
)

const (
	frameMagic      uint32 = 0x534C5741 // "SLWA"
	frameHeaderSize        = 12
	maxFramePayload        = 32 * 1024 * 1024
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// Options configures WAL recovery and durability behavior.
type Options struct {
	// DisableCRCValidation intentionally bypasses CRC32C verification during
	// recovery. Used strictly by the bug-injection ablation test suite.
	DisableCRCValidation bool
	// SkipSyncOnAppend skips fsync on Append when testing crash-only behavior.
	SkipSyncOnAppend bool
}

// WAL is an append-only write-ahead log framed with CRC32C checksums and
// deterministic torn-tail recovery.
type WAL struct {
	storage                sim.Storage
	name                   string
	file                   sim.File
	opts                   Options
	validSize              int64
	RecoveredTornTailBytes int64
	FramesWritten          uint64
	SyncCalls              uint64
}

// Open opens (or creates) a WAL file, replays all valid CRC32C-verified frames,
// and truncates any torn tail left by a power-loss crash.
func Open(storage sim.Storage, name string, opts Options) (*WAL, [][]byte, error) {
	f, err := storage.Open(name)
	if err != nil {
		return nil, nil, fmt.Errorf("wal open %s: %w", name, err)
	}
	raw, err := f.ReadAll()
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("wal read %s: %w", name, err)
	}

	w := &WAL{
		storage: storage,
		name:    name,
		file:    f,
		opts:    opts,
	}

	var records [][]byte
	offset := 0
	for offset < len(raw) {
		if len(raw)-offset < frameHeaderSize {
			if opts.DisableCRCValidation {
				// Return a corrupt truncated payload instead of cleanly recovering.
				corrupt := make([]byte, len(raw)-offset)
				copy(corrupt, raw[offset:])
				records = append(records, corrupt)
				offset = len(raw)
				break
			}
			break
		}

		magic := binary.BigEndian.Uint32(raw[offset : offset+4])
		plen := binary.BigEndian.Uint32(raw[offset+4 : offset+8])
		storedCRC := binary.BigEndian.Uint32(raw[offset+8 : offset+12])

		if !opts.DisableCRCValidation && (magic != frameMagic || plen > maxFramePayload) {
			break
		}
		if plen > maxFramePayload {
			if opts.DisableCRCValidation {
				// Treat remainder as corrupt frame payload.
				corrupt := make([]byte, len(raw)-offset)
				copy(corrupt, raw[offset:])
				records = append(records, corrupt)
				offset = len(raw)
			}
			break
		}

		frameEnd := offset + frameHeaderSize + int(plen)
		if frameEnd > len(raw) {
			if opts.DisableCRCValidation {
				corrupt := make([]byte, len(raw)-offset-frameHeaderSize)
				copy(corrupt, raw[offset+frameHeaderSize:])
				records = append(records, corrupt)
				offset = len(raw)
			}
			break
		}

		payload := raw[offset+frameHeaderSize : frameEnd]
		if !opts.DisableCRCValidation {
			computed := computeCRC(raw[offset:offset+8], payload)
			if computed != storedCRC {
				break
			}
		}

		rec := make([]byte, len(payload))
		copy(rec, payload)
		records = append(records, rec)
		offset = frameEnd
	}

	w.validSize = int64(offset)
	if int64(len(raw)) > w.validSize {
		w.RecoveredTornTailBytes = int64(len(raw)) - w.validSize
		if err := f.Truncate(w.validSize); err != nil {
			_ = f.Close()
			return nil, nil, fmt.Errorf("wal truncate torn tail: %w", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, nil, fmt.Errorf("wal sync after truncate: %w", err)
		}
		w.SyncCalls++
	}

	return w, records, nil
}

func computeCRC(headerPrefix []byte, payload []byte) uint32 {
	h := crc32.New(crc32cTable)
	_, _ = h.Write(headerPrefix)
	_, _ = h.Write(payload)
	return h.Sum32()
}

func encodeFrame(buf []byte, payload []byte) []byte {
	start := len(buf)
	buf = append(buf, make([]byte, frameHeaderSize+len(payload))...)
	binary.BigEndian.PutUint32(buf[start:start+4], frameMagic)
	binary.BigEndian.PutUint32(buf[start+4:start+8], uint32(len(payload)))
	copy(buf[start+frameHeaderSize:], payload)
	sum := computeCRC(buf[start:start+8], payload)
	binary.BigEndian.PutUint32(buf[start+8:start+12], sum)
	return buf
}

// Append writes a single CRC32C-protected frame and fsyncs it.
func (w *WAL) Append(payload []byte) error {
	return w.AppendBatch([][]byte{payload})
}

// AppendBatch encodes multiple payloads into a single contiguous write buffer
// and issues one fsync (WAL group commit).
func (w *WAL) AppendBatch(payloads [][]byte) error {
	if len(payloads) == 0 {
		return nil
	}
	total := 0
	for _, p := range payloads {
		if len(p) > maxFramePayload {
			return errors.New("wal payload exceeds max frame size")
		}
		total += frameHeaderSize + len(p)
	}
	buf := make([]byte, 0, total)
	for _, p := range payloads {
		buf = encodeFrame(buf, p)
	}
	if _, err := w.file.Append(buf); err != nil {
		return err
	}
	if !w.opts.SkipSyncOnAppend {
		if err := w.file.Sync(); err != nil {
			return err
		}
		w.SyncCalls++
	}
	w.validSize += int64(len(buf))
	w.FramesWritten += uint64(len(payloads))
	return nil
}

// Rewrite atomically compacts the WAL to contain only payloads.
func (w *WAL) Rewrite(payloads [][]byte) error {
	total := 0
	for _, p := range payloads {
		total += frameHeaderSize + len(p)
	}
	buf := make([]byte, 0, total)
	for _, p := range payloads {
		buf = encodeFrame(buf, p)
	}
	if err := w.file.Truncate(0); err != nil {
		return err
	}
	if len(buf) > 0 {
		if _, err := w.file.WriteAt(buf, 0); err != nil {
			return err
		}
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	w.validSize = int64(len(buf))
	w.SyncCalls++
	return nil
}

// Size returns the current valid WAL size in bytes.
func (w *WAL) Size() int64 {
	return w.validSize
}

// Close closes the underlying file handle.
func (w *WAL) Close() error {
	if w.file == nil {
		return nil
	}
	return w.file.Close()
}
