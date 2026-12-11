package sim

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Envelope is the transport unit exchanged between cluster nodes.
type Envelope struct {
	From      int
	To        int
	Payload   []byte
	SentAt    int64
	DeliverAt int64
	seq       uint64
}

// Clock abstracts wall/monotonic time so consensus logic runs identically in
// real time and deterministic discrete-event simulation.
type Clock interface {
	Now() int64
	NodeNow(nodeID int) int64
}

// Network abstracts node-to-node message passing.
type Network interface {
	Send(env Envelope)
	Receive(nodeID int) []Envelope
	Close() error
}

// File abstracts durable append-only/random-access storage.
type File interface {
	Append(p []byte) (int64, error)
	WriteAt(p []byte, off int64) (int, error)
	ReadAt(p []byte, off int64) (int, error)
	ReadAll() ([]byte, error)
	Truncate(size int64) error
	Sync() error
	Size() int64
	Close() error
}

// Storage abstracts a per-node filesystem directory.
type Storage interface {
	Open(name string) (File, error)
	Remove(name string) error
	SyncDir() error
}

// Rand is a fast, deterministic 64-bit xorshift64* PRNG with SplitMix64 seeding.
type Rand struct {
	state uint64
}

// NewRand creates a deterministic PRNG from a 64-bit seed.
func NewRand(seed uint64) *Rand {
	z := seed + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	z = z ^ (z >> 31)
	if z == 0 {
		z = 0x2545f4914f6cdd1d
	}
	return &Rand{state: z}
}

// Uint64 returns the next pseudo-random uint64.
func (r *Rand) Uint64() uint64 {
	x := r.state
	x ^= x >> 12
	x ^= x << 25
	x ^= x >> 27
	r.state = x
	return x * 0x2545f4914f6cdd1d
}

// Intn returns a pseudo-random integer in [0, n).
func (r *Rand) Intn(n int) int {
	if n <= 1 {
		return 0
	}
	return int(r.Uint64() % uint64(n))
}

// Int63n returns a pseudo-random int64 in [0, n).
func (r *Rand) Int63n(n int64) int64 {
	if n <= 1 {
		return 0
	}
	return int64(r.Uint64() % uint64(n))
}

// Float64 returns a pseudo-random float64 in [0.0, 1.0).
func (r *Rand) Float64() float64 {
	return float64(r.Uint64()>>11) / float64(1<<53)
}

// Chance returns true with probability p in [0, 1].
func (r *Rand) Chance(p float64) bool {
	if p <= 0 {
		return false
	}
	if p >= 1 {
		return true
	}
	return r.Float64() < p
}

// SimClock is a single-threaded logical millisecond clock with optional per-node skew.
type SimClock struct {
	nowMs int64
	skews map[int]int64
}

// NewSimClock constructs a deterministic simulation clock starting at t=0.
func NewSimClock() *SimClock {
	return &SimClock{skews: make(map[int]int64)}
}

// Now returns the global logical simulation timestamp in milliseconds.
func (c *SimClock) Now() int64 {
	return c.nowMs
}

// NodeNow returns the skewed local clock for nodeID in milliseconds.
func (c *SimClock) NodeNow(nodeID int) int64 {
	t := c.nowMs + c.skews[nodeID]
	if t < 0 {
		return 0
	}
	return t
}

// Advance moves the global simulation clock forward by deltaMs.
func (c *SimClock) Advance(deltaMs int64) {
	if deltaMs > 0 {
		c.nowMs += deltaMs
	}
}

// SetSkew sets a per-node clock skew in milliseconds.
func (c *SimClock) SetSkew(nodeID int, skewMs int64) {
	c.skews[nodeID] = skewMs
}

// SimNetwork is a deterministic discrete-event network supporting asymmetric
// partitions, drops, duplicates, reordering, jitter, and crashed-node isolation.
type SimNetwork struct {
	clock      *SimClock
	rng        *Rand
	profile    FaultProfile
	blocked    map[[2]int]bool
	crashed    map[int]bool
	inFlight   []Envelope
	nextSeq    uint64
	SentCount  uint64
	DropCount  uint64
	DupCount   uint64
	DeliverCnt uint64
}

// NewSimNetwork constructs a deterministic simulated network.
func NewSimNetwork(clock *SimClock, rng *Rand, profile FaultProfile) *SimNetwork {
	return &SimNetwork{
		clock:   clock,
		rng:     rng,
		profile: profile,
		blocked: make(map[[2]int]bool),
		crashed: make(map[int]bool),
	}
}

// SetLinkBlocked blocks or unblocks one directional edge (from -> to).
func (n *SimNetwork) SetLinkBlocked(from, to int, blocked bool) {
	key := [2]int{from, to}
	if blocked {
		n.blocked[key] = true
	} else {
		delete(n.blocked, key)
	}
}

// ClearPartitions removes all active directional network partitions.
func (n *SimNetwork) ClearPartitions() {
	for k := range n.blocked {
		delete(n.blocked, k)
	}
}

// SetCrashed marks a node as crashed (dropping outbound/inbound traffic).
func (n *SimNetwork) SetCrashed(nodeID int, crashed bool) {
	if crashed {
		n.crashed[nodeID] = true
	} else {
		delete(n.crashed, nodeID)
	}
}

// Send enqueues a message subject to the active fault profile and partitions.
func (n *SimNetwork) Send(env Envelope) {
	n.SentCount++
	if n.crashed[env.From] || n.crashed[env.To] {
		n.DropCount++
		return
	}
	if n.blocked[[2]int{env.From, env.To}] {
		n.DropCount++
		return
	}
	if n.rng.Chance(n.profile.DropProb) {
		n.DropCount++
		return
	}

	payloadCopy := make([]byte, len(env.Payload))
	copy(payloadCopy, env.Payload)
	now := n.clock.Now()

	lat := n.sampleLatency()
	n.nextSeq++
	n.inFlight = append(n.inFlight, Envelope{
		From:      env.From,
		To:        env.To,
		Payload:   payloadCopy,
		SentAt:    now,
		DeliverAt: now + lat,
		seq:       n.nextSeq,
	})

	if n.rng.Chance(n.profile.DuplicateProb) {
		n.DupCount++
		dupCopy := make([]byte, len(env.Payload))
		copy(dupCopy, env.Payload)
		dupLat := lat + n.sampleLatency()
		n.nextSeq++
		n.inFlight = append(n.inFlight, Envelope{
			From:      env.From,
			To:        env.To,
			Payload:   dupCopy,
			SentAt:    now,
			DeliverAt: now + dupLat,
			seq:       n.nextSeq,
		})
	}
}

func (n *SimNetwork) sampleLatency() int64 {
	minL := n.profile.MinLatencyMs
	maxL := n.profile.MaxLatencyMs
	if minL < 1 {
		minL = 1
	}
	if maxL < minL {
		maxL = minL
	}
	lat := minL
	if maxL > minL {
		lat += n.rng.Int63n(maxL - minL + 1)
	}
	if n.rng.Chance(n.profile.ReorderProb) {
		lat += n.rng.Int63n(maxL-minL+1) + 5
	}
	return lat
}

// Receive returns all messages ready for delivery to nodeID at clock.Now().
func (n *SimNetwork) Receive(nodeID int) []Envelope {
	now := n.clock.Now()
	var ready []Envelope
	remaining := n.inFlight[:0]
	for _, env := range n.inFlight {
		if env.To == nodeID && env.DeliverAt <= now {
			if n.crashed[nodeID] || n.blocked[[2]int{env.From, env.To}] {
				n.DropCount++
				continue
			}
			ready = append(ready, env)
			n.DeliverCnt++
		} else {
			remaining = append(remaining, env)
		}
	}
	n.inFlight = remaining
	if len(ready) > 1 {
		sort.Slice(ready, func(i, j int) bool {
			if ready[i].DeliverAt != ready[j].DeliverAt {
				return ready[i].DeliverAt < ready[j].DeliverAt
			}
			return ready[i].seq < ready[j].seq
		})
	}
	return ready
}

// Close satisfies the Network interface.
func (n *SimNetwork) Close() error { return nil }

// SimStorage models a per-node filesystem with separate page-cache (staged) and
// fsynced (durable) byte slices so crashes can drop or tear unflushed writes.
type SimStorage struct {
	files        map[string]*simFileData
	TornWrites   uint64
	DroppedBytes uint64
}

type simFileData struct {
	staged  []byte
	durable []byte
}

// NewSimStorage creates an empty in-memory fault-injectable storage volume.
func NewSimStorage() *SimStorage {
	return &SimStorage{files: make(map[string]*simFileData)}
}

// Open opens or creates a simulated file.
func (s *SimStorage) Open(name string) (File, error) {
	d, ok := s.files[name]
	if !ok {
		d = &simFileData{}
		s.files[name] = d
	}
	return &simFile{data: d}, nil
}

// Remove deletes a simulated file.
func (s *SimStorage) Remove(name string) error {
	delete(s.files, name)
	return nil
}

// SyncDir flushes all pending file data in this storage volume.
func (s *SimStorage) SyncDir() error {
	for _, d := range s.files {
		d.durable = append(d.durable[:0], d.staged...)
	}
	return nil
}

// Crash simulates sudden power loss: any staged bytes beyond durable are either
// dropped completely or partially/torn-written to durable storage.
func (s *SimStorage) Crash(rng *Rand, tornWriteProb float64) {
	names := make([]string, 0, len(s.files))
	for name := range s.files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		d := s.files[name]
		if len(d.staged) > len(d.durable) {
			unflushed := len(d.staged) - len(d.durable)
			if unflushed > 1 && rng.Chance(tornWriteProb) {
				tearLen := 1 + rng.Intn(unflushed-1)
				torn := make([]byte, len(d.durable)+tearLen)
				copy(torn, d.durable)
				copy(torn[len(d.durable):], d.staged[len(d.durable):len(d.durable)+tearLen])
				// Flip a bit in the torn tail half the time to emulate partial sector corruption.
				if rng.Chance(0.5) {
					torn[len(torn)-1] ^= 0x5A
				}
				d.durable = torn
				s.TornWrites++
				s.DroppedBytes += uint64(unflushed - tearLen)
			} else {
				s.DroppedBytes += uint64(unflushed)
			}
		} else if len(d.staged) < len(d.durable) {
			// Unsynced truncation reverts on crash.
			s.DroppedBytes += uint64(len(d.durable) - len(d.staged))
		}
		d.staged = append(d.staged[:0], d.durable...)
	}
}

// InjectTornTail appends corrupt trailing bytes directly to a file's durable
// buffer to simulate a power-loss torn write during WAL append.
func (s *SimStorage) InjectTornTail(name string, garbage []byte) {
	d, ok := s.files[name]
	if !ok {
		return
	}
	d.durable = append(d.durable, garbage...)
	d.staged = append(d.staged[:0], d.durable...)
	s.TornWrites++
}

type simFile struct {
	data *simFileData
}

func (f *simFile) Append(p []byte) (int64, error) {
	off := int64(len(f.data.staged))
	f.data.staged = append(f.data.staged, p...)
	return off, nil
}

func (f *simFile) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	end := int(off) + len(p)
	if end > len(f.data.staged) {
		grown := make([]byte, end)
		copy(grown, f.data.staged)
		f.data.staged = grown
	}
	copy(f.data.staged[off:end], p)
	return len(p), nil
}

func (f *simFile) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || int(off) > len(f.data.staged) {
		return 0, io.EOF
	}
	n := copy(p, f.data.staged[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *simFile) ReadAll() ([]byte, error) {
	out := make([]byte, len(f.data.staged))
	copy(out, f.data.staged)
	return out, nil
}

func (f *simFile) Truncate(size int64) error {
	if size < 0 {
		return errors.New("negative truncate size")
	}
	if int(size) < len(f.data.staged) {
		f.data.staged = f.data.staged[:size]
	} else if int(size) > len(f.data.staged) {
		grown := make([]byte, size)
		copy(grown, f.data.staged)
		f.data.staged = grown
	}
	return nil
}

func (f *simFile) Sync() error {
	f.data.durable = append(f.data.durable[:0], f.data.staged...)
	return nil
}

func (f *simFile) Size() int64 {
	return int64(len(f.data.staged))
}

func (f *simFile) Close() error { return nil }

// RealClock uses the OS monotonic clock in milliseconds.
type RealClock struct {
	start time.Time
}

// NewRealClock creates a real-time monotonic clock.
func NewRealClock() *RealClock {
	return &RealClock{start: time.Now()}
}

// Now returns elapsed milliseconds since clock creation.
func (c *RealClock) Now() int64 {
	return time.Since(c.start).Milliseconds()
}

// NodeNow returns Now() in real mode.
func (c *RealClock) NodeNow(_ int) int64 {
	return c.Now()
}

// RealStorage stores WAL and snapshot files on local disk with real fsync.
type RealStorage struct {
	dir string
}

// NewRealStorage creates a disk-backed Storage rooted at dir.
func NewRealStorage(dir string) (*RealStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &RealStorage{dir: dir}, nil
}

// Open opens or creates a real OS file inside dir.
func (s *RealStorage) Open(name string) (File, error) {
	p := filepath.Join(s.dir, filepath.Base(name))
	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	return &realFile{f: f}, nil
}

// Remove deletes a file from dir.
func (s *RealStorage) Remove(name string) error {
	err := os.Remove(filepath.Join(s.dir, filepath.Base(name)))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// SyncDir fsyncs the directory metadata.
func (s *RealStorage) SyncDir() error {
	d, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

type realFile struct {
	mu sync.Mutex
	f  *os.File
}

func (r *realFile) Append(p []byte) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	off, err := r.f.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, err
	}
	_, err = r.f.Write(p)
	return off, err
}

func (r *realFile) WriteAt(p []byte, off int64) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.f.WriteAt(p, off)
}

func (r *realFile) ReadAt(p []byte, off int64) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.f.ReadAt(p, off)
}

func (r *realFile) ReadAll() ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, err := r.f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return io.ReadAll(r.f)
}

func (r *realFile) Truncate(size int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.f.Truncate(size)
}

func (r *realFile) Sync() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.f.Sync()
}

func (r *realFile) Size() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	st, err := r.f.Stat()
	if err != nil {
		return 0
	}
	return st.Size()
}

func (r *realFile) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.f.Close()
}

// TCPNetwork implements Network over local TCP sockets with length-prefixed framing.
type TCPNetwork struct {
	mu       sync.Mutex
	addrs    map[int]string
	listener map[int]net.Listener
	inbox    map[int][]Envelope
	conns    map[[2]int]net.Conn
	closed   bool
	wg       sync.WaitGroup
}

// NewTCPNetwork binds one local TCP listener per nodeID on ephemeral loopback ports.
func NewTCPNetwork(nodeIDs []int) (*TCPNetwork, error) {
	tn := &TCPNetwork{
		addrs:    make(map[int]string, len(nodeIDs)),
		listener: make(map[int]net.Listener, len(nodeIDs)),
		inbox:    make(map[int][]Envelope, len(nodeIDs)),
		conns:    make(map[[2]int]net.Conn),
	}
	for _, id := range nodeIDs {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			_ = tn.Close()
			return nil, fmt.Errorf("listen node %d: %w", id, err)
		}
		tn.listener[id] = ln
		tn.addrs[id] = ln.Addr().String()
		tn.wg.Add(1)
		go tn.acceptLoop(id, ln)
	}
	return tn, nil
}

// Addr returns the bound TCP address for nodeID.
func (t *TCPNetwork) Addr(nodeID int) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.addrs[nodeID]
}

func (t *TCPNetwork) acceptLoop(nodeID int, ln net.Listener) {
	defer t.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		t.wg.Add(1)
		go t.readConn(nodeID, conn)
	}
}

func (t *TCPNetwork) readConn(nodeID int, conn net.Conn) {
	defer t.wg.Done()
	defer conn.Close()
	br := bufio.NewReader(conn)
	var hdr [12]byte
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return
		}
		from := int(binary.BigEndian.Uint32(hdr[0:4]))
		to := int(binary.BigEndian.Uint32(hdr[4:8]))
		plen := binary.BigEndian.Uint32(hdr[8:12])
		if plen > 16*1024*1024 {
			return
		}
		payload := make([]byte, plen)
		if _, err := io.ReadFull(br, payload); err != nil {
			return
		}
		t.mu.Lock()
		if !t.closed {
			t.inbox[nodeID] = append(t.inbox[nodeID], Envelope{
				From:    from,
				To:      to,
				Payload: payload,
			})
		}
		t.mu.Unlock()
	}
}

// Send writes a length-prefixed frame over TCP to env.To.
func (t *TCPNetwork) Send(env Envelope) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	key := [2]int{env.From, env.To}
	conn := t.conns[key]
	addr := t.addrs[env.To]
	t.mu.Unlock()

	if addr == "" {
		return
	}
	if conn == nil {
		c, err := net.DialTimeout("tcp", addr, 250*time.Millisecond)
		if err != nil {
			return
		}
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			_ = c.Close()
			return
		}
		if existing, ok := t.conns[key]; ok {
			_ = c.Close()
			conn = existing
		} else {
			t.conns[key] = c
			conn = c
		}
		t.mu.Unlock()
	}

	frame := make([]byte, 12+len(env.Payload))
	binary.BigEndian.PutUint32(frame[0:4], uint32(env.From))
	binary.BigEndian.PutUint32(frame[4:8], uint32(env.To))
	binary.BigEndian.PutUint32(frame[8:12], uint32(len(env.Payload)))
	copy(frame[12:], env.Payload)

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	_ = conn.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
	_, err := conn.Write(frame)
	if err != nil {
		_ = conn.Close()
		delete(t.conns, key)
	}
	t.mu.Unlock()
}

// Receive drains all buffered TCP envelopes for nodeID.
func (t *TCPNetwork) Receive(nodeID int) []Envelope {
	t.mu.Lock()
	defer t.mu.Unlock()
	msgs := t.inbox[nodeID]
	if len(msgs) == 0 {
		return nil
	}
	t.inbox[nodeID] = nil
	return msgs
}

// Close shuts down all TCP listeners and outbound connections.
func (t *TCPNetwork) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	for _, ln := range t.listener {
		_ = ln.Close()
	}
	for _, c := range t.conns {
		_ = c.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
	return nil
}
