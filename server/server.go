// Package server runs one node of the cluster: it connects the Raft rules to
// the disk, the network and the key-value store.
package server

import (
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"time"

	"raft/kv"
	"raft/raft"
	"raft/storage"
	"raft/transport"
)

const (
	defaultTick    = 50 * time.Millisecond
	electionTicks  = 10
	heartbeatTicks = 1
	defaultEvery   = 1000
)

// ErrStopped is returned once the server is closed or has failed.
var ErrStopped = errors.New("server: stopped")

// NotLeaderError means the command was not accepted; retry on the leader.
type NotLeaderError struct{ Leader uint64 } // Leader is raft.None if unknown

func (e NotLeaderError) Error() string {
	return fmt.Sprintf("server: not the leader (leader is %d)", e.Leader)
}

type Config struct {
	ID     uint64
	Listen string            // address for Raft traffic
	Peers  map[uint64]string // the other nodes' Raft addresses
	Dir    string            // where this node keeps its log
	Tick   time.Duration     // zero means 50ms

	// SnapshotEvery is how many entries to apply between snapshots. Zero
	// means 1000.
	SnapshotEvery uint64
}

type proposal struct {
	id     string
	data   []byte
	result chan error // buffered, receives exactly one value
}

type Server struct {
	cfg   Config
	raft  *raft.Raft // used only by the run goroutine
	disk  *storage.Store
	net   *transport.Transport
	store *kv.Store

	inbox     chan raft.Message
	proposals chan proposal
	cancels   chan string
	waiting   map[string]chan error // used only by the run goroutine
	applied   uint64                // used only by the run goroutine
	snapshot  uint64                // index of the last snapshot; run goroutine only

	stop     chan struct{} // closed to ask run to exit
	done     chan struct{} // closed when run has exited
	stopOnce sync.Once
	closing  sync.Once

	mu     sync.Mutex
	status raft.Status
	err    error
}

// Start restores the node from cfg.Dir and joins the cluster.
func Start(cfg Config) (*Server, error) {
	if cfg.Tick == 0 {
		cfg.Tick = defaultTick
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = defaultEvery
	}
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, err
	}
	disk, hard, log, err := storage.Open(cfg.Dir)
	if err != nil {
		return nil, err
	}

	snap := disk.Snapshot()
	store := kv.New()
	if snap.Index > 0 {
		if err := store.Restore(snap.Data); err != nil {
			disk.Close()
			return nil, fmt.Errorf("server: restore snapshot: %w", err)
		}
	}

	var peers []uint64
	for id := range cfg.Peers {
		peers = append(peers, id)
	}
	s := &Server{
		cfg:  cfg,
		disk: disk,
		raft: raft.New(raft.Config{
			ID:             cfg.ID,
			Peers:          peers,
			ElectionTicks:  electionTicks,
			HeartbeatTicks: heartbeatTicks,
			Rand:           rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
			HardState:      hard,
			Snapshot:       snap,
			Log:            log,
		}),
		store:     store,
		applied:   snap.Index,
		snapshot:  snap.Index,
		inbox:     make(chan raft.Message, 256),
		proposals: make(chan proposal),
		cancels:   make(chan string),
		waiting:   map[string]chan error{},
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
	}
	s.status = s.raft.Status()

	s.net, err = transport.Listen(cfg.Listen, func(m raft.Message) {
		select {
		case s.inbox <- m:
		case <-s.stop:
		}
	})
	if err != nil {
		disk.Close()
		return nil, err
	}
	for id, addr := range cfg.Peers {
		s.net.AddPeer(id, addr)
	}

	go s.run()
	return s, nil
}

// run is the only goroutine that touches the Raft node.
func (s *Server) run() {
	defer close(s.done)
	ticker := time.NewTicker(s.cfg.Tick)
	defer ticker.Stop()

	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			s.raft.Tick()
		case m := <-s.inbox:
			// Ignore strangers and misdirected messages.
			if _, ok := s.cfg.Peers[m.From]; !ok || m.To != s.cfg.ID {
				continue
			}
			s.raft.Step(m)
		case p := <-s.proposals:
			if !s.raft.Propose(p.data) {
				p.result <- NotLeaderError{Leader: s.raft.Status().Leader}
				continue
			}
			s.waiting[p.id] = p.result
		case id := <-s.cancels:
			delete(s.waiting, id)
		}
		err := s.handleReady()
		if err == nil {
			err = s.maybeSnapshot()
		}
		if err != nil {
			// After a failed save the log may hold a partial record, and
			// carrying on could break Raft's promises. Stop.
			s.mu.Lock()
			s.err = err
			s.mu.Unlock()
			s.stopOnce.Do(func() { close(s.stop) })
			return
		}
	}
}

// handleReady carries out Raft's pending work. The order matters: nothing is
// sent until the state it depends on is on disk.
func (s *Server) handleReady() error {
	rd := s.raft.Ready()
	if rd.Snapshot != nil {
		if err := s.disk.SaveSnapshot(*rd.Snapshot); err != nil {
			return fmt.Errorf("server: save snapshot: %w", err)
		}
	}
	if err := s.disk.Save(rd.HardState, rd.Entries); err != nil {
		return fmt.Errorf("server: save: %w", err)
	}
	for _, m := range rd.Messages {
		s.net.Send(m)
	}
	// A snapshot from the leader is ahead of the store.
	if snap := rd.Snapshot; snap != nil && snap.Index > s.applied {
		if err := s.store.Restore(snap.Data); err != nil {
			return fmt.Errorf("server: restore snapshot: %w", err)
		}
		s.applied, s.snapshot = snap.Index, snap.Index
	}
	for _, e := range rd.Committed {
		c, err := s.store.Apply(e.Command)
		if err != nil {
			return fmt.Errorf("server: apply index %d: %w", e.Index, err)
		}
		if result, ok := s.waiting[c.ID]; ok {
			delete(s.waiting, c.ID)
			result <- nil
		}
		s.applied = e.Index
	}
	s.mu.Lock()
	s.status = s.raft.Status()
	s.mu.Unlock()
	return nil
}

// maybeSnapshot compacts the log once enough entries have been applied.
func (s *Server) maybeSnapshot() error {
	if s.applied-s.snapshot < s.cfg.SnapshotEvery {
		return nil
	}
	data, err := s.store.Snapshot()
	if err != nil {
		return fmt.Errorf("server: snapshot: %w", err)
	}
	s.raft.Compact(s.applied, data)
	s.snapshot = s.applied
	return s.handleReady()
}

// Do replicates a command and returns once this node has applied it. It sets
// the command's ID. If ctx ends first, the outcome is unknown: the command may
// still be committed later.
func (s *Server) Do(ctx context.Context, c kv.Command) error {
	c.ID = crand.Text()
	data, err := kv.Encode(c)
	if err != nil {
		return err
	}
	p := proposal{id: c.ID, data: data, result: make(chan error, 1)}
	select {
	case s.proposals <- p:
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return ErrStopped
	}
	select {
	case err := <-p.result:
		return err
	case <-ctx.Done():
		select {
		case s.cancels <- c.ID:
		case <-s.done:
		}
		return ctx.Err()
	case <-s.done:
		return ErrStopped
	}
}

// Get reads this node's copy, which may be behind the leader's.
func (s *Server) Get(key string) (string, bool) { return s.store.Get(key) }

// Status reports the node's current Raft state.
func (s *Server) Status() raft.Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

// Done is closed when the server stops; Err then says why, if it failed.
func (s *Server) Done() <-chan struct{} { return s.done }

func (s *Server) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Close stops the node. It is safe to call more than once.
func (s *Server) Close() error {
	var err error
	s.closing.Do(func() {
		s.stopOnce.Do(func() { close(s.stop) })
		<-s.done
		err = errors.Join(s.net.Close(), s.disk.Close())
	})
	return err
}
