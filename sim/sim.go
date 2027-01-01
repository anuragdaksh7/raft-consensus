// Package sim runs a cluster on a fake network and clock. Everything is driven
// by one seed, so any failure can be replayed exactly.
package sim

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"

	"raft/raft"
)

// Node is what the simulator drives. *raft.Raft implements it.
type Node interface {
	Tick()
	Propose(command []byte) bool
	Step(raft.Message)
	Ready() raft.Ready
	Status() raft.Status
}

// Factory builds a node, both on first boot and after a crash.
type Factory func(raft.Config) Node

type disk struct {
	hard raft.HardState
	log  []raft.Entry
}

type envelope struct {
	at  int
	msg raft.Message
}

type Cluster struct {
	// DropRate is the chance that a message is lost.
	DropRate float64
	// MaxDelay is the longest delivery time in ticks; above 1 reorders messages.
	MaxDelay int

	IDs     []uint64
	factory Factory
	seed    uint64
	rng     *rand.Rand
	now     int
	nodes   map[uint64]Node // missing while crashed
	disks   map[uint64]*disk
	boots   map[uint64]uint64
	cut     map[uint64]bool
	queue   []envelope
	leaders map[uint64]uint64 // term -> the leader seen in it
	err     error

	applied   map[uint64][]raft.Entry // per node, since its last boot
	committed map[uint64]raft.Entry   // index -> what was first applied there
}

// New starts a cluster of size nodes with IDs 1..size.
func New(size int, seed uint64, factory Factory) *Cluster {
	c := &Cluster{
		MaxDelay: 1,
		factory:  factory,
		seed:     seed,
		rng:      rand.New(rand.NewPCG(seed, 0)),
		nodes:    map[uint64]Node{},
		disks:    map[uint64]*disk{},
		boots:    map[uint64]uint64{},
		cut:      map[uint64]bool{},
		leaders:  map[uint64]uint64{},

		applied:   map[uint64][]raft.Entry{},
		committed: map[uint64]raft.Entry{},
	}
	for id := uint64(1); id <= uint64(size); id++ {
		c.IDs = append(c.IDs, id)
		c.disks[id] = &disk{}
	}
	for _, id := range c.IDs {
		c.Restart(id)
	}
	return c
}

// Restart boots a crashed node from what it had saved.
func (c *Cluster) Restart(id uint64) {
	if c.nodes[id] != nil {
		return
	}
	var peers []uint64
	for _, p := range c.IDs {
		if p != id {
			peers = append(peers, p)
		}
	}
	c.boots[id]++
	c.applied[id] = nil // a restarted node applies its log again
	d := c.disks[id]
	c.nodes[id] = c.factory(raft.Config{
		ID:             id,
		Peers:          peers,
		ElectionTicks:  10,
		HeartbeatTicks: 1,
		Rand:           rand.New(rand.NewPCG(c.seed, id<<32|c.boots[id])),
		HardState:      d.hard,
		Log:            append([]raft.Entry(nil), d.log...),
	})
}

// Crash stops a node. Only what it saved survives.
func (c *Cluster) Crash(id uint64) { delete(c.nodes, id) }

// Propose offers a command to a node and reports whether it accepted it.
func (c *Cluster) Propose(id uint64, command string) bool {
	n := c.nodes[id]
	if n == nil {
		return false
	}
	ok := n.Propose([]byte(command))
	c.collect(id)
	return ok
}

// Applied returns the commands a node has applied since its last boot, leaving
// out empty entries such as a new leader's no-op.
func (c *Cluster) Applied(id uint64) []string {
	var out []string
	for _, e := range c.applied[id] {
		if len(e.Command) > 0 {
			out = append(out, string(e.Command))
		}
	}
	return out
}

// Err returns the first safety violation seen so far.
func (c *Cluster) Err() error { return c.err }

func (c *Cluster) fail(format string, args ...any) {
	if c.err == nil {
		c.err = fmt.Errorf("seed %d, tick %d: "+format,
			append([]any{c.seed, c.now}, args...)...)
	}
}

// apply checks that every node applies the same entries in the same order.
func (c *Cluster) apply(id uint64, entries []raft.Entry) {
	for _, e := range entries {
		if want := uint64(len(c.applied[id]) + 1); e.Index != want {
			c.fail("node %d applied index %d, expected %d", id, e.Index, want)
			return
		}
		if first, ok := c.committed[e.Index]; !ok {
			c.committed[e.Index] = e
		} else if first.Term != e.Term || !bytes.Equal(first.Command, e.Command) {
			c.fail("node %d applied a different entry at index %d", id, e.Index)
		}
		c.applied[id] = append(c.applied[id], e)
	}
}

// Isolate cuts a node off from all others, in both directions.
func (c *Cluster) Isolate(id uint64) { c.cut[id] = true }

// Heal reconnects every isolated node.
func (c *Cluster) Heal() { clear(c.cut) }

// Run advances the cluster and returns the first safety violation, if any.
func (c *Cluster) Run(ticks int) error {
	for range ticks {
		c.now++
		var later []envelope
		due := c.queue
		c.queue = nil
		for _, e := range due {
			if e.at > c.now {
				later = append(later, e)
				continue
			}
			to := c.nodes[e.msg.To]
			if to == nil || c.cut[e.msg.From] || c.cut[e.msg.To] {
				continue
			}
			to.Step(e.msg)
			c.collect(e.msg.To)
		}
		c.queue = append(later, c.queue...)
		for _, id := range c.IDs {
			if n := c.nodes[id]; n != nil {
				n.Tick()
				c.collect(id)
			}
		}
		if c.err != nil {
			return c.err
		}
	}
	return nil
}

// collect saves a node's state, then puts its messages on the network.
func (c *Cluster) collect(id uint64) {
	n, d := c.nodes[id], c.disks[id]
	rd := n.Ready()
	if rd.HardState != nil {
		d.hard = *rd.HardState
	}
	if len(rd.Entries) > 0 {
		keep := int(rd.Entries[0].Index) - 1
		if keep < 0 || keep > len(d.log) {
			c.fail("node %d saved index %d after a log of %d", id, keep+1, len(d.log))
			return
		}
		d.log = append(d.log[:keep:keep], rd.Entries...)
	}
	c.apply(id, rd.Committed)
	for _, m := range rd.Messages {
		m.Entries = slices.Clone(m.Entries) // a real network shares no memory
		if c.rng.Float64() < c.DropRate {
			continue
		}
		delay := 1 + c.rng.IntN(max(c.MaxDelay, 1))
		c.queue = append(c.queue, envelope{at: c.now + delay, msg: m})
	}

	s := n.Status()
	if s.Role != raft.Leader {
		return
	}
	if other, ok := c.leaders[s.Term]; ok && other != id {
		c.fail("nodes %d and %d both lead term %d", other, id, s.Term)
	}
	c.leaders[s.Term] = id
}

// Leaders returns the connected, running nodes that believe they lead.
func (c *Cluster) Leaders() []raft.Status {
	var out []raft.Status
	for _, id := range c.IDs {
		if n := c.nodes[id]; n != nil && !c.cut[id] {
			if s := n.Status(); s.Role == raft.Leader {
				out = append(out, s)
			}
		}
	}
	return out
}
