package sim

import (
	"testing"

	"raft/raft"
)

// selfish claims leadership of term 1 immediately, which is unsafe.
type selfish struct{ id uint64 }

func (s selfish) Tick()                  {}
func (s selfish) Propose([]byte) bool    { return false }
func (s selfish) Compact(uint64, []byte) {}
func (s selfish) Step(raft.Message)      {}
func (s selfish) Ready() raft.Ready      { return raft.Ready{} }
func (s selfish) Status() raft.Status {
	return raft.Status{ID: s.id, Role: raft.Leader, Term: 1}
}

func TestDetectsTwoLeadersInOneTerm(t *testing.T) {
	c := New(3, 1, func(cfg raft.Config) Node { return selfish{cfg.ID} })
	if c.Run(1) == nil {
		t.Fatal("expected a safety violation")
	}
}
