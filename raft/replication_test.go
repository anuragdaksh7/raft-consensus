package raft_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"raft/raft"
	"raft/sim"
)

// node returns node 1 of a 3-node cluster with a saved log of the given terms.
func node(term uint64, logTerms ...uint64) *raft.Raft {
	var log []raft.Entry
	for i, t := range logTerms {
		log = append(log, raft.Entry{Index: uint64(i + 1), Term: t, Command: []byte("old")})
	}
	return raft.New(raft.Config{
		ID: 1, Peers: []uint64{2, 3}, ElectionTicks: 10, HeartbeatTicks: 1,
		Rand:      rand.New(rand.NewPCG(1, 1)),
		HardState: raft.HardState{Term: term}, Log: log,
	})
}

func TestVoteNeedsUpToDateLog(t *testing.T) {
	// The voter's log ends at index 3, term 2.
	cases := []struct {
		name        string
		index, term uint64
		want        bool
	}{
		{"older last term, longer log", 9, 1, false},
		{"same term, shorter log", 2, 2, false},
		{"identical log", 3, 2, true},
		{"newer last term, shorter log", 1, 3, true},
	}
	for _, tc := range cases {
		r := node(3, 1, 2, 2)
		r.Step(raft.Message{Type: raft.RequestVote, From: 2, To: 1, Term: 4,
			LogIndex: tc.index, LogTerm: tc.term})
		msgs := r.Ready().Messages
		if len(msgs) != 1 || msgs[0].Success != tc.want {
			t.Errorf("%s: want granted=%v, got %+v", tc.name, tc.want, msgs)
		}
	}
}

func TestDoesNotCommitOldTermByCounting(t *testing.T) {
	r := node(1, 1) // one uncommitted entry from term 1
	for r.Status().Role != raft.Candidate {
		r.Tick()
	}
	term := r.Status().Term
	r.Step(raft.Message{Type: raft.RequestVoteResponse, From: 2, To: 1, Term: term, Success: true})

	last := uint64(1)
	note := func() {
		if e := r.Ready().Entries; len(e) > 0 {
			last = e[len(e)-1].Index
		}
	}
	ack := func(index uint64) {
		r.Step(raft.Message{Type: raft.AppendEntriesResponse, From: 2, To: 1,
			Term: term, Success: true, LogIndex: index})
	}

	note()
	ack(1)
	if c := r.Status().Commit; c != 0 {
		t.Fatalf("committed %d: an old-term entry alone must not be committed", c)
	}
	if !r.Propose([]byte("new")) {
		t.Fatal("leader refused a proposal")
	}
	note()
	ack(last)
	if c := r.Status().Commit; c != last {
		t.Fatalf("commit = %d, want %d", c, last)
	}
}

// settled returns a 5-node cluster that has a leader.
func settled(t *testing.T, seed uint64) (*sim.Cluster, uint64) {
	t.Helper()
	c := cluster(5, seed)
	run(t, c, 200)
	return c, oneLeader(t, c, seed).ID
}

func propose(t *testing.T, c *sim.Cluster, id uint64, command string) {
	t.Helper()
	if !c.Propose(id, command) {
		t.Fatalf("node %d refused %q", id, command)
	}
}

func allApplied(t *testing.T, c *sim.Cluster, seed uint64, want ...string) {
	t.Helper()
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	for _, id := range c.IDs {
		if got := c.Applied(id); !slices.Equal(got, want) {
			t.Fatalf("seed %d: node %d applied %v, want %v", seed, id, got, want)
		}
	}
}

func TestProposeOnlyOnLeader(t *testing.T) {
	c, leader := settled(t, 1)
	for _, id := range c.IDs {
		if got := c.Propose(id, "x"); got != (id == leader) {
			t.Fatalf("node %d (leader is %d): Propose = %v", id, leader, got)
		}
	}
}

func TestReplicatesToAll(t *testing.T) {
	for seed := range uint64(seeds) {
		c, leader := settled(t, seed)
		propose(t, c, leader, "a")
		propose(t, c, leader, "b")
		run(t, c, 50)
		allApplied(t, c, seed, "a", "b")
	}
}

func TestNoCommitWithoutMajority(t *testing.T) {
	for seed := range uint64(seeds) {
		c, leader := settled(t, seed)
		down := 0
		for _, id := range c.IDs {
			if id != leader && down < 3 {
				c.Crash(id)
				down++
			}
		}
		propose(t, c, leader, "a")
		run(t, c, 100)
		for _, id := range c.IDs {
			if got := c.Applied(id); len(got) != 0 {
				t.Fatalf("seed %d: node %d applied %v without a majority", seed, id, got)
			}
		}
	}
}

func TestLaggingFollowerCatchesUp(t *testing.T) {
	for seed := range uint64(seeds) {
		c, leader := settled(t, seed)
		slow := leader%5 + 1
		c.Crash(slow)
		var want []string
		for i := range 20 {
			want = append(want, fmt.Sprint(i))
			propose(t, c, leader, want[i])
			run(t, c, 2)
		}
		c.Restart(slow)
		run(t, c, 200)
		allApplied(t, c, seed, want...)
	}
}

func TestRepairsDivergentLog(t *testing.T) {
	for seed := range uint64(seeds) {
		c, old := settled(t, seed)
		c.Isolate(old)
		propose(t, c, old, "lost1")
		propose(t, c, old, "lost2")
		run(t, c, 200)
		next := oneLeader(t, c, seed).ID
		propose(t, c, next, "kept")
		run(t, c, 50)
		c.Heal()
		run(t, c, 200)
		allApplied(t, c, seed, "kept")
	}
}

func TestReplicationOnUnreliableNetwork(t *testing.T) {
	for seed := range uint64(seeds) {
		c := cluster(5, seed)
		c.DropRate, c.MaxDelay = 0.2, 5
		for round := range 20 {
			id := c.IDs[(int(seed)+round)%len(c.IDs)]
			if round%2 == 0 {
				c.Crash(id)
			} else {
				c.Isolate(id)
			}
			for i := range 10 {
				for _, to := range c.IDs {
					c.Propose(to, fmt.Sprintf("%d-%d-%d", round, i, to))
				}
				run(t, c, 5)
			}
			c.Restart(id)
			c.Heal()
		}
		c.DropRate, c.MaxDelay = 0, 1
		run(t, c, 300)
		propose(t, c, oneLeader(t, c, seed).ID, "final")
		run(t, c, 100)
		want := c.Applied(c.IDs[0])
		if len(want) == 0 || want[len(want)-1] != "final" {
			t.Fatalf("seed %d: final command not applied: %v", seed, want)
		}
		allApplied(t, c, seed, want...)
	}
}

func TestNewLeaderCommitsOldEntriesWithoutProposal(t *testing.T) {
	r := node(1, 1) // one uncommitted entry from term 1
	for r.Status().Role != raft.Candidate {
		r.Tick()
	}
	term := r.Status().Term
	r.Step(raft.Message{Type: raft.RequestVoteResponse, From: 2, To: 1, Term: term, Success: true})
	r.Step(raft.Message{Type: raft.AppendEntriesResponse, From: 2, To: 1,
		Term: term, Success: true, LogIndex: 2})
	if c := r.Status().Commit; c != 2 {
		t.Fatalf("commit = %d, want 2", c)
	}
}

func TestReadyEntriesAfterRewrite(t *testing.T) {
	r := node(1)
	send := func(term, prev, prevTerm uint64, entries ...raft.Entry) {
		r.Step(raft.Message{Type: raft.AppendEntries, From: 2, To: 1, Term: term,
			LogIndex: prev, LogTerm: prevTerm, Entries: entries})
	}
	// Two messages before Ready; the second rewrites index 2.
	send(1, 0, 0, raft.Entry{Index: 1, Term: 1}, raft.Entry{Index: 2, Term: 1})
	send(2, 1, 1, raft.Entry{Index: 2, Term: 2})

	var got [][2]uint64
	for _, e := range r.Ready().Entries {
		got = append(got, [2]uint64{e.Index, e.Term})
	}
	if want := [][2]uint64{{1, 1}, {2, 2}}; !slices.Equal(got, want) {
		t.Fatalf("entries to save (index, term) = %v, want %v", got, want)
	}
}

func TestSnapshotsOnUnreliableNetwork(t *testing.T) {
	for seed := range uint64(seeds) {
		c := cluster(5, seed)
		c.DropRate, c.MaxDelay, c.SnapshotEvery = 0.2, 5, 5
		for round := range 20 {
			id := c.IDs[(int(seed)+round)%len(c.IDs)]
			if round%2 == 0 {
				c.Crash(id)
			} else {
				c.Isolate(id)
			}
			for i := range 10 {
				for _, to := range c.IDs {
					c.Propose(to, fmt.Sprintf("%d-%d-%d", round, i, to))
				}
				run(t, c, 5)
			}
			c.Restart(id)
			c.Heal()
		}
		c.DropRate, c.MaxDelay = 0, 1
		run(t, c, 300)
		propose(t, c, oneLeader(t, c, seed).ID, "final")
		run(t, c, 100)
		want := c.Applied(c.IDs[0])
		if len(want) == 0 || want[len(want)-1] != "final" {
			t.Fatalf("seed %d: final command not applied: %v", seed, want)
		}
		allApplied(t, c, seed, want...)
	}
}

func TestFarBehindFollowerGetsSnapshot(t *testing.T) {
	for seed := range uint64(seeds) {
		c := cluster(5, seed)
		c.SnapshotEvery = 5
		run(t, c, 200)
		leader := oneLeader(t, c, seed).ID
		slow := leader%5 + 1
		c.Crash(slow)
		var want []string
		for i := range 30 {
			want = append(want, fmt.Sprint(i))
			propose(t, c, leader, want[i])
			run(t, c, 3)
		}
		c.Restart(slow)
		run(t, c, 200)
		allApplied(t, c, seed, want...)
	}
}

func TestOldAppendAfterCompaction(t *testing.T) {
	r := node(1)
	entries := []raft.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1}}
	msg := raft.Message{Type: raft.AppendEntries, From: 2, To: 1, Term: 1, Entries: entries, Commit: 2}
	r.Step(msg)
	r.Ready()
	r.Compact(2, nil)
	r.Ready()

	r.Step(msg) // a delayed duplicate, now partly covered by the snapshot
	rd := r.Ready()
	if len(rd.Entries) != 0 || len(rd.Messages) != 1 || !rd.Messages[0].Success || rd.Messages[0].LogIndex != 3 {
		t.Fatalf("unexpected response: %+v", rd)
	}
}
