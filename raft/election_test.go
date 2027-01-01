package raft_test

import (
	"testing"

	"raft/raft"
	"raft/sim"
)

const seeds = 100

func cluster(size int, seed uint64) *sim.Cluster {
	return sim.New(size, seed, func(c raft.Config) sim.Node { return raft.New(c) })
}

func run(t *testing.T, c *sim.Cluster, ticks int) {
	t.Helper()
	if err := c.Run(ticks); err != nil {
		t.Fatal(err)
	}
}

func oneLeader(t *testing.T, c *sim.Cluster, seed uint64) raft.Status {
	t.Helper()
	l := c.Leaders()
	if len(l) != 1 {
		t.Fatalf("seed %d: want 1 leader, got %d", seed, len(l))
	}
	return l[0]
}

func TestElectsOneLeader(t *testing.T) {
	for seed := range uint64(seeds) {
		c := cluster(5, seed)
		run(t, c, 200)
		oneLeader(t, c, seed)
	}
}

func TestStableLeaderKeepsItsTerm(t *testing.T) {
	for seed := range uint64(seeds) {
		c := cluster(5, seed)
		run(t, c, 200)
		before := oneLeader(t, c, seed)
		run(t, c, 500)
		if after := oneLeader(t, c, seed); after.Term != before.Term {
			t.Fatalf("seed %d: term moved from %d to %d", seed, before.Term, after.Term)
		}
	}
}

func TestReplacesCrashedLeader(t *testing.T) {
	for seed := range uint64(seeds) {
		c := cluster(5, seed)
		run(t, c, 200)
		old := oneLeader(t, c, seed)
		c.Crash(old.ID)
		run(t, c, 200)
		if next := oneLeader(t, c, seed); next.Term <= old.Term {
			t.Fatalf("seed %d: new leader has stale term %d", seed, next.Term)
		}
		c.Restart(old.ID)
		run(t, c, 200)
		oneLeader(t, c, seed)
	}
}

func TestNoLeaderWithoutMajority(t *testing.T) {
	for seed := range uint64(seeds) {
		c := cluster(5, seed)
		for _, id := range c.IDs[:3] {
			c.Crash(id)
		}
		run(t, c, 300)
		if n := len(c.Leaders()); n != 0 {
			t.Fatalf("seed %d: %d leaders with only 2 of 5 nodes", seed, n)
		}
	}
}

func TestSafeOnUnreliableNetwork(t *testing.T) {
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
			run(t, c, 50)
			c.Restart(id)
			c.Heal()
		}
		c.DropRate, c.MaxDelay = 0, 1
		run(t, c, 300)
		oneLeader(t, c, seed)
	}
}
