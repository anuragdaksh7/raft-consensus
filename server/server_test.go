package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"raft/kv"
	"raft/raft"
)

type cluster struct {
	t     *testing.T
	addrs map[uint64]string
	dirs  map[uint64]string
	nodes map[uint64]*Server // missing while down
	every uint64             // Config.SnapshotEvery
}

func newCluster(t *testing.T) *cluster { return newClusterEvery(t, 0) }

func newClusterEvery(t *testing.T, every uint64) *cluster {
	t.Helper()
	c := &cluster{t: t, addrs: map[uint64]string{}, dirs: map[uint64]string{}, nodes: map[uint64]*Server{}, every: every}
	for id := uint64(1); id <= 3; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.addrs[id] = l.Addr().String()
		l.Close()
		c.dirs[id] = t.TempDir()
	}
	for id := range c.addrs {
		c.start(id)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.kill(id)
		}
	})
	return c
}

func (c *cluster) start(id uint64) {
	c.t.Helper()
	peers := map[uint64]string{}
	for p, addr := range c.addrs {
		if p != id {
			peers[p] = addr
		}
	}
	s, err := Start(Config{ID: id, Listen: c.addrs[id], Peers: peers, Dir: c.dirs[id],
		Tick: 10 * time.Millisecond, SnapshotEvery: c.every})
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[id] = s
}

func (c *cluster) kill(id uint64) {
	c.nodes[id].Close()
	delete(c.nodes, id)
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func (c *cluster) leader() (id uint64) {
	c.t.Helper()
	eventually(c.t, "a leader", func() bool {
		for i, s := range c.nodes {
			if s.Status().Role == raft.Leader {
				id = i
				return true
			}
		}
		return false
	})
	return id
}

// put retries, because leadership can move at any time.
func (c *cluster) put(key, value string) {
	c.t.Helper()
	eventually(c.t, "put "+key, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		return c.nodes[c.leader()].Do(ctx, kv.Command{Op: kv.Put, Key: key, Value: value}) == nil
	})
}

func (c *cluster) everyNodeHas(key, value string) {
	c.t.Helper()
	eventually(c.t, fmt.Sprintf("every node to have %s=%s", key, value), func() bool {
		for _, s := range c.nodes {
			if v, ok := s.Get(key); !ok || v != value {
				return false
			}
		}
		return true
	})
}

func TestReplicatesWrites(t *testing.T) {
	c := newCluster(t)
	c.put("a", "1")
	c.everyNodeHas("a", "1")
}

func TestFollowerRejectsWrites(t *testing.T) {
	c := newCluster(t)
	c.put("a", "1")
	c.everyNodeHas("a", "1")
	follower := c.leader()%3 + 1
	err := c.nodes[follower].Do(context.Background(), kv.Command{Op: kv.Put, Key: "b", Value: "2"})
	var nl NotLeaderError
	if !errors.As(err, &nl) {
		t.Fatalf("err = %v, want NotLeaderError", err)
	}
}

func TestSurvivesLeaderCrash(t *testing.T) {
	c := newCluster(t)
	c.put("a", "1")
	old := c.leader()
	c.kill(old)
	c.put("b", "2")
	c.start(old) // it catches up
	c.everyNodeHas("a", "1")
	c.everyNodeHas("b", "2")
}

func TestKeepsDataAcrossFullRestart(t *testing.T) {
	c := newCluster(t)
	c.put("a", "1")
	for id := uint64(1); id <= 3; id++ {
		c.kill(id)
	}
	for id := uint64(1); id <= 3; id++ {
		c.start(id)
	}
	c.everyNodeHas("a", "1")
}

func TestNoWriteWithoutMajority(t *testing.T) {
	c := newCluster(t)
	c.put("a", "1")
	leader := c.leader()
	for id := uint64(1); id <= 3; id++ {
		if id != leader {
			c.kill(id)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	err := c.nodes[leader].Do(ctx, kv.Command{Op: kv.Put, Key: "a", Value: "2"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	if v, _ := c.nodes[leader].Get("a"); v != "1" {
		t.Fatalf("uncommitted write is visible: a=%q", v)
	}
}

func TestFarBehindNodeCatchesUpFromSnapshot(t *testing.T) {
	c := newClusterEvery(t, 5)
	c.put("a", "1")
	slow := c.leader()%3 + 1
	c.kill(slow)
	for i := range 20 {
		c.put(fmt.Sprint("k", i), "v")
	}
	c.start(slow)
	c.everyNodeHas("a", "1")
	c.everyNodeHas("k19", "v")

	// Snapshots must survive a restart of the whole cluster.
	for id := uint64(1); id <= 3; id++ {
		c.kill(id)
	}
	for id := uint64(1); id <= 3; id++ {
		c.start(id)
	}
	c.everyNodeHas("a", "1")
	c.everyNodeHas("k0", "v")
}
