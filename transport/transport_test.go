package transport

import (
	"reflect"
	"testing"
	"time"

	"raft/raft"
)

func listen(t *testing.T, addr string) (*Transport, chan raft.Message) {
	t.Helper()
	got := make(chan raft.Message, 1000)
	tr, err := Listen(addr, func(m raft.Message) {
		select {
		case got <- m:
		default:
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tr.Close() })
	return tr, got
}

// sendUntilReceived resends, because any single message may be dropped.
func sendUntilReceived(t *testing.T, from *Transport, got chan raft.Message, m raft.Message) raft.Message {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		from.Send(m)
		select {
		case r := <-got:
			return r
		case <-deadline:
			t.Fatal("message never arrived")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestDeliversEveryField(t *testing.T) {
	a, _ := listen(t, "127.0.0.1:0")
	b, got := listen(t, "127.0.0.1:0")
	a.AddPeer(2, b.Addr())
	want := raft.Message{
		Type: raft.AppendEntries, From: 1, To: 2, Term: 3, LogIndex: 4, LogTerm: 2,
		Entries: []raft.Entry{{Index: 5, Term: 3, Command: []byte{0, '\n', 255}}},
		Commit:  4, Success: true,
	}
	if r := sendUntilReceived(t, a, got, want); !reflect.DeepEqual(r, want) {
		t.Fatalf("got %+v, want %+v", r, want)
	}
}

func TestSendNeverBlocks(t *testing.T) {
	a, _ := listen(t, "127.0.0.1:0")
	a.AddPeer(2, "10.255.255.1:9") // nothing answers here
	start := time.Now()
	for range 10_000 {
		a.Send(raft.Message{To: 2})
		a.Send(raft.Message{To: 99}) // unknown peer
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("Send blocked for %v", took)
	}
}

func TestReconnectsAfterPeerRestarts(t *testing.T) {
	a, _ := listen(t, "127.0.0.1:0")
	b, got := listen(t, "127.0.0.1:0")
	addr := b.Addr()
	a.AddPeer(2, addr)
	sendUntilReceived(t, a, got, raft.Message{To: 2, Term: 1})
	b.Close()
	for range 5 {
		a.Send(raft.Message{To: 2, Term: 1})
		time.Sleep(20 * time.Millisecond)
	}
	_, got2 := listen(t, addr)
	sendUntilReceived(t, a, got2, raft.Message{To: 2, Term: 2})
}
