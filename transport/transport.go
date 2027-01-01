// Package transport carries Raft messages over TCP.
package transport

import (
	"encoding/json"
	"net"
	"sync"
	"time"

	"raft/raft"
)

const (
	queueSize    = 64
	dialTimeout  = 500 * time.Millisecond
	writeTimeout = time.Second
)

// Transport carries Raft messages between servers over TCP. Delivery is best
// effort: Raft already copes with lost messages.
type Transport struct {
	mu       sync.Mutex
	conns    map[net.Conn]bool
	peers    map[uint64]chan raft.Message
	done     chan struct{}
	listener net.Listener
	once     sync.Once
}

// Listen accepts connections on addr and calls deliver for every message
// received. deliver may be called from several goroutines at once.
func Listen(addr string, deliver func(raft.Message)) (*Transport, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	t := &Transport{
		listener: l,
		conns:    make(map[net.Conn]bool),
		peers:    make(map[uint64]chan raft.Message),
		done:     make(chan struct{}),
	}

	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			if !t.track(conn) {
				return
			}
			go t.receive(conn, deliver)
		}
	}()
	return t, nil
}

func (t *Transport) receive(conn net.Conn, deliver func(raft.Message)) {
	defer t.drop(conn)
	dec := json.NewDecoder(conn)
	for {
		var m raft.Message
		if err := dec.Decode(&m); err != nil {
			return
		}
		deliver(m)
	}
}

// track remembers a connection so Close can close it. If the transport is
// already closed, it closes the connection and returns false.
func (t *Transport) track(conn net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	select {
	case <-t.done:
		conn.Close()
		return false
	default:
		t.conns[conn] = true
		return true
	}
}

func (t *Transport) drop(conn net.Conn) {
	conn.Close()
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.conns, conn)
}

// Addr is the address being listened on.
func (t *Transport) Addr() string {
	return t.listener.Addr().String()
}

// AddPeer records where to reach a node. Call it once for each peer.
func (t *Transport) AddPeer(id uint64, addr string) {
	q := make(chan raft.Message, queueSize)
	t.mu.Lock()
	t.peers[id] = q
	t.mu.Unlock()
	go t.sendLoop(addr, q)
}

// sendLoop does the slow network work for one peer.
func (t *Transport) sendLoop(addr string, q <-chan raft.Message) {
	var conn net.Conn
	var enc *json.Encoder
	for {
		select {
		case <-t.done:
			return
		case m := <-q:
			if conn == nil {
				c, err := net.DialTimeout("tcp", addr, dialTimeout)
				if err != nil || !t.track(c) {
					continue // drop the message
				}
				conn, enc = c, json.NewEncoder(c)
				// Peers never write on this connection, so a read returns
				// only when it dies. Closing it makes the next write fail.
				go func() {
					c.Read(make([]byte, 1))
					t.drop(c)
				}()
			}
			conn.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := enc.Encode(m); err != nil {
				t.drop(conn)
				conn = nil
			}
		}
	}
}

// Send queues a message for m.To. It must never block: if the peer is slow or
// down, the message is dropped.
func (t *Transport) Send(m raft.Message) {
	t.mu.Lock()
	q := t.peers[m.To]
	t.mu.Unlock()
	select {
	case q <- m:
	default: // queue full, or unknown peer (a nil channel never accepts)
	}
}

// Close stops listening and closes every connection.
func (t *Transport) Close() error {
	var err error
	t.once.Do(func() {
		close(t.done)
		err = t.listener.Close()
		t.mu.Lock()
		defer t.mu.Unlock()
		for c := range t.conns {
			c.Close()
		}
	})
	return err
}
