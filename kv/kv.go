// Package kv is the replicated key-value state machine.
package kv

import (
	"encoding/json"
	"fmt"
	"sync"
)

type Op string

const (
	Put    Op = "put"
	Delete Op = "delete"
)

// Command is one change, stored as the Command bytes of a log entry.
type Command struct {
	ID    string // unique per request, so a server can tell when it is applied
	Op    Op
	Key   string
	Value string
}

// Store is the state machine. It must be safe for concurrent use: the server
// applies commands while HTTP handlers read.
type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

// Encode turns a command into bytes.
func Encode(c Command) ([]byte, error) {
	return json.Marshal(c)
}

// New returns an empty store.
func New() *Store {
	store := &Store{
		data: make(map[string]string),
	}
	return store
}

// Apply runs one committed command and returns it. Empty data is a leader's
// no-op: it changes nothing and is not an error.
func (s *Store) Apply(data []byte) (Command, error) {
	if len(data) == 0 {
		return Command{}, nil
	}
	var c Command
	if err := json.Unmarshal(data, &c); err != nil {
		return Command{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch c.Op {
	case Put:
		s.data[c.Key] = c.Value
	case Delete:
		delete(s.data, c.Key)
	default:
		return Command{}, fmt.Errorf("kv: unknown op %q", c.Op)
	}
	return c, nil
}

// Snapshot encodes the whole store.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(s.data)
}

// Restore replaces the contents with a snapshot.
func (s *Store) Restore(snapshot []byte) error {
	data := map[string]string{}
	if err := json.Unmarshal(snapshot, &data); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = data
	return nil
}

// Get reads a key.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}
