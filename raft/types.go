// Package raft implements the Raft consensus rules as a deterministic state
// machine: no goroutines, sockets, files or real time. Callers feed it ticks
// and messages, then carry out what Ready returns.
//
// Paper: https://raft.github.io/raft.pdf (Figure 2 is the specification).
package raft

import "math/rand/v2"

// None means "no node".
const None uint64 = 0

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

type MessageType int

const (
	RequestVote MessageType = iota
	RequestVoteResponse
	AppendEntries
	AppendEntriesResponse
	InstallSnapshot // answered with AppendEntriesResponse
)

// Entry is one log record. The first real entry has Index 1.
type Entry struct {
	Index   uint64
	Term    uint64
	Command []byte
}

// Message is every RPC and reply; unused fields stay zero.
type Message struct {
	Type     MessageType
	From, To uint64
	Term     uint64

	// RequestVote: the candidate's last log entry.
	// AppendEntries: the entry just before Entries.
	// AppendEntriesResponse, on success: LogIndex is the last index now known
	// to match the leader's log.
	LogIndex, LogTerm uint64

	Entries []Entry
	Commit  uint64

	Snapshot *Snapshot // InstallSnapshot only

	// Success means "vote granted" or "entries accepted".
	Success bool
}

// Snapshot is the state machine after applying the log up to Index. It stands
// in for the entries up to there.
type Snapshot struct {
	Index, Term uint64
	Data        []byte
}

// HardState must survive a crash.
type HardState struct {
	Term     uint64
	VotedFor uint64
}

// Ready is the work produced since the previous call to Ready. The caller must
// save Snapshot, HardState and Entries durably, in that order, BEFORE sending
// Messages. A Snapshot newer than the state machine must be restored before
// applying Committed.
type Ready struct {
	Snapshot  *Snapshot  // nil if unchanged
	HardState *HardState // nil if unchanged
	Entries   []Entry    // replaces the saved log from Entries[0].Index onward
	Messages  []Message
	Committed []Entry // newly committed, ready to apply
}

// Status is a read-only snapshot.
type Status struct {
	ID     uint64
	Role   Role
	Term   uint64
	Leader uint64
	Commit uint64
}

type Config struct {
	ID    uint64
	Peers []uint64 // the other nodes, not including ID

	// An election starts after a random number of ticks in
	// [ElectionTicks, 2*ElectionTicks) without hearing from a leader.
	ElectionTicks  int
	HeartbeatTicks int

	// Rand is the only source of randomness, so runs can be replayed.
	Rand *rand.Rand

	// State restored after a restart; zero values on first boot.
	HardState HardState
	Snapshot  Snapshot
	Log       []Entry // the entries after Snapshot.Index
}
