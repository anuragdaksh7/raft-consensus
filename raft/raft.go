package raft

// Raft is one node. It is not safe for concurrent use.
type Raft struct {
	cfg     Config
	term    uint64
	vote    uint64
	log     []Entry        // entries after snap.Index
	snap    Snapshot       // zero until the first compaction
	resend  map[uint64]int // heartbeats to wait before sending a snapshot again
	votes   map[uint64]bool
	next    map[uint64]uint64
	match   map[uint64]uint64
	role    Role
	lead    uint64
	ready   Ready
	elapsed int
	timeout int
	commit  uint64
}

// New returns a follower restored from cfg.
func New(cfg Config) *Raft {
	r := &Raft{
		cfg:    cfg,
		snap:   cfg.Snapshot,
		commit: cfg.Snapshot.Index,
		term:   cfg.HardState.Term,
		vote:   cfg.HardState.VotedFor,
		log:    append([]Entry(nil), cfg.Log...),
		role:   Follower,
	}
	r.resetTimer()
	return r
}

// Tick advances logical time by one step.
func (r *Raft) Tick() {
	r.elapsed++
	if r.role == Leader {
		if r.elapsed >= r.cfg.HeartbeatTicks {
			r.heartbeat()
			r.elapsed = 0
		}
		return
	}
	if r.elapsed >= r.timeout {
		r.campaign()
	}
}

func (r *Raft) campaign() {
	r.term++
	r.role = Candidate
	r.vote = r.cfg.ID
	r.lead = None
	r.votes = map[uint64]bool{r.cfg.ID: true}
	r.resetTimer()
	r.ready.HardState = &HardState{Term: r.term, VotedFor: r.vote}
	for _, p := range r.cfg.Peers {
		r.ready.Messages = append(r.ready.Messages, Message{
			From:     r.cfg.ID,
			To:       p,
			Type:     RequestVote,
			Term:     r.term,
			LogIndex: r.lastIndex(),
			LogTerm:  r.lastTerm(),
		})
	}
}

func (r *Raft) upToDate(index, term uint64) bool {
	return term > r.lastTerm() || (term == r.lastTerm() && index >= r.lastIndex())
}

// Step handles one incoming message.
func (r *Raft) Step(m Message) {
	if m.Term > r.term {
		r.term = m.Term
		r.role = Follower
		r.vote = None
		r.lead = None
		r.ready.HardState = &HardState{Term: r.term, VotedFor: r.vote}
		r.votes = map[uint64]bool{}
	}

	switch m.Type {
	case RequestVote:
		grant := (m.Term == r.term) && (r.vote == None || r.vote == m.From) && r.upToDate(m.LogIndex, m.LogTerm)
		if grant {
			r.vote = m.From
			r.ready.HardState = &HardState{Term: r.term, VotedFor: r.vote}
			r.resetTimer()
		}
		r.ready.Messages = append(r.ready.Messages, Message{
			From:    r.cfg.ID,
			To:      m.From,
			Type:    RequestVoteResponse,
			Term:    r.term,
			Success: grant,
		})
	case RequestVoteResponse:
		if m.Term == r.term && m.Success && r.role == Candidate {
			r.votes[m.From] = true
			if len(r.votes) > (len(r.cfg.Peers)+1)/2 {
				r.becomeLeader()
			}
		}
	case InstallSnapshot:
		reply := Message{From: r.cfg.ID, To: m.From, Type: AppendEntriesResponse, Term: r.term}
		if m.Term == r.term {
			r.role = Follower
			r.lead = m.From
			r.resetTimer()
			r.install(*m.Snapshot)
			reply.Success = true
			reply.LogIndex = m.Snapshot.Index
		}
		r.ready.Messages = append(r.ready.Messages, reply)
	case AppendEntries:
		reply := Message{
			From:    r.cfg.ID,
			To:      m.From,
			Type:    AppendEntriesResponse,
			Term:    r.term,
			Success: false,
		}
		if m.Term == r.term {
			r.role = Follower
			r.lead = m.From
			r.resetTimer()
			// Entries covered by the snapshot are committed, so they match.
			if m.LogIndex < r.snap.Index {
				skip := min(r.snap.Index-m.LogIndex, uint64(len(m.Entries)))
				m.Entries = m.Entries[skip:]
				m.LogIndex, m.LogTerm = r.snap.Index, r.snap.Term
			}
			if m.LogIndex <= r.lastIndex() && r.termAt(m.LogIndex) == m.LogTerm {
				for i, e := range m.Entries {
					if e.Index > r.lastIndex() || r.termAt(e.Index) != e.Term {
						r.appendEntries(m.Entries[i:]...)
						break
					}
				}
				reply.Success = true
				reply.LogIndex = m.LogIndex + uint64(len(m.Entries))
				r.advance(min(m.Commit, reply.LogIndex))
			}
		}
		r.ready.Messages = append(r.ready.Messages, reply)
	case AppendEntriesResponse:
		if r.role == Leader && m.Term == r.term {
			if m.Success {
				// max: an older reply can arrive after a newer one
				r.match[m.From] = max(r.match[m.From], m.LogIndex)
				r.next[m.From] = r.match[m.From] + 1
				r.maybeCommit()
			} else if r.next[m.From] > r.match[m.From]+1 {
				r.next[m.From]-- // step back until the logs agree
			}
		}
	}
}

func (r *Raft) becomeLeader() {
	r.role = Leader
	r.lead = r.cfg.ID
	r.elapsed = 0
	r.votes = map[uint64]bool{}
	r.next = map[uint64]uint64{}
	r.match = map[uint64]uint64{}
	r.resend = map[uint64]int{}
	for _, p := range r.cfg.Peers {
		r.next[p] = r.lastIndex() + 1
	}
	// An empty entry from this term lets earlier entries commit at once.
	r.appendEntries(Entry{Index: r.lastIndex() + 1, Term: r.term})
	r.heartbeat()
}

// Propose asks the leader to add a command to the log. It returns false if this
// node is not the leader. True does not mean committed: watch Ready.Committed.
func (r *Raft) Propose(command []byte) bool {
	if r.role != Leader {
		return false
	}
	r.appendEntries(Entry{Index: r.lastIndex() + 1, Term: r.term, Command: command})
	r.heartbeat()
	return true
}

// appendEntries writes entries into the log at their indexes, dropping anything
// already there and after, and queues them to be saved.
func (r *Raft) appendEntries(entries ...Entry) {
	from := entries[0].Index
	r.log = append(r.log[:from-r.snap.Index-1], entries...)

	// Entries queued since the last Ready may have just been replaced.
	keep := 0
	if pending := r.ready.Entries; len(pending) > 0 && from > pending[0].Index {
		keep = int(from - pending[0].Index)
	}
	r.ready.Entries = append(r.ready.Entries[:keep], entries...)
}

func (r *Raft) maybeCommit() {
	// Find the highest index above commit that a majority of the cluster has.
	// Only entries from the current term are committed by counting replicas
	// (Figure 8); earlier ones are committed along with them.
	for n := r.lastIndex(); n > r.commit && r.termAt(n) == r.term; n-- {
		count := 1 // the leader itself
		for _, p := range r.cfg.Peers {
			if r.match[p] >= n {
				count++
			}
		}
		if count > (len(r.cfg.Peers)+1)/2 {
			r.advance(n)
			return
		}
	}
}

func (r *Raft) termAt(index uint64) uint64 {
	if index == r.snap.Index {
		return r.snap.Term
	}
	return r.log[index-r.snap.Index-1].Term
}

func (r *Raft) heartbeat() {
	for _, p := range r.cfg.Peers {
		prev := r.next[p] - 1
		if prev < r.snap.Index {
			// The entries this peer needs are gone: send the snapshot, but
			// not on every heartbeat, since it can be large.
			if r.resend[p] == 0 {
				r.resend[p] = r.cfg.ElectionTicks / 2
				snap := r.snap
				r.ready.Messages = append(r.ready.Messages, Message{
					From: r.cfg.ID, To: p, Type: InstallSnapshot, Term: r.term, Snapshot: &snap,
				})
				continue
			}
			r.resend[p]--
			prev = r.snap.Index // an empty heartbeat keeps the peer following
		}
		r.ready.Messages = append(r.ready.Messages, Message{
			From:     r.cfg.ID,
			To:       p,
			Type:     AppendEntries,
			Term:     r.term,
			LogIndex: prev,
			LogTerm:  r.termAt(prev),
			Entries:  append([]Entry(nil), r.log[prev-r.snap.Index:]...),
			Commit:   r.commit,
		})
	}
}

func (r *Raft) lastIndex() uint64 {
	return r.snap.Index + uint64(len(r.log))
}

func (r *Raft) lastTerm() uint64 {
	return r.termAt(r.lastIndex())
}

// Ready returns and clears the pending work.
func (r *Raft) Ready() Ready {
	rd := r.ready
	r.ready = Ready{}
	return rd
}

func (r *Raft) advance(to uint64) {
	for r.commit < to {
		r.commit++
		r.ready.Committed = append(r.ready.Committed, r.log[r.commit-r.snap.Index-1])
	}
}

// Status reports the node's current state.
func (r *Raft) Status() Status {
	return Status{ID: r.cfg.ID, Role: r.role, Term: r.term, Leader: r.lead, Commit: r.commit}
}

func (r *Raft) resetTimer() {
	r.elapsed = 0
	r.timeout = r.cfg.Rand.IntN(r.cfg.ElectionTicks) + r.cfg.ElectionTicks
}
