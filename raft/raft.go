package raft

// Raft is one node. It is not safe for concurrent use.
type Raft struct {
	cfg     Config
	term    uint64
	vote    uint64
	log     []Entry
	votes   map[uint64]bool
	next    map[uint64]uint64
	match   map[uint64]uint64
	role    Role
	lead    uint64
	ready   Ready
	elapsed int
	timeout int
}

// New returns a follower restored from cfg.
func New(cfg Config) *Raft {
	r := &Raft{
		cfg:  cfg,
		term: cfg.HardState.Term,
		vote: cfg.HardState.VotedFor,
		log:  append([]Entry(nil), cfg.Log...),
		role: Follower,
	}
	r.resetTimer()
	return r
}

// Tick advances logical time by one step.
func (r *Raft) Tick() {
	// leaders send heartbeats every HeartbeatTicks.
	if r.role == Leader {
		r.elapsed++
		if r.elapsed >= r.cfg.HeartbeatTicks {
			r.heartbeat()
			r.elapsed = 0
		}
		return
	}
	r.elapsed++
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
			if m.LogIndex <= r.lastIndex() && r.termAt(m.LogIndex) == m.LogTerm {
				for i, e := range m.Entries {
					if e.Index > r.lastIndex() || r.termAt(e.Index) != e.Term {
						r.log = append(r.log[:e.Index-1], m.Entries[i:]...)
						r.ready.Entries = append(r.ready.Entries, m.Entries[i:]...)
						break
					}
				}
				reply.Success = true
				reply.LogIndex = m.LogIndex + uint64(len(m.Entries))
			}
		}
		r.ready.Messages = append(r.ready.Messages, reply)
	}
}

func (r *Raft) becomeLeader() {
	r.role = Leader
	r.lead = r.cfg.ID
	r.elapsed = 0
	r.votes = map[uint64]bool{}
	r.next = map[uint64]uint64{}
	r.match = map[uint64]uint64{}
	for _, p := range r.cfg.Peers {
		r.next[p] = r.lastIndex() + 1
	}
	r.heartbeat()
}

func (r *Raft) termAt(index uint64) uint64 {
	if index == 0 {
		return 0
	}
	return r.log[index-1].Term
}

func (r *Raft) heartbeat() {
	for _, p := range r.cfg.Peers {
		prev := r.next[p] - 1
		r.ready.Messages = append(r.ready.Messages, Message{
			From:     r.cfg.ID,
			To:       p,
			Type:     AppendEntries,
			Term:     r.term,
			LogIndex: prev,
			LogTerm:  r.termAt(prev),
			Entries:  append([]Entry(nil), r.log[prev:]...),
		})
	}
}

func (r *Raft) lastIndex() uint64 {
	if len(r.log) == 0 {
		return 0
	}
	return r.log[len(r.log)-1].Index
}

func (r *Raft) lastTerm() uint64 {
	if len(r.log) == 0 {
		return 0
	}
	return r.log[len(r.log)-1].Term
}

// Ready returns and clears the pending work.
func (r *Raft) Ready() Ready {
	rd := r.ready
	r.ready = Ready{}
	return rd
}

// Status reports the node's current state.
func (r *Raft) Status() Status {
	return Status{ID: r.cfg.ID, Role: r.role, Term: r.term, Leader: r.lead}
}

func (r *Raft) resetTimer() {
	r.elapsed = 0
	r.timeout = r.cfg.Rand.IntN(r.cfg.ElectionTicks) + r.cfg.ElectionTicks
}
