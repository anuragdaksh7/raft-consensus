package raft

// Raft is one node. It is not safe for concurrent use.
type Raft struct {
	cfg     Config
	term    uint64
	vote    uint64
	log     []Entry
	votes   map[uint64]bool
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
	// TODO(step 1): followers and candidates count towards an election;
	// leaders send heartbeats every HeartbeatTicks.
	if r.role == Leader {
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
			From: r.cfg.ID,
			To:   p,
			Type: RequestVote,
			Term: r.term,
		})
	}
}

// Step handles one incoming message.
func (r *Raft) Step(m Message) {
	// TODO(step 1):
	//  - a higher m.Term makes this node a follower in that term
	//  - a lower m.Term is stale: reject it
	//  - handle RequestVote (one vote per term, up-to-date log only)
	//  - handle the vote responses and heartbeats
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
