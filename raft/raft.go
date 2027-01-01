package raft

// Raft is one node. It is not safe for concurrent use.
type Raft struct {
	cfg   Config
	term  uint64
	vote  uint64
	log   []Entry
	role  Role
	lead  uint64
	ready Ready
}

// New returns a follower restored from cfg.
func New(cfg Config) *Raft {
	return &Raft{
		cfg:  cfg,
		term: cfg.HardState.Term,
		vote: cfg.HardState.VotedFor,
		log:  append([]Entry(nil), cfg.Log...),
	}
}

// Tick advances logical time by one step.
func (r *Raft) Tick() {
	// TODO(step 1): followers and candidates count towards an election;
	// leaders send heartbeats every HeartbeatTicks.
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
