package raft

func (r *Raft) Propose(command []byte) bool {
	if r.role != Leader {
		return false
	}
	entry := Entry{Index: r.lastIndex() + 1, Term: r.term, Command: command}
	r.appendEntries(entry)
	r.heartbeat()
	return true
}
