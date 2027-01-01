package raft

func (r *Raft) Propose(command []byte) bool {
	if r.role != Leader {
		return false
	}
	entry := Entry{Index: r.lastIndex() + 1, Term: r.term, Command: command}
	r.log = append(r.log, entry)
	r.ready.Entries = append(r.ready.Entries, entry)
	r.heartbeat()
	return true
}
