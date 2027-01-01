package raft

// Compact replaces the log up to index with data, the state machine's contents
// after applying that entry. It ignores an index that is not committed or is
// already covered.
func (r *Raft) Compact(index uint64, data []byte) {
	if index <= r.snap.Index || index > r.commit {
		return
	}
	r.setSnapshot(Snapshot{Index: index, Term: r.termAt(index), Data: data})
}

// install adopts a snapshot sent by the leader.
func (r *Raft) install(s Snapshot) {
	if s.Index <= r.commit {
		return
	}
	r.setSnapshot(s)
	r.commit = s.Index
	r.ready.Committed = nil // all covered by the snapshot
}

// setSnapshot drops the entries s covers. Later entries are kept only if the
// log agrees with s; storage applies the same rule.
func (r *Raft) setSnapshot(s Snapshot) {
	var log, pending []Entry
	if s.Index <= r.lastIndex() && r.termAt(s.Index) == s.Term {
		log = append(log, r.log[s.Index-r.snap.Index:]...) // copy, to free the rest
		for _, e := range r.ready.Entries {
			if e.Index > s.Index {
				pending = append(pending, e)
			}
		}
	}
	r.log, r.ready.Entries = log, pending
	r.snap = s
	r.ready.Snapshot = &s
}
