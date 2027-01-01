package raft

// Propose asks the leader to add a command to the log. It returns false if this
// node is not the leader. True does not mean committed: watch Ready.Committed.
func (r *Raft) Propose(command []byte) bool {
	// TODO(step 2)
	return false
}
