package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"time"

	"raft/kv"
	"raft/raft"
)

const (
	maxValueSize = 1 << 20
	writeWait    = 5 * time.Second
)

// Handler serves the client API. httpAddrs maps node IDs to their HTTP
// addresses, so requests can be redirected to the leader.
//
//	GET    /kv/{key}
//	PUT    /kv/{key}   the body is the value
//	DELETE /kv/{key}
//	GET    /status
func (s *Server) Handler(httpAddrs map[uint64]string) http.Handler {
	// toLeader sends the client to the leader, or reports that there is none.
	toLeader := func(w http.ResponseWriter, r *http.Request, leader uint64) {
		addr, ok := httpAddrs[leader]
		if !ok || leader == s.cfg.ID {
			http.Error(w, "no leader yet, try again", http.StatusServiceUnavailable)
			return
		}
		u := url.URL{Scheme: "http", Host: addr, Path: r.URL.Path}
		http.Redirect(w, r, u.String(), http.StatusTemporaryRedirect)
	}

	write := func(w http.ResponseWriter, r *http.Request, c kv.Command) {
		ctx, cancel := context.WithTimeout(r.Context(), writeWait)
		defer cancel()
		err := s.Do(ctx, c)
		var notLeader NotLeaderError
		switch {
		case err == nil:
			w.WriteHeader(http.StatusNoContent)
		case errors.As(err, &notLeader):
			toLeader(w, r, notLeader.Leader)
		case errors.Is(err, context.DeadlineExceeded):
			http.Error(w, "timed out: the write may or may not be applied", http.StatusGatewayTimeout)
		default:
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		if st := s.Status(); st.Role != raft.Leader {
			toLeader(w, r, st.Leader)
			return
		}
		value, ok := s.Get(r.PathValue("key"))
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		io.WriteString(w, value)
	})
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueSize))
		if err != nil {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		write(w, r, kv.Command{Op: kv.Put, Key: r.PathValue("key"), Value: string(body)})
	})
	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		write(w, r, kv.Command{Op: kv.Delete, Key: r.PathValue("key")})
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		st := s.Status()
		role := map[raft.Role]string{raft.Follower: "follower", raft.Candidate: "candidate", raft.Leader: "leader"}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"id": st.ID, "role": role[st.Role], "term": st.Term,
			"leader": st.Leader, "commit": st.Commit,
		})
	})
	return mux
}
