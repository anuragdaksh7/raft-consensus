package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHTTPRedirectsToLeader(t *testing.T) {
	c := newCluster(t)
	c.put("ready", "yes")
	c.everyNodeHas("ready", "yes")

	addrs := map[uint64]string{}
	for id, s := range c.nodes {
		srv := httptest.NewUnstartedServer(nil)
		addrs[id] = srv.Listener.Addr().String()
		srv.Config.Handler = s.Handler(addrs)
		srv.Start()
		t.Cleanup(srv.Close)
	}
	follower := "http://" + addrs[c.leader()%3+1]

	do := func(method, path, body string) (int, string) {
		req, err := http.NewRequest(method, follower+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.DefaultClient.Do(req) // follows the redirect
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		got, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(got)
	}

	if code, body := do("PUT", "/kv/name", "raft"); code != http.StatusNoContent {
		t.Fatalf("PUT: %d %s", code, body)
	}
	if code, body := do("GET", "/kv/name", ""); code != http.StatusOK || body != "raft" {
		t.Fatalf("GET: %d %q", code, body)
	}
	if code, body := do("DELETE", "/kv/name", ""); code != http.StatusNoContent {
		t.Fatalf("DELETE: %d %s", code, body)
	}
	if code, _ := do("GET", "/kv/name", ""); code != http.StatusNotFound {
		t.Fatalf("GET after delete: %d", code)
	}
}
