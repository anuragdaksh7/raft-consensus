// Command node runs one server of the cluster. With the default -cluster, start
// three terminals with -id 1, -id 2 and -id 3.
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"raft/server"
)

const localCluster = "1=127.0.0.1:7001/127.0.0.1:8001," +
	"2=127.0.0.1:7002/127.0.0.1:8002," +
	"3=127.0.0.1:7003/127.0.0.1:8003"

// parseCluster reads "id=raftAddr/httpAddr,..." into two address maps.
func parseCluster(s string) (raftAddrs, httpAddrs map[uint64]string, err error) {
	raftAddrs, httpAddrs = map[uint64]string{}, map[uint64]string{}
	for _, part := range strings.Split(s, ",") {
		idText, addrs, ok1 := strings.Cut(part, "=")
		raftAddr, httpAddr, ok2 := strings.Cut(addrs, "/")
		id, err := strconv.ParseUint(idText, 10, 64)
		if !ok1 || !ok2 || err != nil || id == 0 {
			return nil, nil, fmt.Errorf("bad cluster entry %q", part)
		}
		raftAddrs[id], httpAddrs[id] = raftAddr, httpAddr
	}
	return raftAddrs, httpAddrs, nil
}

func main() {
	id := flag.Uint64("id", 0, "this node's ID")
	cluster := flag.String("cluster", localCluster, "every node as id=raftAddr/httpAddr")
	dir := flag.String("dir", "", "data directory (default data/node<id>)")
	flag.Parse()

	raftAddrs, httpAddrs, err := parseCluster(*cluster)
	if err != nil {
		log.Fatal(err)
	}
	listen, ok := raftAddrs[*id]
	if !ok {
		log.Fatalf("-id %d is not in the cluster", *id)
	}
	delete(raftAddrs, *id)
	if *dir == "" {
		*dir = fmt.Sprintf("data/node%d", *id)
	}

	node, err := server.Start(server.Config{ID: *id, Listen: listen, Peers: raftAddrs, Dir: *dir})
	if err != nil {
		log.Fatal(err)
	}
	web := &http.Server{Addr: httpAddrs[*id], Handler: node.Handler(httpAddrs), ReadHeaderTimeout: 5 * time.Second}
	failed := make(chan error, 1)
	go func() { failed <- web.ListenAndServe() }()
	log.Printf("node %d: raft on %s, http on %s, data in %s", *id, listen, web.Addr, *dir)

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	select {
	case <-signals:
		err = nil
	case err = <-failed:
	case <-node.Done():
		err = node.Err()
	}
	web.Close()
	node.Close()
	if err != nil {
		log.Fatal(err)
	}
}
