// Command kv runs one node of a replicated key-value store: the raft
// application's built-in store, in a group "kv" of three nodes. Each node
// serves a small HTTP API, and any node answers for the whole store - writes
// go through the leader, reads see every write that completed before them.
//
//	GET    /kv/{key}         the value, or 404
//	PUT    /kv/{key}         write the request body; returns the revision
//	DELETE /kv/{key}         remove the key
//	GET    /keys?prefix=p    the keys under p, as JSON
//	GET    /watch?prefix=p   a line per write under p, as they are applied
//	GET    /status           the group as this node sees it, as JSON
//
// Stop the leader and another node takes over within a couple of seconds,
// with every key written before.
package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"

	"ergo.services/ergo"
	"ergo.services/ergo/gen"

	"github.com/paulgrammer/ergo/raft"
	"github.com/paulgrammer/ergo/raft/examples/kv/api"
)

const group = "kv"

func main() {
	peers := flag.String("peers", "kv@kv1,kv@kv2,kv@kv3", "the group's nodes, by name; the part after @ is the host")
	listen := flag.String("http", ":8080", "the HTTP API's address")
	dir := flag.String("dir", "/data", "where the log and snapshots are kept (\"\": in memory)")
	flag.Parse()

	var members []gen.Atom
	for p := range strings.SplitSeq(*peers, ",") {
		members = append(members, gen.Atom(strings.TrimSpace(p)))
	}
	host, _ := os.Hostname()
	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = "raft-kv"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}
	nopt.Applications = []gen.ApplicationBehavior{raft.CreateApp(raft.Options{
		Groups: []raft.Group{{Name: group, Peers: members}},
		Dir:    *dir,
	})}
	node, err := ergo.StartNode(gen.Atom("kv@"+host), nopt)
	fail(err)
	// The peers are found by their host name, on Ergo's default port.
	for _, m := range members {
		if m == node.Name() {
			continue
		}
		_, peerHost, _ := strings.Cut(string(m), "@")
		route := gen.NetworkRoute{Route: gen.Route{Host: peerHost, Port: gen.DefaultPort}}
		fail(node.Network().AddRoute("^"+regexp.QuoteMeta(string(m))+"$", route, 10))
	}

	handler, err := api.Start(node, group)
	fail(err)
	node.Log().Info("HTTP API on %s", *listen)
	fail(http.ListenAndServe(*listen, handler))
}

func fail(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
