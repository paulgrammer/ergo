package raft

import (
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"ergo.services/application/radar"
	"ergo.services/ergo"
	"ergo.services/ergo/gen"
)

// With Options.Radar, a group with a leader is a readiness signal, and its
// term, indexes and proposals are metrics, on radar's HTTP port.
func TestRadar(t *testing.T) {
	self := testNames("radar")[0]
	o := testOptions(self)
	o.Radar = true
	o.RadarInterval = 100 * time.Millisecond
	httpPort := freePort(t)
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{
		// radar first: raft depends on it, and the node doesn't reorder.
		radar.CreateApp(radar.Options{Port: httpPort}),
		CreateApp(o),
	}}
	nopt.Log.Level = gen.LogLevelError
	nopt.Log.DefaultLogger.DisableBanner = true
	nopt.Network.Cookie = "raft-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: freePort(t), PortRange: 1}}
	node, err := ergo.StartNode(self, nopt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(node.Stop)

	get := func(path string) (int, string) {
		resp, err := http.Get(fmt.Sprintf("http://localhost:%d%s", httpPort, path))
		if err != nil {
			return 0, err.Error()
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	metric := func(name, labels string) string {
		_, body := get("/metrics")
		re := regexp.MustCompile(`(?m)^` + name + `\{[^}]*` + labels + `[^}]*\} (\S+)$`)
		if m := re.FindStringSubmatch(body); m != nil {
			return m[1]
		}
		return ""
	}

	eventually(t, "ready with a leader", func() bool {
		code, body := get("/health/ready")
		return code == http.StatusOK && strings.Contains(body, "raft_kv")
	})
	eventually(t, "leader gauge", func() bool { return metric(metricLeader, `group="kv"`) == "1" })

	c := &cluster{t: t, nodes: map[gen.Atom]gen.Node{self: node}, probes: map[gen.Atom]gen.PID{}}
	pid, err := node.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, make(chan any, 1))
	if err != nil {
		t.Fatal(err)
	}
	c.probes[self] = pid
	c.put(self, "a", "1")
	c.run(self, func(p gen.Process) any { _, err := CompareAndSwap(p, "kv", "a", 1, nil); return err })
	eventually(t, "proposal counters", func() bool {
		return metric(metricProposals, `group="kv",node="`+regexp.QuoteMeta(string(self))+`",result="ok"`) == "1" &&
			metric(metricProposals, `result="error"`) == "1"
	})
	eventually(t, "applied gauge", func() bool {
		return metric(metricApplied, `group="kv"`) != "0" && metric(metricVoters, `group="kv"`) == "1"
	})
}
