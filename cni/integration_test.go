//go:build integration && linux

package cni

// The pod network across nodes for real: two workers that can't reach each
// other on the underlay, each running containerd and an Ergo node with
// raft, cri, cni and nebula or tailscale, run a pod each. The pod on the
// first worker pings the pod on the second by address, and each fetches
// from the other a page that says the address the request came from: the
// pod's own, as nothing on the way rewrites it. test/docker-compose.yml
// (nebula) and test/tailscale/docker-compose.yml (Headscale) run it:
//
//	docker compose -f test/docker-compose.yml up --build --exit-code-from w1
//	docker compose -f test/docker-compose.yml down -v
//
// The environment says what each container is:
//
//	CNI_ROLE     hub (nebula's signer and lighthouse, a raft voter) or worker
//	CNI_BACKEND  nebula or tailscale
//	CNI_NODE     this node's name
//	CNI_PEERS    the raft group's voters, comma-separated
//	CNI_CHECK    set on the worker that runs the checks

import (
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"strings"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/cri"
	"github.com/paulgrammer/ergo/nebula"
	"github.com/paulgrammer/ergo/raft"
	"github.com/paulgrammer/ergo/tailscale"
	"tailscale.com/ipn/store/mem"
)

const (
	itGroup   = "pods"
	itBusybox = "docker.io/library/busybox:1.36"
	itPod     = "web"
	// The page each pod serves: the address the request came from.
	itServe = `mkdir -p /www/cgi-bin && ` +
		`printf '#!/bin/sh\necho Content-Type: text/plain\necho\necho $REMOTE_ADDR\n' > /www/cgi-bin/ip && ` +
		`chmod +x /www/cgi-bin/ip && exec httpd -f -p 8080 -h /www`
	keyPods = "test/pods/"
	keyDone = "test/done"
)

var itCluster = netip.MustParsePrefix("10.244.0.0/16")

func TestIntegration(t *testing.T) {
	role, backend := os.Getenv("CNI_ROLE"), os.Getenv("CNI_BACKEND")
	if role == "" {
		t.Skip("run by test/docker-compose.yml or test/tailscale/docker-compose.yml")
	}
	self := gen.Atom(os.Getenv("CNI_NODE"))
	var peers []gen.Atom
	for _, p := range strings.Split(os.Getenv("CNI_PEERS"), ",") {
		peers = append(peers, gen.Atom(p))
	}
	hub := gen.Atom("hub@hub")

	var apps []gen.ApplicationBehavior
	switch backend {
	case "nebula":
		apps = append(apps, nebula.CreateApp(itNebula(role, self, hub)))
	case "tailscale":
		key, err := os.ReadFile("/keys/authkey")
		if err != nil {
			t.Fatal(err)
		}
		apps = append(apps, tailscale.CreateApp(tailscale.Options{
			AuthKey:      strings.TrimSpace(string(key)),
			ControlURL:   "http://headscale:8080",
			Ephemeral:    true,
			Store:        new(mem.Store),
			Tun:          true,
			AcceptRoutes: true,
			NoSNAT:       true,
			RoutePeers:   true,
		}))
	default:
		t.Fatalf("CNI_BACKEND %q", backend)
	}
	apps = append(apps, raft.CreateApp(raft.Options{Groups: []raft.Group{{Name: itGroup, Peers: peers}}}))
	if role == "worker" {
		apps = append(apps,
			cri.CreateApp(cri.Options{Pods: []cri.Pod{{Name: itPod, Containers: []cri.Container{{
				Name: "c", Image: itBusybox, Command: []string{"sh", "-c", itServe},
			}}}}}),
			CreateApp(Options{Group: itGroup, ClusterCIDR: itCluster, Backend: Backend(backend)}),
		)
	}

	nopt := gen.NodeOptions{Applications: apps}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Log.DefaultLogger.DisableBanner = true
	nopt.Network.Cookie = "cni-integration"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}
	node, err := ergo.StartNode(self, nopt)
	if err != nil {
		t.Fatalf("start %s: %s", self, err)
	}
	defer node.Stop()
	// With nebula, the hub is reached on the underlay, and reaches the
	// workers there; the workers reach each other over Nebula
	// (RouteMembers). With tailscale, RoutePeers routes them.
	if backend == "nebula" {
		for _, p := range peers {
			if p == self || (role == "worker" && p != hub) {
				continue
			}
			host := strings.SplitN(string(p), "@", 2)[1]
			route := gen.NetworkRoute{Route: gen.Route{Host: host, Port: gen.DefaultPort}}
			if err := node.Network().AddRoute("^"+string(p)+"$", route, 10); err != nil {
				t.Fatal(err)
			}
		}
	}
	events := make(chan any, 1024)
	pid, err := node.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, events)
	if err != nil {
		t.Fatal(err)
	}
	n := &testNode{Node: node, name: self, probe: pid, events: events}

	if role == "worker" {
		itWorker(t, n, peers, hub, os.Getenv("CNI_CHECK") != "")
		return
	}
	itWaitDone(t, n)
}

func itNebula(role string, self, hub gen.Atom) nebula.Options {
	// NEBULA_DEBUG=1 shows nebula's own logs, firewall drops among them.
	var logger *slog.Logger
	if os.Getenv("NEBULA_DEBUG") != "" {
		logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	if role == "hub" {
		return nebula.Options{
			Logger:       logger,
			AmLighthouse: true,
			AmRelay:      true,
			TunDisabled:  true,
			Authority: &nebula.AuthorityOptions{
				Network:        netip.MustParsePrefix("100.64.0.0/24"),
				UnsafeNetworks: []netip.Prefix{itCluster},
				Lighthouses:    []nebula.Lighthouse{{Node: hub, Addr: "100.64.0.1", Underlay: []string{"hub:4242"}}},
			},
			Enrollment: &nebula.Enrollment{Signers: []gen.Atom{hub}},
		}
	}
	return nebula.Options{Logger: logger, Enrollment: &nebula.Enrollment{
		Signers:      []gen.Atom{hub},
		RouteMembers: true,
		RouteUnsafe:  true,
	}}
}

func itWorker(t *testing.T, n *testNode, peers []gen.Atom, hub gen.Atom, check bool) {
	var info Info
	itWait(t, "the pod network", 5*time.Minute, func() bool {
		info = n.info(t)
		return info.Ready
	})
	t.Logf("%s: network ready, subnet %s", n.name, info.Lease.Subnet)

	var pod cri.PodInfo
	itWait(t, "the pod", 5*time.Minute, func() bool {
		pod, _ = n.run(t, func(p gen.Process) any { i, _ := cri.Get(p, itPod); return i }).(cri.PodInfo)
		return pod.State == cri.StateRunning && pod.IP != ""
	})
	ip := netip.MustParseAddr(pod.IP)
	if info.Lease.Subnet.Contains(ip) == false {
		t.Fatalf("pod %s outside the node's subnet %s", ip, info.Lease.Subnet)
	}
	t.Logf("%s: pod %s at %s", n.name, itPod, ip)
	if err := itPut(t, n, keyPods+string(n.name), ip.String()); err != nil {
		t.Fatal(err)
	}
	if check == false {
		itWaitDone(t, n)
		return
	}

	result := "ok"
	defer func() {
		if err := itPut(t, n, keyDone, result); err != nil {
			t.Error(err)
		}
		time.Sleep(5 * time.Second) // the others read it before the containers stop
	}()
	fail := func(format string, args ...any) {
		result = fmt.Sprintf(format, args...)
		t.Error(result)
	}
	for _, other := range peers {
		if other == n.name || other == hub {
			continue
		}
		var otherIP string
		itWait(t, "the pod of "+string(other), 5*time.Minute, func() bool {
			otherIP = itGet(t, n, keyPods+string(other))
			return otherIP != ""
		})

		// 1. ping, from this node's pod to the other's.
		var out cri.Result
		itWait(t, "a ping through", 2*time.Minute, func() bool {
			out = itExec(t, n, "", "ping", "-c", "3", "-W", "2", otherIP)
			return out.ExitCode == 0
		})
		t.Logf("pod %s -> pod %s (%s):\n%s", ip, otherIP, other, out.Stdout)

		// 2. The other pod sees this one's own address.
		out = itExec(t, n, "", "wget", "-qO-", "-T", "5", "http://"+otherIP+":8080/cgi-bin/ip")
		if seen := remoteAddr(string(out.Stdout)); seen != ip.String() {
			fail("pod %s fetched from %s, which saw it as %q (exit %d, %s)", ip, otherIP, seen, out.ExitCode, out.Stderr)
		} else {
			t.Logf("pod %s fetched from pod %s, which saw it as %s: source address kept", ip, otherIP, seen)
		}

		// 3. The other way, run on the other node over the Ergo network.
		out = itExec(t, n, other, "wget", "-qO-", "-T", "5", "http://"+ip.String()+":8080/cgi-bin/ip")
		if seen := remoteAddr(string(out.Stdout)); seen != otherIP {
			fail("pod %s fetched from %s, which saw it as %q (exit %d, %s)", otherIP, ip, seen, out.ExitCode, out.Stderr)
		} else {
			t.Logf("pod %s fetched from pod %s, which saw it as %s: source address kept", otherIP, ip, seen)
		}
	}
	leases, _ := n.run(t, func(p gen.Process) any { l, _ := Leases(p); return l }).([]Lease)
	for _, l := range leases {
		t.Logf("lease: %s %s since %s", l.Node, l.Subnet, l.Since.Format(time.RFC3339))
	}
}

// itExec runs a command in the pod on node (this one if empty).
func itExec(t *testing.T, n *testNode, node gen.Atom, argv ...string) cri.Result {
	t.Helper()
	got := n.run(t, func(p gen.Process) any {
		if node == "" {
			node = p.Node().Name()
		}
		r, err := cri.ExecSyncOn(p, node, itPod, "c", argv, 30*time.Second)
		if err != nil {
			return cri.Result{ExitCode: -1, Stderr: []byte(err.Error())}
		}
		return r
	})
	return got.(cri.Result)
}

func itPut(t *testing.T, n *testNode, key, value string) error {
	t.Helper()
	var err error
	for range 60 {
		got := n.run(t, func(p gen.Process) any { _, err := raft.Put(p, itGroup, key, []byte(value)); return err })
		if err, _ = got.(error); err == nil {
			return nil
		}
		time.Sleep(time.Second)
	}
	return err
}

func itGet(t *testing.T, n *testNode, key string) string {
	t.Helper()
	v, _ := n.run(t, func(p gen.Process) any {
		kv, err := raft.Get(p, itGroup, key)
		if err != nil {
			return ""
		}
		return string(kv.Value)
	}).(string)
	return v
}

// itWaitDone waits for the checks to end. Once they have, the containers
// are stopped: a node stopped that way is the end too.
func itWaitDone(t *testing.T, n *testNode) {
	deadline := time.Now().Add(12 * time.Minute)
	for time.Now().Before(deadline) {
		v, err := n.CallWithTimeout(n.probe, probeRun(func(p gen.Process) any {
			kv, err := raft.Get(p, itGroup, keyDone)
			if err != nil {
				return ""
			}
			return string(kv.Value)
		}), 30)
		if err != nil {
			t.Logf("stopped: %s", err)
			return
		}
		if result := v.(probeResult).v.(string); result != "" {
			if result != "ok" {
				t.Logf("the checks failed: %s", result)
			}
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatal("timed out waiting for the checks")
}

// remoteAddr is the address in a REMOTE_ADDR: httpd writes an IPv4 one as
// "[::ffff:10.244.0.2]".
func remoteAddr(s string) string {
	s = strings.Trim(strings.TrimSpace(s), "[]")
	if a, err := netip.ParseAddr(s); err == nil {
		return a.Unmap().String()
	}
	return s
}

func itWait(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for cond() == false {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Second)
	}
}
