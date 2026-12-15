package nebula

import (
	"errors"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/gen"
)

// A subscriber arriving after Nebula came up still gets its state, from
// the event buffer, and the helpers see the data plane through the tunnel actor.
func TestTunnel_UpAndHelpers(t *testing.T) {
	fake := newFakePlane()
	node := startNode(t, configured(t, fake))
	pid, events := spawnProbe(t, node)

	info := next(t, events).(Info)
	if info.State != StateUp || info.Name != "fake-host" {
		t.Fatalf("initial info = %+v, want up fake-host", info)
	}
	if info.Node != node.Name() || info.Since.IsZero() {
		t.Errorf("node/since not filled in: %+v", info)
	}

	got := run(t, node, pid, func(p gen.Process) any {
		info, err := GetInfo(p)
		if err != nil {
			return err
		}
		return info
	})
	if i, ok := got.(Info); ok == false || i.State != StateUp {
		t.Fatalf("GetInfo = %v", got)
	}

	got = run(t, node, pid, func(p gen.Process) any {
		peers, err := Peers(p)
		if err != nil {
			return err
		}
		return peers
	})
	if peers, ok := got.([]Peer); ok == false || len(peers) != 1 || peers[0].Name != "peer" {
		t.Fatalf("Peers = %v", got)
	}

	got = run(t, node, pid, func(p gen.Process) any { return Reload(p) })
	if got != nil {
		t.Fatalf("Reload = %v", got)
	}
	if _, _, reloads := fake.counts(); reloads != 1 {
		t.Errorf("data plane reloaded %d times, want 1", reloads)
	}
	if up, ok := next(t, events).(MessageUp); ok == false || up.Info.State != StateUp {
		t.Errorf("reload did not republish the state: %v", up)
	}
}

// Routes are only useful while Nebula is up: they must be installed with
// it and gone when the application stops.
func TestTunnel_RoutesFollowNebula(t *testing.T) {
	o := configured(t, newFakePlane())
	o.Routes = []Route{{Match: "peer@.*", Host: "100.64.0.2"}}
	node := startNode(t, o)

	routes, err := node.Network().Route("peer@host")
	if err != nil || len(routes) != 1 {
		t.Fatalf("route not installed: %v %s", routes, err)
	}
	if r := routes[0].Route; r.Host != "100.64.0.2" || r.Port != gen.DefaultPort {
		t.Errorf("route = %+v", r)
	}

	if err := node.ApplicationStop(Name); err != nil {
		t.Fatalf("stop application: %s", err)
	}
	if routes, _ := node.Network().Route("peer@host"); len(routes) != 0 {
		t.Errorf("route survived Nebula: %v", routes)
	}
}

// A data plane that dies is reported as down, and the supervisor brings it
// back up with a fresh Start.
func TestTunnel_RestartsAfterDataPlaneExit(t *testing.T) {
	fake := newFakePlane()
	node := startNode(t, configured(t, fake))
	_, events := spawnProbe(t, node)
	next(t, events) // initial state

	fake.exit(errors.New("socket closed"))

	down, ok := next(t, events).(MessageDown)
	if ok == false || down.Info.State != StateDown || down.Reason != "socket closed" {
		t.Fatalf("got %+v, want MessageDown(socket closed)", down)
	}
	// The probe's monitor goes with the old tunnel process, so check the
	// restart through the data plane instead.
	deadline := time.Now().Add(5 * time.Second)
	for {
		starts, stops, _ := fake.counts()
		if starts == 2 && stops >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("data plane starts=%d stops=%d, want a restart", starts, stops)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A data plane that cannot start fails the application start, rather than
// leaving a node that looks healthy without Nebula.
func TestTunnel_StartFailureFailsTheApplication(t *testing.T) {
	fake := newFakePlane()
	fake.failNext = true
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{CreateApp(configured(t, fake))}}
	nopt.Log.Level = gen.LogLevelDisabled
	nopt.Network.Mode = gen.NetworkModeDisabled
	node, err := ergo.StartNode(gen.Atom("nebula-fail@localhost"), nopt)
	if err == nil {
		node.Stop()
		t.Fatal("node started with a data plane that cannot start")
	}
}
