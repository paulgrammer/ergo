package tailscale

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"ergo.services/ergo/gen"
)

// A subscriber arriving after Tailscale came up still gets its state, from
// the event buffer, and the helpers see it through the node actor.
func TestNode_UpAndHelpers(t *testing.T) {
	fake := newFakePlane()
	node := startNode(t, testOptions(fake))
	pid, events := spawnProbe(t, node)

	info := nextUp(t, events)
	if info.State != StateUp || info.Hostname != "fake-host" || info.Addrs[0] != "100.64.0.1" {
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
		_, err := HTTPClient(p)
		return err
	})
	if got != nil {
		t.Fatalf("HTTPClient while up: %v", got)
	}
}

// The node says who it is on the identity port, and the auth key shows up
// nowhere a user or a peer can read.
func TestNode_IdentityAndNoAuthKey(t *testing.T) {
	fake := newFakePlane()
	node := startNode(t, testOptions(fake))
	eventually(t, "identity listener", func() bool { return fake.listener(":11250") != nil })

	addr := fake.listener(":11250").Addr().String()
	resp, err := http.Get("http://" + addr + identityPath)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var id identity
	if err := json.Unmarshal(body, &id); err != nil {
		t.Fatalf("identity %q: %s", body, err)
	}
	if id.Node != string(node.Name()) {
		t.Errorf("identity node = %q, want %q", id.Node, node.Name())
	}

	for _, name := range []gen.Atom{nameNode, nameRouter} {
		for k, v := range inspect(t, node, name) {
			if strings.Contains(v, "SECRET") {
				t.Errorf("%s inspect %s leaks the auth key: %q", name, k, v)
			}
		}
	}
	if strings.Contains(string(body), "SECRET") {
		t.Error("identity leaks the auth key")
	}
}

// Tailscale going down (logged out, key expired) and back is published
// without restarting anything.
func TestNode_StateChanges(t *testing.T) {
	fake := newFakePlane()
	node := startNode(t, testOptions(fake))
	_, events := spawnProbe(t, node)
	nextUp(t, events)
	eventually(t, "watch", fake.watching)

	fake.setState(false, "NeedsLogin")
	down := nextOf[MessageDown](t, events)
	if down.Info.State != StateDown || down.Reason != "tailscale is NeedsLogin" {
		t.Fatalf("got %+v, want MessageDown(NeedsLogin)", down)
	}
	fake.setState(true, "Running")
	if up := nextOf[MessageUp](t, events); up.Info.State != StateUp {
		t.Fatalf("got %+v, want MessageUp", up)
	}
	if starts, _ := fake.counts(); starts != 1 {
		t.Errorf("data plane started %d times, want 1", starts)
	}
}

// A data plane that goes away is reported as down, and the supervisor brings
// it back up with a fresh start.
func TestNode_RestartsAfterDataPlaneExit(t *testing.T) {
	fake := newFakePlane()
	node := startNode(t, testOptions(fake))
	_, events := spawnProbe(t, node)
	nextUp(t, events)
	eventually(t, "watch", fake.watching)

	fake.exit(errors.New("backend gone"))

	down := nextOf[MessageDown](t, events)
	if down.Reason != "backend gone" {
		t.Fatalf("got %+v, want MessageDown(backend gone)", down)
	}
	eventually(t, "a restart", func() bool {
		starts, stops := fake.counts()
		return starts == 2 && stops >= 1
	})
}

// Failing to come up (control server unreachable, say) is retried by the node
// actor, without failing the application.
func TestNode_RetriesStart(t *testing.T) {
	fake := newFakePlane()
	fake.failStarts = 2
	o := testOptions(fake)
	o.RetryInterval = 50e6 // 50ms
	node := startNode(t, o)

	eventually(t, "up after two failures", func() bool {
		return inspect(t, node, nameNode)["state"] == "up"
	})
	if got := inspect(t, node, nameNode)["start_failures"]; got != "2" {
		t.Errorf("start_failures = %s, want 2", got)
	}
}

// Dial and friends fail cleanly while Tailscale has not come up.
func TestNode_HelpersWhileDown(t *testing.T) {
	fake := newFakePlane()
	fake.failStarts = 1 << 30
	node := startNode(t, testOptions(fake))
	pid, _ := spawnProbe(t, node)

	got := run(t, node, pid, func(p gen.Process) any {
		_, err := Dial(context.Background(), p, "tcp", "100.64.0.2:80")
		return err
	})
	if got != ErrDown {
		t.Fatalf("Dial while down = %v, want ErrDown", got)
	}
}
