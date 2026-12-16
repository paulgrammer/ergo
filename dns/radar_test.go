package dns

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"regexp"
	"testing"
	"time"

	"ergo.services/application/radar"
	"ergo.services/ergo/gen"
	mdns "github.com/miekg/dns"
)

// With Options.Radar, dns is ready once it has the overlay's addresses, and
// reports its questions, services' instances and overlay nodes on /metrics.
func TestRadar(t *testing.T) {
	httpPort := freePort(t)
	node, addr := startNode(t, "dns@localhost", cluster(), Options{
		Radar:         true,
		RadarInterval: 100 * time.Millisecond,
		Services: map[string]Service{
			"web": {Application: "web", Probe: func(_ context.Context, node gen.Atom, _ netip.Addr) error {
				if node == "worker@w2" {
					return errors.New("down")
				}
				return nil
			}},
		},
		Overlay: &Overlay{
			Event: gen.Event{Name: "overlay", Node: "dns@localhost"},
			Addrs: func(m any) map[gen.Atom][]netip.Addr {
				if members, ok := m.(overlayMembers); ok {
					out := map[gen.Atom][]netip.Addr{}
					for n, a := range members.Addrs {
						out[n] = []netip.Addr{netip.MustParseAddr(a)}
					}
					return out
				}
				return nil
			},
		},
	}, radar.CreateApp(radar.Options{Port: uint16(httpPort)}))

	get := func(path string) (int, string) {
		resp, err := http.Get(fmt.Sprintf("http://localhost:%d%s", httpPort, path))
		if err != nil {
			return 0, ""
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}
	metric := func(name, labels string) string {
		_, body := get("/metrics")
		re := regexp.MustCompile(`(?m)^` + name + `(\{[^}]*` + labels + `[^}]*\})? (\S+)$`)
		if m := re.FindStringSubmatch(body); m != nil {
			return m[2]
		}
		return ""
	}

	// No overlay addresses yet: not ready.
	eventually(t, "not ready", func() bool { code, _ := get("/health/ready"); return code == http.StatusServiceUnavailable })

	pid, err := node.Spawn(func() gen.ProcessBehavior { return &publisher{} }, gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := node.Call(pid, "overlay"); err != nil || v != "<nil>" {
		t.Fatalf("register: %v %v", v, err)
	}
	if v, _ := node.Call(pid, overlayMembers{Addrs: map[gen.Atom]string{"worker@w1": "100.64.0.1"}}); v != "<nil>" {
		t.Fatalf("publish: %v", v)
	}
	eventually(t, "ready", func() bool { code, _ := get("/health/ready"); return code == http.StatusOK })

	ask(t, addr, "worker.w1.node.ergo.internal", mdns.TypeA)
	ask(t, addr, "worker.w1.node.ergo.internal", mdns.TypeA)
	ask(t, addr, "nobody.w9.node.ergo.internal", mdns.TypeA)
	ask(t, addr, "example.com", mdns.TypeA) // no Forward: refused

	for _, c := range []struct{ name, labels, want string }{
		{metricQueries, `kind="node",node="dns@localhost",rcode="noerror"`, "2"},
		{metricQueries, `kind="node",node="dns@localhost",rcode="nxdomain"`, "1"},
		{metricQueries, `kind="forward",node="dns@localhost",rcode="refused"`, "1"},
		{metricInstances, `node="dns@localhost",service="web",state="serving"`, "1"},
		{metricInstances, `node="dns@localhost",service="web",state="failing"`, "1"},
		{metricOverlay, ``, "1"},
	} {
		eventually(t, c.name+" "+c.labels, func() bool { return metric(c.name, c.labels) == c.want })
	}
}
