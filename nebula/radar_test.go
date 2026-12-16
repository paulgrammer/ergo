package nebula

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"ergo.services/application/radar"
	"ergo.services/ergo"
	"ergo.services/ergo/gen"
)

// With Options.Radar, the node is ready once the data plane is up, and the
// tunnel, enrollment and signer are metrics on radar's HTTP port.
func TestRadar(t *testing.T) {
	c := newCluster(t)
	f := newFakePlane()
	o := Options{
		Authority:  &AuthorityOptions{Network: netip.MustParsePrefix("100.64.0.0/24")},
		Enrollment: &Enrollment{Signers: []gen.Atom{c.signer}, RetryInterval: 100 * time.Millisecond},
		Radar:      true,
		// Faster than the test's polling, slow enough to see the down state.
		RadarInterval: 100 * time.Millisecond,
	}
	f.install(&o)
	httpPort := freePort(t)
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{
		// radar first: nebula depends on it, and the node doesn't reorder.
		radar.CreateApp(radar.Options{Port: httpPort}),
		CreateApp(o),
	}}
	nopt.Log.Level = gen.LogLevelError
	nopt.Network.Cookie = "nebula-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: c.signerPort, PortRange: 1}}
	node, err := ergo.StartNode(c.signer, nopt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(node.Stop)

	get := func(path string) (int, string) {
		resp, err := http.Get(fmt.Sprintf("http://localhost:%d%s", httpPort, path))
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	metric := func(name string) float64 {
		_, body := get("/metrics")
		m := regexp.MustCompile(`(?m)^` + name + `(\{[^}]*\})? (\S+)$`).FindStringSubmatch(body)
		if m == nil {
			return -1
		}
		v, _ := strconv.ParseFloat(m[2], 64)
		return v
	}

	eventually(t, "ready with the tunnel up", func() bool {
		code, body := get("/health/ready")
		return code == http.StatusOK && strings.Contains(body, string(signalTunnel))
	})
	eventually(t, "metrics", func() bool {
		return metric(metricUp) == 1 &&
			metric(metricMembers) == 1 &&
			metric(metricIssued) == 1 &&
			metric(metricCAsTrusted) == 1
	})
	now := float64(time.Now().Unix())
	if v := metric(metricCertNotAfter); v < now {
		t.Errorf("cert not after: %v", v)
	}
	if v := metric(metricCANotAfter); v < metric(metricCertNotAfter) {
		t.Errorf("ca not after %v, before the cert's", v)
	}

	// The data plane exits: the tunnel restarts it, and counts it.
	f.exit(errors.New("fake exit"))
	eventually(t, "a restart counted", func() bool { return metric(metricRestarts) >= 1 })
	if v := metric(metricRestarts); v != 1 {
		t.Errorf("restarts: %v, want 1", v)
	}
	eventually(t, "ready again", func() bool {
		code, _ := get("/health/ready")
		return code == http.StatusOK && metric(metricUp) == 1
	})
}
