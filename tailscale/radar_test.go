package tailscale

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"ergo.services/application/radar"
	"ergo.services/ergo"
	"ergo.services/ergo/gen"
)

// With Options.Radar, the node is ready once Tailscale is up, and the node
// actor and the router are metrics on radar's HTTP port.
func TestRadar(t *testing.T) {
	fake := newFakePlane()
	fake.failStarts = 1
	o := testOptions(fake)
	o.RetryInterval = 50 * time.Millisecond
	o.Radar = true
	o.RadarInterval = 100 * time.Millisecond
	httpPort := freeTCPPort(t)
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{
		// radar first: tailscale depends on it, and the node doesn't reorder.
		radar.CreateApp(radar.Options{Port: httpPort}),
		CreateApp(o),
	}}
	nopt.Log.Level = gen.LogLevelError
	nopt.Network.Cookie = "tailscale-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: freeTCPPort(t), PortRange: 1}}
	node, err := ergo.StartNode("tailscale-radar@localhost", nopt)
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
	metric := func(name, labels string) float64 {
		_, body := get("/metrics")
		m := regexp.MustCompile(`(?m)^`+name+`(\{[^}]*\})? (\S+)$`).FindAllStringSubmatch(body, -1)
		for _, s := range m {
			if strings.Contains(s[1], labels) {
				v, _ := strconv.ParseFloat(s[2], 64)
				return v
			}
		}
		return -1
	}

	eventually(t, "ready with Tailscale up", func() bool {
		code, body := get("/health/ready")
		return code == http.StatusOK && strings.Contains(body, string(signalNode))
	})
	eventually(t, "watch", fake.watching)
	fake.setPeers(fakePeer(t, fake, "n-a", "100.64.0.2", identity{Node: "a@host", Port: 15000}))
	eventually(t, "metrics", func() bool {
		return metric(metricUp, "") == 1 &&
			metric(metricStartFailures, "") == 1 &&
			metric(metricNodes, "") == 1 &&
			metric(metricPeers, `relayed="false"`) == 1
	})

	fake.exit(errors.New("fake exit"))
	eventually(t, "a restart counted", func() bool { return metric(metricRestarts, "") >= 1 })
	eventually(t, "ready again", func() bool {
		code, _ := get("/health/ready")
		return code == http.StatusOK && metric(metricUp, "") == 1
	})
}
