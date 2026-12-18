package cni

import (
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"ergo.services/application/radar"
)

// With Options.Radar, the network is a readiness signal, and the leases,
// the free subnets and the lost races are metrics, on radar's HTTP port.
func TestRadar(t *testing.T) {
	names := testNames("a", "b", "c")
	c := newCluster(t, names...)
	o := testOptions(t)
	o.Radar = true
	o.RadarInterval = 50 * time.Millisecond
	httpPort := freePort(t)
	a := c.start(names[0], o, radar.CreateApp(radar.Options{Port: httpPort}))
	// Only a of three runs, so there is no leader and no subnet yet: holding
	// the backend now is in time.
	a.backend.set(func(f *fakeBackend) { f.hold = true })

	get := func(path string) (int, string) {
		resp, err := http.Get(fmt.Sprintf("http://localhost:%d%s", httpPort, path))
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close() //nolint:errcheck // read to the end
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	metric := func(name string) string {
		_, body := get("/metrics")
		re := regexp.MustCompile(`(?m)^` + name + `\{[^}]*\} (\S+)$`)
		if m := re.FindStringSubmatch(body); m != nil {
			return m[1]
		}
		return ""
	}

	// Not ready while there is no leader, nor once the backend holds back.
	if code, _ := get("/health/ready"); code != http.StatusServiceUnavailable {
		t.Errorf("ready without a subnet: %d", code)
	}
	c.start(names[1], testOptions(t))
	c.start(names[2], testOptions(t))
	eventually(t, "three leases", func() bool { return metric(metricLeases) == "3" })
	if got := metric(metricFreeSubnets); got != "253" {
		t.Errorf("free subnets: %s", got)
	}
	if metric(metricConflicts) == "" {
		t.Error("no conflicts counter")
	}
	if code, _ := get("/health/ready"); code != http.StatusServiceUnavailable {
		t.Errorf("ready while the backend holds back: %d", code)
	}
	a.backend.set(func(f *fakeBackend) { f.hold = false })
	eventually(t, "ready", func() bool {
		code, body := get("/health/ready")
		return code == http.StatusOK && strings.Contains(body, string(signalNetwork))
	})
}
