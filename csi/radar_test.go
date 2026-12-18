package csi

import (
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"ergo.services/application/radar"
	"ergo.services/ergo"
	"ergo.services/ergo/gen"
	"ergo.services/ergo/net/registrar"
)

// With Options.Radar, each plugin is a readiness signal, and the volumes,
// mounts and plugin calls are metrics, on radar's HTTP port.
func TestRadar(t *testing.T) {
	drv := newFakeDriver(t, true, true)
	o := testOptions(t, drv.plugin("fake"))
	o.Radar = true
	o.RadarInterval = 100 * time.Millisecond
	httpPort := freePort(t)
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{
		// radar first: csi depends on it, and the node doesn't reorder.
		radar.CreateApp(radar.Options{Port: httpPort}),
		CreateApp(o),
	}}
	nopt.Log.Level = gen.LogLevelError
	nopt.Log.DefaultLogger.DisableBanner = true
	nopt.Network.Cookie = "csi-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: freePort(t), PortRange: 1}}
	nopt.Network.Registrar = registrar.Create(registrar.Options{Port: registrarPort(t)})
	node, err := ergo.StartNode("radar@localhost", nopt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(node.Stop)
	n := &testNode{Node: node, events: make(chan any, 64)}
	if n.probe, err = node.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, n.events); err != nil {
		t.Fatal(err)
	}

	get := func(path string) (int, string) {
		resp, err := http.Get(fmt.Sprintf("http://localhost:%d%s", httpPort, path))
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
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

	eventually(t, "ready with the plugin up", func() bool {
		code, body := get("/health/ready")
		return code == http.StatusOK && strings.Contains(body, "csi_fake")
	})
	eventually(t, "plugin gauge", func() bool { return metric(metricPluginHealthy, `plugin="fake"`) == "1" })

	n.mustCreate(t, Volume{Name: "data", Plugin: "fake"})
	n.mustMount(t, "data", filepath.Join(tempDir(t), "data"), false)
	eventually(t, "volume, claim and mount gauges", func() bool {
		return metric(metricVolumes, "") == "1" && metric(metricClaims, "") == "1" && metric(metricMounts, "") == "1"
	})
	eventually(t, "call counters", func() bool {
		return metric(metricCalls, `method="CreateVolume",node="radar@localhost",result="ok"`) == "1" &&
			metric(metricCalls, `method="NodePublishVolume"`) == "1"
	})

	// The plugin stops answering: the node isn't ready until it's back.
	drv.setFail("Probe", errFake)
	eventually(t, "not ready", func() bool {
		code, _ := get("/health/ready")
		return code == http.StatusServiceUnavailable
	})
	eventually(t, "plugin gauge down", func() bool { return metric(metricPluginHealthy, `plugin="fake"`) == "0" })
	eventually(t, "failed probes counted", func() bool {
		return metric(metricCalls, `method="Probe",node="radar@localhost",result="Internal"`) != ""
	})
	if code, _ := get("/health/live"); code != http.StatusOK {
		t.Errorf("liveness: %d; a plugin only affects readiness", code)
	}
	drv.setFail("Probe", nil)
	eventually(t, "ready again", func() bool {
		code, _ := get("/health/ready")
		return code == http.StatusOK
	})
}
