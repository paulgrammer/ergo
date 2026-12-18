package cri

import (
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"ergo.services/application/radar"
	"ergo.services/ergo/gen"
)

// With Options.Radar, the runtime and each pod from Options are readiness
// signals, and the pods, restarts and runtime calls are metrics, on radar's
// HTTP port.
func TestRadar(t *testing.T) {
	f := newFakeRuntime(t)
	f.set(func(f *fakeRuntime) { f.images["busybox"] = true })
	o := testOptions(t, f)
	o.Radar = true
	o.RadarInterval = 50 * time.Millisecond
	o.Pods = []Pod{{Name: "svc", Containers: []Container{{Name: "c", Image: "busybox"}}}}
	httpPort := freePort(t)
	// radar first: cri depends on it, and the node doesn't reorder.
	n := startNode(t, "radar@localhost", o, radar.CreateApp(radar.Options{Port: httpPort}))

	get := func(path string) (int, string) {
		resp, err := http.Get(fmt.Sprintf("http://localhost:%d%s", httpPort, path))
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close() //nolint:errcheck // read to the end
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

	eventually(t, "ready with the runtime and the pod up", func() bool {
		code, body := get("/health/ready")
		return code == http.StatusOK && strings.Contains(body, "cri_runtime") && strings.Contains(body, "cri_svc")
	})
	eventually(t, "gauges", func() bool {
		return metric(metricRuntimeUp, "") == "1" && metric(metricPodsRunning, "") == "1" && metric(metricContainersRunning, "") == "1"
	})
	eventually(t, "call counters", func() bool {
		return metric(metricCalls, `method="RunPodSandbox",node="radar@localhost",result="ok"`) == "1"
	})

	// The pod's container exits: counted as a restart once it is back.
	info := n.mustGet(t, "svc")
	f.exit(info.Containers[0].ID, 1)
	eventually(t, "restart counted", func() bool { return metric(metricRestarts, `pod="svc"`) == "1" })

	// The runtime isn't ready: neither is the node.
	f.set(func(f *fakeRuntime) { f.notReady = true })
	eventually(t, "not ready", func() bool {
		code, _ := get("/health/ready")
		return code == http.StatusServiceUnavailable
	})
	eventually(t, "runtime gauge down", func() bool { return metric(metricRuntimeUp, "") == "0" })
	if code, _ := get("/health/live"); code != http.StatusOK {
		t.Errorf("liveness: %d; the runtime only affects readiness", code)
	}
	f.set(func(f *fakeRuntime) { f.notReady = false })
	eventually(t, "ready again", func() bool {
		code, _ := get("/health/ready")
		return code == http.StatusOK
	})

	// A pod from Options removed holds the node back no more.
	if err, _ := n.run(t, func(p gen.Process) any { return Remove(p, "svc") }).(error); err != nil {
		t.Fatal(err)
	}
	eventually(t, "signal gone", func() bool {
		_, body := get("/health/ready")
		return strings.Contains(body, "cri_svc") == false
	})
}
