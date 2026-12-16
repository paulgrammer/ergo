package rclone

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

// With Options.Radar, a mounted drive is a readiness signal and its state
// and file requests are metrics, on radar's HTTP port.
func TestRadar(t *testing.T) {
	f := newFake()
	o := Options{
		Remotes: map[string]Remote{"radar-mem": {Type: "memory"}},
		Drives: []Drive{
			{Name: "media", Remote: "radar-mem:radar-media", Path: "/mnt/radar-media"},
			{Name: "docs", Remote: "radar-mem:radar-docs"}, // direct: no signal
		},
		Radar:         true,
		RadarInterval: 100 * time.Millisecond,
		RetryInterval: time.Hour, // stays down once it exits
	}
	f.install(&o)
	httpPort := freePort(t)
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{
		// radar first: rclone depends on it, and the node doesn't reorder.
		radar.CreateApp(radar.Options{Port: httpPort}),
		CreateApp(o),
	}}
	nopt.Log.Level = gen.LogLevelError
	nopt.Network.Cookie = "rclone-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: freePort(t), PortRange: 1}}
	node, err := ergo.StartNode("radar@localhost", nopt)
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
	metric := func(name, labels string) string {
		_, body := get("/metrics")
		re := regexp.MustCompile(`(?m)^` + name + `\{[^}]*` + labels + `[^}]*\} (\S+)$`)
		if m := re.FindStringSubmatch(body); m != nil {
			return m[1]
		}
		return ""
	}

	eventually(t, "ready with the drive mounted", func() bool {
		code, body := get("/health/ready")
		return code == http.StatusOK && strings.Contains(body, "rclone_media")
	})
	if _, body := get("/health/ready"); strings.Contains(body, "rclone_docs") {
		t.Errorf("a direct drive has a signal: %s", body)
	}
	eventually(t, "mounted gauge", func() bool { return metric(metricMounted, `drive="media"`) == "1" })

	pid, _ := spawnProbe(t, node)
	run(t, node, pid, func(p gen.Process) any {
		files := FilesOf(p, "docs")
		files.WriteFile("a.txt", []byte("a"), 0o644)
		files.ReadFile("a.txt")
		files.ReadFile("missing.txt")
		return nil
	})
	eventually(t, "file request counters", func() bool {
		return metric(metricFileRequests, `drive="docs",node="radar@localhost",op="write",result="ok"`) == "1" &&
			metric(metricFileRequests, `op="read",result="not_exist"`) == "1"
	})

	// The mount exits: the node isn't ready until it's back.
	f.exit("/mnt/radar-media", errFake)
	eventually(t, "not ready", func() bool {
		code, _ := get("/health/ready")
		return code == http.StatusServiceUnavailable
	})
	eventually(t, "mounted gauge down", func() bool { return metric(metricMounted, `drive="media"`) == "0" })
	if code, _ := get("/health/live"); code != http.StatusOK {
		t.Errorf("liveness: %d; a drive only affects readiness", code)
	}

	// Unmounted at run time, it no longer holds the node back.
	run(t, node, pid, func(p gen.Process) any { return Unmount(p, "media") })
	eventually(t, "ready again", func() bool {
		code, body := get("/health/ready")
		return code == http.StatusOK && strings.Contains(body, "rclone_media") == false
	})
}
