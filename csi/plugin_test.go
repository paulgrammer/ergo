package csi

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestHelperPluginProcess is the plugin TestPlugin_Command starts: a fake
// driver serving on CSI_FAKE_SOCKET, which exits when the file
// <socket>.exit appears. It appends a line to <socket>.starts each time it
// starts.
func TestHelperPluginProcess(t *testing.T) {
	socket := os.Getenv("CSI_FAKE_SOCKET")
	if socket == "" {
		t.Skip("run by TestPlugin_Command")
	}
	os.Remove(socket + ".exit")
	starts, err := os.OpenFile(socket+".starts", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	starts.WriteString("started\n")
	starts.Close()
	fakeDriverAt(socket, true, true).serve(t)
	for {
		if exists(socket + ".exit") {
			os.Exit(0)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A plugin with a Command is started by the application, and started again
// when it exits.
func TestPlugin_Command(t *testing.T) {
	socket := filepath.Join(tempDir(t), "p.sock")
	starts := func() int {
		b, _ := os.ReadFile(socket + ".starts")
		return strings.Count(string(b), "started")
	}
	o := testOptions(t, Plugin{
		Name:     "spawned",
		Endpoint: socket,
		Command:  []string{os.Args[0], "-test.run=^TestHelperPluginProcess$"},
		Env:      []string{"CSI_FAKE_SOCKET=" + socket},
	})
	n := startNode(t, "spawner@localhost", o)
	if up := nextOf[PluginUp](t, n.events); up.Info.Name != "spawned" || up.Info.Driver != "fake.csi.test" {
		t.Fatalf("up: %+v", up)
	}
	if starts() != 1 {
		t.Fatalf("started %d times", starts())
	}

	// It exits: down, started again, up.
	if err := os.WriteFile(socket+".exit", nil, 0o644); err != nil {
		t.Fatal(err)
	}
	nextOf[PluginDown](t, n.events)
	nextOf[PluginUp](t, n.events)
	if starts() != 2 {
		t.Errorf("started %d times", starts())
	}
	n.waitPlugin(t, "spawned")
}
