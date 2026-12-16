package exec

import (
	"fmt"
	"io"
	"net/http"
	"regexp"
	"testing"
	"time"

	"ergo.services/application/radar"
	"ergo.services/ergo"
	"ergo.services/ergo/gen"
)

// With Options.Radar, commands are counted by how they ended, and the
// running ones are a gauge, on radar's /metrics.
func TestRadar(t *testing.T) {
	httpPort := freePort(t)
	port := freePort(t)
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{
		radar.CreateApp(radar.Options{Port: httpPort}), // before exec: exec depends on it
		CreateApp(Options{
			Radar:     true,
			KillGrace: 300 * time.Millisecond,
			Commands: map[string]Command{
				"hello": {Argv: []string{"echo", "hello"}, Access: &Access{Run: []string{"^ops@"}}},
			},
		}),
	}}
	nopt.Log.Level = gen.LogLevelError
	nopt.Log.DefaultLogger.DisableBanner = true
	nopt.Network.Cookie = "exec-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: port, PortRange: 1}}
	node, err := ergo.StartNode("radar@localhost", nopt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(node.Stop)
	x := newTester(t, node)
	web := client(t, "web@localhost", node.Name(), port)

	metric := func(name, labels string) string {
		resp, err := http.Get(fmt.Sprintf("http://localhost:%d/metrics", httpPort))
		if err != nil {
			return ""
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		re := regexp.MustCompile(`(?m)^` + name + `\{[^}]*` + labels + `[^}]*\} (\S+)$`)
		if m := re.FindStringSubmatch(string(body)); m != nil {
			return m[1]
		}
		return ""
	}

	x.runOn(node.Name(), Cmd{Name: "hello"})
	x.runOn(node.Name(), Cmd{Script: "exit 3"})
	x.runOn(node.Name(), Cmd{Argv: []string{"sleep", "30"}, Timeout: 100 * time.Millisecond})
	web.runOn(node.Name(), Cmd{Name: "hello"}) // denied
	s := x.startOn(node.Name(), Cmd{Argv: []string{"sleep", "30"}})

	for _, c := range []struct{ labels, want string }{
		{`command="hello",node="radar@localhost",result="ok"`, "1"},
		{`command="\*",node="radar@localhost",result="failed"`, "1"},
		{`command="\*",node="radar@localhost",result="timed_out"`, "1"},
		{`command="hello",node="radar@localhost",result="denied"`, "1"},
	} {
		eventually(t, c.labels, func() bool { return metric(metricCommands, c.labels) == c.want })
	}
	eventually(t, "a running session", func() bool { return metric(metricRunning, `kind="session"`) == "1" })

	x.do(func(p gen.Process) error { return Signal(p, s, "KILL") })
	x.collect(5 * time.Second)
	eventually(t, "the signaled session", func() bool {
		return metric(metricCommands, `command="\*",node="radar@localhost",result="signaled"`) == "1" &&
			metric(metricRunning, `kind="session"`) == "0"
	})
}
