package exec

import (
	"fmt"

	"ergo.services/application/radar"
	"ergo.services/ergo/gen"
)

// The metrics reported to radar (Options.Radar). radar adds a "node" label.
const (
	metricRunning  = "exec_running"
	metricCommands = "exec_commands_total"
)

// registerMetrics registers exec's metrics, from the manager.
func registerMetrics(p gen.Process) error {
	if err := radar.RegisterGauge(p, metricRunning, "Commands running now: sessions and runs", []string{"kind"}); err != nil {
		return fmt.Errorf("exec: radar: %w", err)
	}
	if err := radar.RegisterCounter(p, metricCommands,
		"Commands asked for, by command (a named command, or * for any other) and how they ended",
		[]string{"command", "result"}); err != nil {
		return fmt.Errorf("exec: radar: %w", err)
	}
	return nil
}

// metricCommand is a command's label: its name, or "*" for a command line,
// script or shell, so that metrics hold neither arguments nor secrets.
func metricCommand(c Cmd) string {
	if c.Name != "" {
		return c.Name
	}
	return "*"
}

// result is how a command ended, for exec_commands_total.
func result(code int, signal string, timedOut bool) string {
	switch {
	case timedOut:
		return "timed_out"
	case signal != "":
		return "signaled"
	case code != 0:
		return "failed"
	}
	return "ok"
}

func countCommand(p gen.Process, command, result string) {
	radar.CounterAdd(p, metricCommands, 1, []string{command, result})
}
