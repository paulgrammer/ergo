package cri

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"ergo.services/application/radar"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// The metrics reported to radar (Options.Radar). radar adds a "node" label.
const (
	metricRuntimeUp         = "cri_runtime_up"
	metricPodsRunning       = "cri_pods_running"
	metricContainersRunning = "cri_containers_running"
	metricRestarts          = "cri_restarts_total"
	metricCalls             = "cri_calls_total"
)

// signalRuntime is the readiness signal of the runtime.
const signalRuntime gen.Atom = "cri_runtime"

func factoryReporter() gen.ProcessBehavior {
	return &reporter{}
}

type messageReport struct{}

// reporter tells the radar application how the runtime and the pods are: a
// readiness signal for the runtime and one per pod from Options, gauges,
// and counters of the restarts and the runtime calls. It asks the pods
// actor, rather than following its events, so a restarted actor costs it
// nothing.
type reporter struct {
	act.Actor
	options  Options
	client   *client
	signals  map[string]gen.Atom // by pod name
	restarts map[string]int      // by pod name, as last reported
}

func (r *reporter) Init(args ...any) error {
	r.options, r.client = args[0].(Options), args[1].(*client)
	r.signals = map[string]gen.Atom{}
	r.restarts = map[string]int{}
	if err := radar.RegisterGauge(r, metricRuntimeUp, "1 if the container runtime answers and is ready, 0 if not", nil); err != nil {
		return fmt.Errorf("cri: radar: %w", err)
	}
	if err := radar.RegisterGauge(r, metricPodsRunning, "Pods with a container running", nil); err != nil {
		return fmt.Errorf("cri: radar: %w", err)
	}
	if err := radar.RegisterGauge(r, metricContainersRunning, "Containers running, in the pods", nil); err != nil {
		return fmt.Errorf("cri: radar: %w", err)
	}
	if err := radar.RegisterCounter(r, metricRestarts, "Container restarts, by pod", []string{"pod"}); err != nil {
		return fmt.Errorf("cri: radar: %w", err)
	}
	if err := radar.RegisterCounter(r, metricCalls, "Calls to the container runtime", []string{"method", "result"}); err != nil {
		return fmt.Errorf("cri: radar: %w", err)
	}
	if err := radar.RegisterService(r, signalRuntime, radar.ProbeReadiness, 0); err != nil {
		return fmt.Errorf("cri: radar: register %s: %w", signalRuntime, err)
	}
	for _, p := range r.options.Pods {
		signal := gen.Atom("cri_" + p.Name)
		if err := radar.RegisterService(r, signal, radar.ProbeReadiness, 0); err != nil {
			return fmt.Errorf("cri: radar: register %s: %w", signal, err)
		}
		r.signals[p.Name] = signal
	}
	return r.Send(r.PID(), messageReport{})
}

func (r *reporter) HandleMessage(from gen.PID, message any) error {
	if _, ok := message.(messageReport); ok == false {
		return nil
	}
	defer func() {
		if _, err := r.SendAfter(r.PID(), messageReport{}, r.options.RadarInterval); err != nil {
			r.Log().Debug("cri: radar: schedule a report: %s", err)
		}
	}()

	if r.client.getInfo().Up {
		r.check(radar.ServiceUp(r, signalRuntime))
		r.check(radar.GaugeSet(r, metricRuntimeUp, 1, nil))
	} else {
		r.check(radar.ServiceDown(r, signalRuntime))
		r.check(radar.GaugeSet(r, metricRuntimeUp, 0, nil))
	}
	calls := r.client.takeCalls()
	for _, k := range slices.SortedFunc(maps.Keys(calls), func(a, b [2]string) int {
		return cmp.Or(cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1]))
	}) {
		r.check(radar.CounterAdd(r, metricCalls, calls[k], []string{k[0], k[1]}))
	}

	v, err := r.CallWithTimeout(gen.ProcessID{Name: namePods, Node: r.Node().Name()}, requestList{}, 10)
	if err != nil {
		r.Log().Debug("cri: radar: list the pods: %s", err)
		return nil
	}
	out, _ := v.(reply)
	pods, containers := 0, 0
	seen := map[string]bool{}
	for _, p := range out.Pods {
		seen[p.Name] = true
		running := false
		for _, c := range p.Containers {
			if c.State == StateRunning {
				containers++
				running = true
			}
		}
		if running {
			pods++
		}
		if signal, ok := r.signals[p.Name]; ok {
			if running {
				r.check(radar.ServiceUp(r, signal))
			} else {
				r.check(radar.ServiceDown(r, signal))
			}
		}
		if d := p.Restarts - r.restarts[p.Name]; d > 0 {
			r.check(radar.CounterAdd(r, metricRestarts, float64(d), []string{p.Name}))
		}
		r.restarts[p.Name] = p.Restarts
	}
	for name := range r.restarts {
		if seen[name] == false {
			delete(r.restarts, name)
		}
	}
	// A pod from Options that was removed holds the node back no more.
	for _, name := range slices.Sorted(maps.Keys(r.signals)) {
		if seen[name] {
			continue
		}
		if err := radar.UnregisterService(r, r.signals[name]); err != nil {
			r.Log().Debug("cri: radar: %s", err)
		}
		delete(r.signals, name)
	}
	r.check(radar.GaugeSet(r, metricPodsRunning, float64(pods), nil))
	r.check(radar.GaugeSet(r, metricContainersRunning, float64(containers), nil))
	return nil
}

// check logs a failure to report to radar.
func (r *reporter) check(err error) {
	if err != nil {
		r.Log().Debug("cri: radar: %s", err)
	}
}
