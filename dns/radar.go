package dns

import (
	"fmt"
	"strings"
	"sync"

	"ergo.services/application/radar"
	"ergo.services/ergo/gen"
	mdns "github.com/miekg/dns"
)

// The metrics and the signal reported to radar (Options.Radar). radar adds a
// "node" label.
const (
	metricQueries   = "dns_queries_total"
	metricInstances = "dns_service_instances"
	metricOverlay   = "dns_overlay_nodes"
	signalReady     = "dns"
)

// queryCounts counts the server's answers by kind and rcode. The server's
// goroutines count, and the zone actor reports the growth to radar.
type queryCounts struct {
	mu       sync.Mutex
	counts   map[[2]string]uint64
	reported map[[2]string]uint64
}

func newQueryCounts() *queryCounts {
	return &queryCounts{counts: map[[2]string]uint64{}, reported: map[[2]string]uint64{}}
}

func (q *queryCounts) add(kind string, rcode int) {
	q.mu.Lock()
	q.counts[[2]string{kind, strings.ToLower(mdns.RcodeToString[rcode])}]++
	q.mu.Unlock()
}

// growth returns what was counted since the last call.
func (q *queryCounts) growth() map[[2]string]uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := map[[2]string]uint64{}
	for k, v := range q.counts {
		if d := v - q.reported[k]; d > 0 {
			out[k] = d
			q.reported[k] = v
		}
	}
	return out
}

func registerMetrics(p gen.Process) error {
	if err := radar.RegisterCounter(p, metricQueries, "Questions answered, by kind of name (node, app, svc, srv, apex, invalid, forward) and response code",
		[]string{"kind", "rcode"}); err != nil {
		return fmt.Errorf("dns: radar: %w", err)
	}
	if err := radar.RegisterGauge(p, metricInstances, "A service's instances, serving or failing their check", []string{"service", "state"}); err != nil {
		return fmt.Errorf("dns: radar: %w", err)
	}
	if err := radar.RegisterGauge(p, metricOverlay, "Nodes with an overlay address", nil); err != nil {
		return fmt.Errorf("dns: radar: %w", err)
	}
	// Ready once it answers, and with an overlay, once it has its addresses.
	if err := radar.RegisterService(p, signalReady, radar.ProbeReadiness, 0); err != nil {
		return fmt.Errorf("dns: radar: %w", err)
	}
	return nil
}
