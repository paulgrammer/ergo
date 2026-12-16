package nebula

import (
	"fmt"
	"strconv"
	"time"

	"ergo.services/application/radar"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// The signal and metrics reported to radar (Options.Radar). radar adds a
// "node" label to every metric.
const (
	signalTunnel gen.Atom = "nebula_tunnel"

	metricUp       = "nebula_up"
	metricPeers    = "nebula_peers"
	metricRestarts = "nebula_restarts_total"
	metricReplaced = "nebula_address_changes_total"

	metricCertNotAfter    = "nebula_cert_not_after_seconds"
	metricRenewals        = "nebula_renewals_total"
	metricRenewalFailures = "nebula_renewal_failures_total"

	metricMembers    = "nebula_signer_members"
	metricIssued     = "nebula_signer_issued_total"
	metricRejected   = "nebula_signer_rejected_total"
	metricCANotAfter = "nebula_signer_ca_not_after_seconds"
	metricCAsTrusted = "nebula_signer_cas_trusted"
	metricCertsOldCA = "nebula_signer_certs_from_old_ca"
	// radarCallTimeout (seconds) is short: a call that reaches the tunnel as
	// it dies is only answered by the timeout, and the reporter waits.
	radarCallTimeout  = 1
	inspectNotAfter   = "not_after"
	inspectCANotAfter = "ca_not_after"
)

func factoryReporter() gen.ProcessBehavior {
	return &reporter{}
}

type messageReport struct{}

// reporter tells the radar application how Nebula is on this node: the
// readiness signal "nebula_tunnel", up while the data plane is, and metrics
// for the tunnel, the enroller and the signer. It asks them by name for what
// they report to Inspect, and monitors the tunnel by name to count its
// restarts, so a restarted actor costs it nothing.
type reporter struct {
	act.Actor
	options Options
	// totals already counted, by metric: Inspect reports running totals,
	// Prometheus counters take increments.
	totals map[string]float64
	// monitoring is whether the tunnel is monitored: its going down means
	// the data plane exited, and the supervisor starts it again.
	monitoring bool
}

type metricSpec struct {
	name, help string
	counter    bool
	labels     []string
}

func (r *reporter) Init(args ...any) error {
	r.options = args[0].(Options)
	r.totals = map[string]float64{}

	specs := []metricSpec{
		{metricUp, "1 if the Nebula data plane is up", false, nil},
		{metricPeers, "Nebula tunnels to other hosts", false, []string{"relayed"}},
		{metricRestarts, "Times the data plane exited and was started again", true, nil},
		{metricReplaced, "Times the data plane was replaced for a new address", true, nil},
	}
	if r.options.Enrollment != nil {
		specs = append(specs,
			metricSpec{metricCertNotAfter, "When this node's certificate expires (Unix time)", false, nil},
			metricSpec{metricRenewals, "Certificates renewed", true, nil},
			metricSpec{metricRenewalFailures, "Failed enrollments and renewals", true, nil},
		)
	}
	if r.options.Authority != nil {
		specs = append(specs,
			metricSpec{metricMembers, "Members the signer knows", false, nil},
			metricSpec{metricIssued, "Certificates the signer issued", true, nil},
			metricSpec{metricRejected, "Enrollments the signer refused", true, nil},
			metricSpec{metricCANotAfter, "When the signing CA expires (Unix time)", false, nil},
			metricSpec{metricCAsTrusted, "CAs in the trust bundle (2 during a rotation)", false, nil},
			metricSpec{metricCertsOldCA, "Unexpired certificates from a CA being retired", false, nil},
		)
	}
	for _, s := range specs {
		register := radar.RegisterGauge
		if s.counter {
			register = radar.RegisterCounter
		}
		if err := register(r, s.name, s.help, s.labels); err != nil {
			return fmt.Errorf("nebula: radar: %w", err)
		}
	}
	if err := radar.RegisterService(r, signalTunnel, radar.ProbeReadiness, 0); err != nil {
		return fmt.Errorf("nebula: radar: %w", err)
	}
	radar.ServiceDown(r, signalTunnel) // until the tunnel says otherwise
	r.Send(r.PID(), messageReport{})
	return nil
}

func (r *reporter) HandleMessage(from gen.PID, message any) error {
	if down, ok := message.(gen.MessageDownProcessID); ok {
		if down.ProcessID.Name == nameTunnel {
			r.monitoring = false
			radar.CounterAdd(r, metricRestarts, 1, nil)
			delete(r.totals, metricReplaced) // the new one counts from zero
		}
		return nil
	}
	if _, ok := message.(messageReport); ok == false {
		return nil
	}
	defer r.SendAfter(r.PID(), messageReport{}, r.options.RadarInterval)
	r.reportTunnel()
	if r.options.Enrollment != nil {
		r.reportEnroller()
	}
	if r.options.Authority != nil {
		r.reportSigner()
	}
	return nil
}

func (r *reporter) reportTunnel() {
	if r.monitoring == false {
		// Not there between a restart and its new start: try next time.
		r.monitoring = r.MonitorProcessID(gen.ProcessID{Name: nameTunnel, Node: r.Node().Name()}) == nil
	}
	info, ok := r.inspect(nameTunnel)
	if ok == false || info["state"] != StateUp.String() {
		radar.ServiceDown(r, signalTunnel)
		radar.GaugeSet(r, metricUp, 0, nil)
		return
	}
	radar.ServiceUp(r, signalTunnel)
	radar.GaugeSet(r, metricUp, 1, nil)
	r.total(metricReplaced, info["restarts"])

	v, err := r.CallWithTimeout(gen.ProcessID{Name: nameTunnel, Node: r.Node().Name()}, requestPeers{}, radarCallTimeout)
	if peers, ok := v.([]Peer); err == nil && ok {
		var direct, relayed float64
		for _, p := range peers {
			if p.Relayed {
				relayed++
			} else {
				direct++
			}
		}
		radar.GaugeSet(r, metricPeers, direct, []string{"false"})
		radar.GaugeSet(r, metricPeers, relayed, []string{"true"})
	}
}

func (r *reporter) reportEnroller() {
	info, ok := r.inspect(nameEnroller)
	if ok == false {
		return
	}
	if info["enrolled"] == "true" {
		r.timestamp(metricCertNotAfter, info[inspectNotAfter])
	}
	r.total(metricRenewals, info["renewals"])
	r.total(metricRenewalFailures, info["failures"])
}

func (r *reporter) reportSigner() {
	info, ok := r.inspect(nameSigner)
	if ok == false {
		return
	}
	r.gauge(metricMembers, info["members"])
	r.gauge(metricCAsTrusted, info["ca_trusted"])
	r.gauge(metricCertsOldCA, info["certs_from_old_ca"])
	r.timestamp(metricCANotAfter, info[inspectCANotAfter])
	r.total(metricIssued, info["issued"])
	r.total(metricRejected, info["rejected"])
}

func (r *reporter) inspect(name gen.Atom) (map[string]string, bool) {
	v, err := r.CallWithTimeout(gen.ProcessID{Name: name, Node: r.Node().Name()}, requestInspect{}, radarCallTimeout)
	if err != nil {
		r.Log().Debug("nebula: radar: inspect %s: %s", name, err)
		return nil, false
	}
	info, ok := v.(map[string]string)
	return info, ok
}

func (r *reporter) gauge(name, value string) {
	if v, err := strconv.ParseFloat(value, 64); err == nil {
		radar.GaugeSet(r, name, v, nil)
	}
}

func (r *reporter) timestamp(name, value string) {
	if t, err := time.Parse(time.RFC3339, value); err == nil {
		radar.GaugeSet(r, name, float64(t.Unix()), nil)
	}
}

// total counts what a running total grew by since the last report. A total
// that went down (its actor restarted) starts over from it.
func (r *reporter) total(name, value string) {
	v, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return
	}
	last, seen := r.totals[name]
	r.totals[name] = v
	switch {
	case seen == false || v < last:
		// New, or its actor restarted: what it reports is all new.
		if v > 0 {
			radar.CounterAdd(r, name, v, nil)
		}
	case v > last:
		radar.CounterAdd(r, name, v-last, nil)
	}
}
