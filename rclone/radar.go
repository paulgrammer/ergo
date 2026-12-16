package rclone

import (
	"fmt"
	"maps"
	"slices"

	"ergo.services/application/radar"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// The metrics reported to radar (Options.Radar). radar adds a "node" label.
const (
	metricMounted      = "rclone_drive_mounted"
	metricUploads      = "rclone_drive_uploads"
	metricFileRequests = "rclone_file_requests_total"
)

func factoryReporter() gen.ProcessBehavior {
	return &reporter{}
}

type messageReport struct{}

// reporter tells the radar application how the drives are: a readiness
// signal per mounted drive, and gauges for their state and pending uploads.
// It asks the mounter, rather than following its events, so a restarted
// mounter costs it nothing.
type reporter struct {
	act.Actor
	options Options
	signals map[string]gen.Atom // by drive name
}

func (r *reporter) Init(args ...any) error {
	r.options = args[0].(Options)
	r.signals = map[string]gen.Atom{}
	labels := []string{"drive"}
	if err := radar.RegisterGauge(r, metricMounted, "1 if the drive is mounted, 0 if it is down", labels); err != nil {
		return fmt.Errorf("rclone: radar: %w", err)
	}
	if err := radar.RegisterGauge(r, metricUploads, "Files written to the drive's mount and not uploaded yet", labels); err != nil {
		return fmt.Errorf("rclone: radar: %w", err)
	}
	if err := radar.RegisterCounter(r, metricFileRequests, "File requests answered for the drive (Files and the ergo backend)",
		[]string{"drive", "op", "result"}); err != nil {
		return fmt.Errorf("rclone: radar: %w", err)
	}
	r.Send(r.PID(), messageReport{})
	return nil
}

func (r *reporter) HandleMessage(from gen.PID, message any) error {
	if _, ok := message.(messageReport); ok == false {
		return nil
	}
	defer r.SendAfter(r.PID(), messageReport{}, r.options.RadarInterval)

	v, err := r.CallWithTimeout(gen.ProcessID{Name: nameMounter, Node: r.Node().Name()}, requestList{}, 10)
	if err != nil {
		r.Log().Debug("rclone: radar: list the drives: %s", err)
		return nil
	}
	out, _ := v.(reply)
	seen := map[string]bool{}
	for _, m := range out.Mounts {
		if m.State == StateDirect {
			continue
		}
		seen[m.Name] = true
		r.report(m)
	}
	// Drives unmounted at run time no longer hold the node back.
	for _, name := range slices.Sorted(maps.Keys(r.signals)) {
		if seen[name] {
			continue
		}
		if err := radar.UnregisterService(r, r.signals[name]); err != nil {
			r.Log().Debug("rclone: radar: %s", err)
		}
		delete(r.signals, name)
		radar.GaugeSet(r, metricMounted, 0, []string{name})
		radar.GaugeSet(r, metricUploads, 0, []string{name})
	}
	return nil
}

func (r *reporter) report(m MountInfo) {
	signal, known := r.signals[m.Name]
	if known == false {
		signal = gen.Atom("rclone_" + m.Name)
		if err := radar.RegisterService(r, signal, radar.ProbeReadiness, 0); err != nil {
			r.Log().Warning("rclone: radar: register %s: %s", signal, err)
			return
		}
		r.signals[m.Name] = signal
	}
	up := 0.0
	if m.State == StateMounted {
		up = 1
		radar.ServiceUp(r, signal)
	} else {
		radar.ServiceDown(r, signal)
	}
	radar.GaugeSet(r, metricMounted, up, []string{m.Name})
	radar.GaugeSet(r, metricUploads, float64(m.Uploads), []string{m.Name})
}

// countDenied counts a file request the drive's Access refused.
func countDenied(p gen.Process, drive, op string) {
	radar.CounterAdd(p, metricFileRequests, 1, []string{drive, op, "denied"})
}

// countFileRequest counts an answered file request, when radar is on.
func countFileRequest(p gen.Process, drive, op string, out reply) {
	result := "ok"
	switch {
	case out.NotExist:
		result = "not_exist"
	case out.Error != "":
		result = "error"
	}
	radar.CounterAdd(p, metricFileRequests, 1, []string{drive, op, result})
}
