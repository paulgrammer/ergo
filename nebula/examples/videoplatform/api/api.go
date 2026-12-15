// Package api is the platform's control node: the HTTP API, the scheduler
// that places jobs on workers, the worker registry, and the web player.
package api

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/paulgrammer/ergo/nebula/examples/videoplatform/protocol"

	"ergo.services/ergo/act"
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
	"ergo.services/ergo/meta"
)

// The api's own processes.
const (
	nameAPI      gen.Atom = "api"
	nameRegistry gen.Atom = "api_registry"
	nameWeb      gen.Atom = "api_web"
)

const (
	retryInterval = 3 * time.Second
	// A job whose worker node is lost is scheduled again, up to this many
	// times in all.
	maxAttempts = 3
)

// Job states.
const (
	stateQueued      = "queued"      // waiting for a transcoder
	stateProbing     = "probing"     // ffprobe on the input
	stateStarting    = "starting"    // live: streaming, waiting for the first segments
	stateLive        = "live"        // live: segments are being published
	stateTranscoding = "transcoding" // vod: encoding the renditions
	statePackaging   = "packaging"   // vod: fetching the renditions and packaging
	stateReady       = "ready"       // vod: packaged
	stateEnded       = "ended"       // live: the source ended
	stateStopped     = "stopped"     // stopped through the api
	stateFailed      = "failed"
)

func terminal(state string) bool {
	switch state {
	case stateReady, stateEnded, stateStopped, stateFailed:
		return true
	}
	return false
}

// CreateApp creates the api application: the HTTP API, the scheduler and
// the worker registry. hub is the signer whose membership lists the workers.
func CreateApp(hub gen.Atom, httpPort uint16, publicURL string) gen.ApplicationBehavior {
	return &apiApp{hub: hub, httpPort: httpPort, publicURL: strings.TrimRight(publicURL, "/")}
}

type apiApp struct {
	app.Application
	hub       gen.Atom
	httpPort  uint16
	publicURL string
}

func (a *apiApp) Load(args ...any) (gen.ApplicationSpec, error) {
	return gen.ApplicationSpec{
		Name:    "api_app",
		Network: gen.ApplicationNetwork{RegisterTypes: protocol.Types()},
		Group: []gen.ApplicationMemberSpec{
			{
				Name:    nameRegistry,
				Factory: func() gen.ProcessBehavior { return &registry{} },
				Args:    []any{a.hub},
			},
			{
				Name:    nameWeb,
				Factory: func() gen.ProcessBehavior { return &webPool{} },
			},
			{
				Name:    nameAPI,
				Factory: func() gen.ProcessBehavior { return &api{} },
				Args:    []any{a.httpPort, a.publicURL},
			},
		},
	}, nil
}

// Job is a job as the api tracks it and shows it.
type Job struct {
	protocol.JobSpec
	State       string                `json:"state"`
	Error       string                `json:"error,omitempty"`
	Attempts    int                   `json:"attempts"`
	Created     time.Time             `json:"created"`
	Updated     time.Time             `json:"updated"`
	Transcoder  gen.Atom              `json:"transcoder,omitempty"`
	Packager    gen.Atom              `json:"packager,omitempty"`
	Probe       *protocol.Probed      `json:"probe,omitempty"`
	Transcoding *protocol.JobProgress `json:"transcoding,omitempty"`
	Packaging   *protocol.JobProgress `json:"packaging,omitempty"`
	Stream      string                `json:"stream,omitempty"`   // live: where the transcoder sends it, inside Nebula
	Manifest    string                `json:"manifest,omitempty"` // DASH
	Playlist    string                `json:"playlist,omitempty"` // HLS
	Player      string                `json:"player"`             // a web player for both

	sources []protocol.Source
	failed  gen.Atom // the worker node it last failed on: placed elsewhere if possible
	tpid    gen.PID  // the transcode process, on the transcoder
	ppid    gen.PID  // the packaging process, on the packager
}

// Requests from the web workers. Local calls: no need to register them.
type createJob struct{ Spec protocol.JobSpec }
type getJob struct{ ID string }
type listJobs struct{}
type deleteJob struct{ ID string }

var errNotFound = errors.New("job not found")

type messageSchedule struct{ id string }
type messageOpenLive struct{ id string }
type messagePackage struct{ id string }

// api is the scheduler. It owns the jobs, places each stage on a worker the
// registry picks, monitors the processes running them - remote monitors, over
// Nebula - and follows their reports.
//
//	live: transcoder probes -> packager opens a UDP stream -> transcoder
//	      streams to it -> segments appear: live
//	vod:  transcoder probes and encodes -> packager fetches the files over
//	      Nebula and packages them: ready
type api struct {
	act.Actor

	jobs      map[string]*Job
	publicURL string
}

func (a *api) Init(args ...any) error {
	httpPort := args[0].(uint16)
	a.publicURL = args[1].(string)
	a.jobs = make(map[string]*Job)

	// HTTP requests go to the api_web pool of web workers.
	handler := meta.CreateWebHandler(meta.WebHandlerOptions{Worker: nameWeb})
	if _, err := a.SpawnMeta(handler, gen.MetaOptions{}); err != nil {
		return err
	}
	server, err := meta.CreateWebServer(meta.WebServerOptions{Host: "0.0.0.0", Port: httpPort, Handler: handler})
	if err != nil {
		return err
	}
	if _, err := a.SpawnMeta(server, gen.MetaOptions{}); err != nil {
		return err
	}
	a.Log().Info("api listening on http://0.0.0.0:%d", httpPort)
	return nil
}

func (a *api) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	switch r := request.(type) {
	case createJob:
		b := make([]byte, 4)
		rand.Read(b)
		now := time.Now()
		job := &Job{JobSpec: r.Spec, State: stateQueued, Created: now, Updated: now}
		job.ID = r.Spec.Kind + "-" + hex.EncodeToString(b)
		job.Player = a.publicURL + "/play/" + job.ID
		a.jobs[job.ID] = job
		a.Log().Info("job %s: %s", job.ID, job.Input)
		a.schedule(job)
		return *job, nil

	case getJob:
		if job, ok := a.jobs[r.ID]; ok {
			return *job, nil
		}
		return errNotFound, nil

	case listJobs:
		list := []Job{}
		for _, job := range a.jobs {
			list = append(list, *job)
		}
		sort.Slice(list, func(i, j int) bool { return list[i].Created.After(list[j].Created) })
		return list, nil

	case deleteJob:
		job, ok := a.jobs[r.ID]
		if ok == false {
			return errNotFound, nil
		}
		if terminal(job.State) {
			// Delete the job and its output.
			delete(a.jobs, job.ID)
			a.cleanup(job)
			return *job, nil
		}
		a.stop(job)
		a.set(job, stateStopped, "")
		return *job, nil
	}
	return errors.New("unknown request"), nil
}

func (a *api) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageSchedule:
		if job := a.jobs[m.id]; job != nil && job.State == stateQueued {
			a.schedule(job)
		}

	case messageOpenLive:
		if job := a.jobs[m.id]; job != nil && job.State == stateProbing && job.Probe != nil {
			a.openLive(job)
		}

	case messagePackage:
		if job := a.jobs[m.id]; job != nil && job.State == statePackaging && job.ppid == (gen.PID{}) {
			a.packageVOD(job)
		}

	case protocol.Probed:
		job := a.reporting(from, m.Job)
		if job == nil || job.State != stateProbing {
			return nil
		}
		job.Probe = &m
		a.Log().Info("job %s: %dx%d %s, audio %t, %.1fs", job.ID, m.Width, m.Height, m.Codec, m.Audio, m.Duration)
		if job.Kind == protocol.KindLive {
			a.openLive(job)
		} else {
			a.set(job, stateTranscoding, "")
		}

	case protocol.JobProgress:
		job := a.reporting(from, m.Job)
		if job == nil || terminal(job.State) {
			return nil
		}
		if m.Role == protocol.RoleTranscoder {
			job.Transcoding = &m
		} else {
			job.Packaging = &m
			if job.State == stateStarting && m.Segments > 0 {
				a.set(job, stateLive, "")
			}
		}
		job.Updated = time.Now()

	case protocol.TranscodeDone:
		job := a.reporting(from, m.Job)
		if job == nil || job.State != stateTranscoding {
			return nil
		}
		job.sources = m.Sources
		a.set(job, statePackaging, "")
		a.packageVOD(job)

	case protocol.PackageDone:
		job := a.reporting(from, m.Job)
		if job == nil || job.State != statePackaging {
			return nil
		}
		job.Manifest, job.Playlist = m.Manifest, m.Playlist
		a.set(job, stateReady, "")
		// The packager has its copy: the transcoder's files can go.
		a.Send(gen.ProcessID{Name: protocol.NameTranscoder, Node: job.Transcoder}, protocol.Cleanup{Job: job.ID})

	case gen.MessageDownPID:
		a.down(m)
	}
	return nil
}

// reporting finds the job a report is about, checking it comes from one of
// the job's processes: a late report from a replaced process is dropped.
func (a *api) reporting(from gen.PID, id string) *Job {
	job := a.jobs[id]
	if job == nil || (from != job.tpid && from != job.ppid) {
		return nil
	}
	return job
}

func (a *api) set(job *Job, state, reason string) {
	if job.State != state {
		a.Log().Info("job %s: %s -> %s %s", job.ID, job.State, state, reason)
	}
	job.State, job.Error, job.Updated = state, reason, time.Now()
}

// schedule places the job on a transcoder.
func (a *api) schedule(job *Job) {
	node, err := a.pick(protocol.RoleTranscoder, job.failed)
	if err == nil {
		var v any
		v, err = a.Call(gen.ProcessID{Name: protocol.NameTranscoder, Node: node}, protocol.Transcode{Job: job.JobSpec, Owner: a.PID()})
		err = replyError(v, err)
		if err == nil {
			job.tpid = v.(protocol.Accepted).PID
			job.Transcoder = node
			job.Attempts++
			a.MonitorPID(job.tpid)
			a.set(job, stateProbing, "on "+string(node))
			return
		}
	}
	job.Error, job.Updated = "waiting: "+err.Error(), time.Now()
	a.SendAfter(a.PID(), messageSchedule{id: job.ID}, retryInterval)
}

// openLive opens the live stream on a packager and tells the transcoder
// where to send it.
func (a *api) openLive(job *Job) {
	node, err := a.pick(protocol.RolePackager, job.failed)
	if err == nil {
		var v any
		v, err = a.Call(gen.ProcessID{Name: protocol.NamePackager, Node: node},
			protocol.OpenLive{Job: job.JobSpec, Audio: job.Probe.Audio, Owner: a.PID()})
		err = replyError(v, err)
		if err == nil {
			ready := v.(protocol.LiveReady)
			job.ppid, job.Packager = ready.PID, node
			job.Manifest, job.Playlist = ready.Manifest, ready.Playlist
			job.Stream = fmt.Sprintf("udp://%s:%d", ready.Host, ready.Port)
			a.MonitorPID(job.ppid)
			a.Send(job.tpid, protocol.StartLive{Host: ready.Host, Port: ready.Port})
			a.set(job, stateStarting, "streaming to "+job.Stream)
			return
		}
	}
	job.Error, job.Updated = "waiting: "+err.Error(), time.Now()
	a.SendAfter(a.PID(), messageOpenLive{id: job.ID}, retryInterval)
}

// packageVOD hands the encoded renditions to a packager.
func (a *api) packageVOD(job *Job) {
	node, err := a.pick(protocol.RolePackager, job.failed)
	if err == nil {
		var v any
		v, err = a.Call(gen.ProcessID{Name: protocol.NamePackager, Node: node},
			protocol.PackageVOD{Job: job.JobSpec, Sources: job.sources, Owner: a.PID()})
		err = replyError(v, err)
		if err == nil {
			job.ppid, job.Packager = v.(protocol.Accepted).PID, node
			a.MonitorPID(job.ppid)
			job.Error = ""
			return
		}
	}
	job.Error, job.Updated = "waiting: "+err.Error(), time.Now()
	a.SendAfter(a.PID(), messagePackage{id: job.ID}, retryInterval)
}

func (a *api) pick(role string, exclude gen.Atom) (gen.Atom, error) {
	v, err := a.Call(nameRegistry, pickWorker{Role: role, Exclude: exclude})
	if err := replyError(v, err); err != nil {
		return "", err
	}
	return v.(gen.Atom), nil
}

// down follows the end of one of a job's processes.
func (a *api) down(m gen.MessageDownPID) {
	var job *Job
	for _, j := range a.jobs {
		if j.tpid == m.PID || j.ppid == m.PID {
			job = j
			break
		}
	}
	if job == nil {
		return
	}
	// The pids stay: a stage's last report may still be on its way, and
	// reporting() recognises it by them.
	transcode := m.PID == job.tpid
	if terminal(job.State) {
		return
	}

	if errors.Is(m.Reason, gen.TerminateReasonNormal) || m.Reason.Error() == gen.TerminateReasonNormal.Error() {
		switch {
		case job.Kind == protocol.KindVOD:
			// Expected: each stage ends once it has reported.
			return
		case transcode:
			// A live source that ended: close the stream.
			a.stop(job)
			a.set(job, stateEnded, "")
			return
		}
	}

	node, who := job.Transcoder, protocol.RoleTranscoder
	if transcode == false {
		node, who = job.Packager, protocol.RolePackager
	}
	reason := fmt.Sprintf("%s %s: %s", who, node, m.Reason)
	a.stop(job)

	if workerLost(m.Reason) && job.Attempts < maxAttempts {
		job.failed = node
		// The node is gone, not the job's fault: run it again elsewhere.
		job.Probe, job.Transcoding, job.Packaging, job.sources = nil, nil, nil, nil
		job.Stream, job.Manifest, job.Playlist, job.Packager = "", "", "", ""
		job.tpid, job.ppid = gen.PID{}, gen.PID{}
		a.set(job, stateQueued, "rescheduling, "+reason)
		a.schedule(job)
		return
	}
	a.set(job, stateFailed, reason)
}

// workerLost tells a worker that went away - its node lost or shut down -
// from a job that failed on it.
func workerLost(reason error) bool {
	for _, lost := range []error{gen.ErrNoConnection, gen.TerminateReasonShutdown} {
		// Reasons from a remote node arrive as plain errors: compare the text.
		if errors.Is(reason, lost) || reason.Error() == lost.Error() {
			return true
		}
	}
	return false
}

// stop ends whatever still runs for the job.
func (a *api) stop(job *Job) {
	for _, pid := range []gen.PID{job.tpid, job.ppid} {
		if pid != (gen.PID{}) {
			a.SendExit(pid, gen.TerminateReasonShutdown)
		}
	}
}

// cleanup removes a deleted job's files from its workers.
func (a *api) cleanup(job *Job) {
	if job.Transcoder != "" {
		a.Send(gen.ProcessID{Name: protocol.NameTranscoder, Node: job.Transcoder}, protocol.Cleanup{Job: job.ID})
	}
	if job.Packager != "" {
		a.Send(gen.ProcessID{Name: protocol.NamePackager, Node: job.Packager}, protocol.Cleanup{Job: job.ID})
	}
}

// replyError folds a call's two failure modes - the call failed, or the
// callee answered with an error - into one.
func replyError(v any, err error) error {
	if err != nil {
		return err
	}
	if e, ok := v.(error); ok {
		return e
	}
	return nil
}
