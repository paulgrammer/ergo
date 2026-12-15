// Package transcoder is the transcoding worker: ffprobe and ffmpeg, run as
// Ergo ports, one process per job.
package transcoder

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/paulgrammer/ergo/nebula/examples/videoplatform/media"
	"github.com/paulgrammer/ergo/nebula/examples/videoplatform/protocol"

	"ergo.services/ergo/act"
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
	"ergo.services/ergo/meta"

	"github.com/paulgrammer/ergo/nebula"
)

// CreateApp creates the transcoder application: the transcoding worker.
func CreateApp(work string, httpPort uint16, slots int) gen.ApplicationBehavior {
	return &transcoderApp{work: work, httpPort: httpPort, slots: slots}
}

type transcoderApp struct {
	app.Application
	work     string
	httpPort uint16
	slots    int
}

func (a *transcoderApp) Load(args ...any) (gen.ApplicationSpec, error) {
	return gen.ApplicationSpec{
		Name:    "transcoder_app",
		Network: gen.ApplicationNetwork{RegisterTypes: protocol.Types()},
		Group: []gen.ApplicationMemberSpec{{
			Name:    protocol.NameTranscoder,
			Factory: func() gen.ProcessBehavior { return &transcoder{} },
			Args:    []any{a.work, a.httpPort, a.slots},
		}},
	}, nil
}

// transcoder is the transcoding worker. It takes jobs from the api, up to
// its slots, and runs each in its own process (transcode). A web server on
// the work directory lets packagers fetch VOD output over Nebula.
type transcoder struct {
	act.Actor

	work     string
	httpPort uint16
	slots    int
	jobs     map[gen.PID]string
}

func (t *transcoder) Init(args ...any) error {
	t.work = args[0].(string)
	t.httpPort = args[1].(uint16)
	t.slots = args[2].(int)
	t.jobs = make(map[gen.PID]string)

	if err := os.MkdirAll(t.work, 0o755); err != nil {
		return err
	}
	// Reachable only inside Nebula: the underlay doesn't route to this host.
	server, err := meta.CreateWebServer(meta.WebServerOptions{
		Host:    "0.0.0.0",
		Port:    t.httpPort,
		Handler: http.FileServer(http.Dir(t.work)),
	})
	if err != nil {
		return err
	}
	if _, err := t.SpawnMeta(server, gen.MetaOptions{}); err != nil {
		return err
	}
	t.Log().Info("transcoder ready: %d slots, serving %s on :%d", t.slots, t.work, t.httpPort)
	return nil
}

func (t *transcoder) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	switch r := request.(type) {
	case protocol.Transcode:
		if protocol.ValidJobID(r.Job.ID) == false {
			return fmt.Errorf("bad job id %q", r.Job.ID), nil
		}
		if len(t.jobs) >= t.slots {
			return fmt.Errorf("transcoder %s is busy (%d/%d)", t.Node().Name(), len(t.jobs), t.slots), nil
		}
		pid, err := t.Spawn(func() gen.ProcessBehavior { return &transcode{} }, gen.ProcessOptions{},
			r, filepath.Join(t.work, r.Job.ID), t.httpPort)
		if err != nil {
			return err, nil
		}
		t.MonitorPID(pid)
		t.jobs[pid] = r.Job.ID
		t.Log().Info("job %s (%s) from %s: %s", r.Job.ID, r.Job.Kind, r.Owner.Node, r.Job.Input)
		return protocol.Accepted{PID: pid}, nil
	}
	return fmt.Errorf("unknown request %T", request), nil
}

func (t *transcoder) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case protocol.Ping:
		t.Send(from, protocol.WorkerStatus{Role: protocol.RoleTranscoder, Jobs: len(t.jobs), Slots: t.slots})

	case protocol.Cleanup:
		if protocol.ValidJobID(m.Job) {
			os.RemoveAll(filepath.Join(t.work, m.Job))
		}

	case gen.MessageDownPID:
		if job, ok := t.jobs[m.PID]; ok {
			delete(t.jobs, m.PID)
			t.Log().Info("job %s ended: %s", job, m.Reason)
		}
	}
	return nil
}

type messageProbed struct {
	probe protocol.Probed
	err   error
}
type messageRestart struct{}
type messageReport struct{}

const maxRestarts = 5

// transcode runs one job: ffprobe, then ffmpeg as an Ergo port. It reports
// to the api (its owner), and stops when the owner goes away.
//
//	live: waits for StartLive, then streams MPEG-TS over UDP to the packager.
//	      ffmpeg is restarted if it exits, up to maxRestarts times.
//	vod:  encodes the renditions to files at full speed, then reports
//	      TranscodeDone with their URLs and ends.
type transcode struct {
	act.Actor

	job      protocol.JobSpec
	owner    gen.PID
	dir      string
	httpPort uint16
	probe    protocol.Probed
	target   string
	ffmpeg   gen.Alias
	running  bool
	ended    bool // ffmpeg wrote progress=end: it reached the end of the input
	restarts int
	progress map[string]string
	stderr   []string
}

func (t *transcode) Init(args ...any) error {
	r := args[0].(protocol.Transcode)
	t.job, t.owner = r.Job, r.Owner
	t.dir = args[1].(string)
	t.httpPort = args[2].(uint16)
	t.progress = make(map[string]string)

	if err := t.MonitorPID(t.owner); err != nil {
		return err
	}
	// ffprobe may take a while on a network input: not in the actor.
	node, pid, input := t.Node(), t.PID(), t.job.Input
	go func() {
		p, err := media.Probe(input)
		node.Send(pid, messageProbed{probe: p, err: err})
	}()
	t.SendAfter(t.PID(), messageReport{}, 2*time.Second)
	return nil
}

func (t *transcode) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageProbed:
		if m.err != nil {
			return m.err
		}
		t.probe = m.probe
		t.probe.Job = t.job.ID
		t.Send(t.owner, t.probe)
		if t.job.Kind == protocol.KindVOD {
			if err := os.MkdirAll(t.dir, 0o755); err != nil {
				return err
			}
			return t.start()
		}
		// live: the api opens the stream on a packager, then sends StartLive.

	case protocol.StartLive:
		t.target = fmt.Sprintf("%s:%d", m.Host, m.Port)
		return t.start()

	case messageRestart:
		return t.start()

	case messageReport:
		if t.running {
			t.report()
		}
		t.SendAfter(t.PID(), messageReport{}, 2*time.Second)

	case meta.MessagePortStart:
		t.running = true
		if t.job.Kind == protocol.KindLive {
			t.Log().Info("job %s: ffmpeg streaming to udp://%s", t.job.ID, t.target)
		} else {
			t.Log().Info("job %s: ffmpeg encoding %d renditions", t.job.ID, len(t.job.Renditions))
		}

	case meta.MessagePortText:
		key, value, ok := strings.Cut(m.Text, "=")
		if ok == false {
			return nil
		}
		t.progress[key] = value
		if key == "progress" && value == "end" {
			t.ended = true
		}

	case meta.MessagePortError:
		t.Log().Warning("job %s: ffmpeg: %s", t.job.ID, m.Error)
		t.stderr = append(t.stderr, m.Error.Error())
		if len(t.stderr) > 5 {
			t.stderr = t.stderr[1:]
		}

	case meta.MessagePortTerminate:
		t.running = false
		return t.exited()

	case gen.MessageDownPID:
		// The api went away: nobody to report to.
		t.Log().Warning("job %s: owner %s gone (%s), stopping", t.job.ID, m.PID, m.Reason)
		return gen.TerminateReasonNormal
	}
	return nil
}

func (t *transcode) start() error {
	var args []string
	if t.job.Kind == protocol.KindLive {
		args = media.LiveArgs(t.job, t.probe.Audio, t.target)
	} else {
		args = media.VODArgs(t.job, t.probe.Audio, t.dir)
	}
	port, err := meta.CreatePort(meta.PortOptions{Cmd: "ffmpeg", Args: args, Tag: "ffmpeg"})
	if err != nil {
		return err
	}
	id, err := t.SpawnMeta(port, gen.MetaOptions{})
	if err != nil {
		return err
	}
	t.ffmpeg = id
	t.ended = false
	t.stderr = nil
	return nil
}

// exited handles ffmpeg's exit. The port doesn't give the exit code: ffmpeg
// reaching the end of the input is told by its final progress=end.
func (t *transcode) exited() error {
	failure := fmt.Errorf("ffmpeg failed: %s", strings.Join(t.stderr, "; "))
	if t.job.Kind == protocol.KindVOD {
		if t.ended == false {
			return failure
		}
		t.report()
		done := protocol.TranscodeDone{Job: t.job.ID}
		base, err := t.baseURL()
		if err != nil {
			return err
		}
		for _, r := range t.job.Renditions {
			done.Sources = append(done.Sources, protocol.Source{URL: base + media.VideoFile(r), Stream: "video", Height: r.Height})
		}
		if t.probe.Audio {
			done.Sources = append(done.Sources, protocol.Source{URL: base + "audio.mp4", Stream: "audio"})
		}
		t.Log().Info("job %s: encoded", t.job.ID)
		t.Send(t.owner, done)
		return gen.TerminateReasonNormal
	}

	if t.ended && t.job.Loop == false {
		// A live source that ended: the job is over.
		t.report()
		return gen.TerminateReasonNormal
	}
	t.restarts++
	if t.restarts > maxRestarts {
		return failure
	}
	t.Log().Warning("job %s: ffmpeg exited (%d/%d), starting it again in 2s", t.job.ID, t.restarts, maxRestarts)
	t.SendAfter(t.PID(), messageRestart{}, 2*time.Second)
	return nil
}

// baseURL is where packagers fetch this job's files: the web server on this
// node's Nebula address.
func (t *transcode) baseURL() (string, error) {
	info, err := nebula.GetInfo(t)
	if err != nil || len(info.Addrs) == 0 {
		return "", errors.New("nebula is not up")
	}
	host, _, _ := strings.Cut(info.Addrs[0], "/")
	return fmt.Sprintf("http://%s:%d/%s/", host, t.httpPort, t.job.ID), nil
}

func (t *transcode) report() {
	p := protocol.JobProgress{
		Job: t.job.ID, Role: protocol.RoleTranscoder,
		Frame: t.progress["frame"], FPS: t.progress["fps"], Speed: strings.TrimSpace(t.progress["speed"]),
		Bitrate: strings.TrimSpace(t.progress["bitrate"]), OutTime: t.progress["out_time"], Restarts: t.restarts,
	}
	if t.job.Kind == protocol.KindVOD && t.probe.Duration > 0 {
		us, _ := strconv.ParseFloat(t.progress["out_time_us"], 64)
		p.Percent = min(100, float64(int(us/(t.probe.Duration*1e4)*10))/10)
		if t.ended {
			p.Percent = 100
		}
	}
	t.Send(t.owner, p)
}

func (t *transcode) Terminate(reason error) {
	if t.running {
		t.SendExitMeta(t.ffmpeg, gen.TerminateReasonShutdown)
	}
}
