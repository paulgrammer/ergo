// Package packager is the packaging worker: Shaka Packager, run as an Ergo
// port, one process per job, and the web server that publishes its output.
package packager

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/paulgrammer/ergo/nebula/examples/videoplatform/protocol"

	"ergo.services/ergo/act"
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
	"ergo.services/ergo/meta"

	"github.com/paulgrammer/ergo/nebula"
)

// CreateApp creates the packager application: the packaging worker.
func CreateApp(out string, httpPort uint16, publicURL string, slots int, udp PortRange) gen.ApplicationBehavior {
	return &packagerApp{out: out, httpPort: httpPort, publicURL: publicURL, slots: slots, udp: udp}
}

type packagerApp struct {
	app.Application
	out       string
	httpPort  uint16
	publicURL string
	slots     int
	udp       PortRange
}

func (a *packagerApp) Load(args ...any) (gen.ApplicationSpec, error) {
	return gen.ApplicationSpec{
		Name:    "packager_app",
		Network: gen.ApplicationNetwork{RegisterTypes: protocol.Types()},
		Group: []gen.ApplicationMemberSpec{{
			Name:    protocol.NamePackager,
			Factory: func() gen.ProcessBehavior { return &packager{} },
			Args:    []any{a.out, a.httpPort, a.publicURL, a.slots, a.udp},
		}},
	}, nil
}

// packager is the packaging worker. Each job runs in its own process: a
// live job runs Shaka Packager on a UDP stream, a VOD job fetches the
// transcoder's files and packages them. A web server publishes the output.
type packager struct {
	act.Actor

	out       string
	publicURL string
	slots     int
	udp       PortRange
	jobs      map[gen.PID]string
	ports     map[gen.PID]uint16 // the UDP port of each live stream
}

func (p *packager) Init(args ...any) error {
	p.out = args[0].(string)
	httpPort := args[1].(uint16)
	p.publicURL = strings.TrimRight(args[2].(string), "/")
	p.slots = args[3].(int)
	p.udp = args[4].(PortRange)
	p.jobs = make(map[gen.PID]string)
	p.ports = make(map[gen.PID]uint16)

	if err := os.MkdirAll(p.out, 0o755); err != nil {
		return err
	}
	server, err := meta.CreateWebServer(meta.WebServerOptions{
		Host:    "0.0.0.0",
		Port:    httpPort,
		Handler: playback(p.out),
	})
	if err != nil {
		return err
	}
	if _, err := p.SpawnMeta(server, gen.MetaOptions{}); err != nil {
		return err
	}
	p.Log().Info("packager ready: %d slots, live streams on UDP %s, serving %s on :%d as %s",
		p.slots, p.udp, p.out, httpPort, p.publicURL)
	return nil
}

func (p *packager) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	switch r := request.(type) {
	case protocol.OpenLive:
		if err := p.admit(r.Job.ID); err != nil {
			return err, nil
		}
		info, err := nebula.GetInfo(p)
		if err != nil || info.State != nebula.StateUp || len(info.Addrs) == 0 {
			return errors.New("nebula is not up yet"), nil
		}
		// The stream is received on the Nebula address only: it never reaches
		// the underlay.
		host, _, _ := strings.Cut(info.Addrs[0], "/")
		ip, err := netip.ParseAddr(host)
		if err != nil {
			return err, nil
		}
		// Shaka binds the port itself. Ports of running streams are reserved:
		// one may be unbound for a moment, while its Shaka starts or restarts.
		reserved := make(map[uint16]bool)
		for _, port := range p.ports {
			reserved[port] = true
		}
		port, err := findUDPPort(p.udp, reserved, bindUDP(ip))
		if err != nil {
			return fmt.Errorf("live stream port: %w", err), nil
		}
		dir := filepath.Join(p.out, r.Job.ID)
		pid, err := p.Spawn(func() gen.ProcessBehavior { return &liveJob{} }, gen.ProcessOptions{},
			r, dir, host, port)
		if err != nil {
			return err, nil
		}
		p.track(pid, r.Job, r.Owner)
		p.ports[pid] = port
		return protocol.LiveReady{
			PID: pid, Host: host, Port: port,
			Manifest: p.url(r.Job.ID, "manifest.mpd"), Playlist: p.url(r.Job.ID, "master.m3u8"),
		}, nil

	case protocol.PackageVOD:
		if err := p.admit(r.Job.ID); err != nil {
			return err, nil
		}
		dir := filepath.Join(p.out, r.Job.ID)
		pid, err := p.Spawn(func() gen.ProcessBehavior { return &vodJob{} }, gen.ProcessOptions{},
			r, dir, p.url(r.Job.ID, "manifest.mpd"), p.url(r.Job.ID, "master.m3u8"))
		if err != nil {
			return err, nil
		}
		p.track(pid, r.Job, r.Owner)
		return protocol.Accepted{PID: pid}, nil
	}
	return fmt.Errorf("unknown request %T", request), nil
}

func (p *packager) admit(job string) error {
	if protocol.ValidJobID(job) == false {
		return fmt.Errorf("bad job id %q", job)
	}
	if len(p.jobs) >= p.slots {
		return fmt.Errorf("packager %s is busy (%d/%d)", p.Node().Name(), len(p.jobs), p.slots)
	}
	return nil
}

func (p *packager) track(pid gen.PID, job protocol.JobSpec, owner gen.PID) {
	p.MonitorPID(pid)
	p.jobs[pid] = job.ID
	p.Log().Info("job %s (%s) from %s", job.ID, job.Kind, owner.Node)
}

func (p *packager) url(job, file string) string {
	return p.publicURL + "/" + job + "/" + file
}

func (p *packager) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case protocol.Ping:
		p.Send(from, protocol.WorkerStatus{Role: protocol.RolePackager, Jobs: len(p.jobs), Slots: p.slots})

	case protocol.Cleanup:
		for _, job := range p.jobs {
			if job == m.Job {
				return nil // still running
			}
		}
		if protocol.ValidJobID(m.Job) {
			os.RemoveAll(filepath.Join(p.out, m.Job))
			p.Log().Info("job %s: output removed", m.Job)
		}

	case gen.MessageDownPID:
		if job, ok := p.jobs[m.PID]; ok {
			delete(p.jobs, m.PID)
			delete(p.ports, m.PID)
			p.Log().Info("job %s ended: %s", job, m.Reason)
		}
	}
	return nil
}

// shaka runs Shaka Packager as an Ergo port of the calling process.
func shaka(process gen.Process, args []string) (gen.Alias, error) {
	port, err := meta.CreatePort(meta.PortOptions{Cmd: "packager", Args: args, Tag: "shaka"})
	if err != nil {
		return gen.Alias{}, fmt.Errorf("shaka port: %w", err)
	}
	return process.SpawnMeta(port, gen.MetaOptions{})
}

// shakaError keeps what Shaka logs on stderr that isn't routine.
func shakaError(process gen.Process, job string, line string, last *[]string) {
	if strings.Contains(line, "ERROR") || strings.Contains(line, "WARNING") {
		process.Log().Warning("job %s: shaka: %s", job, line)
		*last = append(*last, line)
		if len(*last) > 5 {
			*last = (*last)[1:]
		}
	}
}

// liveJob packages a live stream: Shaka reads MPEG-TS on a UDP port of the
// packager's Nebula address, where the transcoder sends it, and writes live
// HLS and DASH with a DVR window. If Shaka exits it is started again at once.
// Segments are named by their media time, so a new Shaka never overwrites
// the segments players are fetching.
type liveJob struct {
	act.Actor

	job      protocol.JobSpec
	audio    bool
	owner    gen.PID
	dir      string
	host     string
	port     uint16
	shaka    gen.Alias
	running  bool
	restarts []time.Time // recent restarts
	total    int
	stderr   []string
}

const (
	restartWindow = 5 * time.Minute
	maxRestarts   = 5
)

type messageReport struct{}

func (l *liveJob) Init(args ...any) error {
	r := args[0].(protocol.OpenLive)
	l.job, l.audio, l.owner = r.Job, r.Audio, r.Owner
	l.dir = args[1].(string)
	l.host = args[2].(string)
	l.port = args[3].(uint16)
	if err := l.MonitorPID(l.owner); err != nil {
		return err
	}
	os.RemoveAll(l.dir) // a stream starts afresh
	if err := os.MkdirAll(l.dir, 0o755); err != nil {
		return err
	}
	if err := l.start(); err != nil {
		return err
	}
	l.SendAfter(l.PID(), messageReport{}, 2*time.Second)
	return nil
}

func (l *liveJob) start() error {
	in := fmt.Sprintf("in=udp://%s:%d", l.host, l.port)
	var args []string
	for i, r := range l.job.Renditions {
		// ffmpeg muxes the video renditions first, in order: stream i.
		name := fmt.Sprintf("video_%d", r.Height)
		args = append(args, fmt.Sprintf("%s,stream=%d,init_segment=%s/init.mp4,"+
			"segment_template=%s/$Time$.m4s,playlist_name=%s.m3u8",
			in, i, filepath.Join(l.dir, name), filepath.Join(l.dir, name), name))
	}
	if l.audio {
		args = append(args, fmt.Sprintf("%s,stream=audio,init_segment=%s/init.mp4,"+
			"segment_template=%s/$Time$.m4s,playlist_name=audio.m3u8,hls_group_id=audio,hls_name=audio",
			in, filepath.Join(l.dir, "audio"), filepath.Join(l.dir, "audio")))
	}
	args = append(args,
		"--segment_duration", strconv.Itoa(l.job.SegmentDuration),
		"--mpd_output", filepath.Join(l.dir, "manifest.mpd"),
		"--hls_master_playlist_output", filepath.Join(l.dir, "master.m3u8"),
		"--hls_playlist_type", "LIVE",
		"--time_shift_buffer_depth", strconv.Itoa(l.job.Window),
		"--preserved_segments_outside_live_window", "10",
	)
	id, err := shaka(l, args)
	if err != nil {
		return err
	}
	l.shaka = id
	l.stderr = nil
	return nil
}

func (l *liveJob) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case meta.MessagePortStart:
		l.running = true
		l.Log().Info("job %s: shaka listening on udp://%s:%d", l.job.ID, l.host, l.port)

	case meta.MessagePortError:
		shakaError(l, l.job.ID, m.Error.Error(), &l.stderr)

	case meta.MessagePortTerminate:
		l.running = false
		now := time.Now()
		recent := l.restarts[:0]
		for _, t := range l.restarts {
			if now.Sub(t) < restartWindow {
				recent = append(recent, t)
			}
		}
		l.restarts = append(recent, now)
		l.total++
		if len(l.restarts) > maxRestarts {
			return fmt.Errorf("shaka failed %d times in %s: %s", len(l.restarts), restartWindow, strings.Join(l.stderr, "; "))
		}
		l.Log().Warning("job %s: shaka exited, starting it again (%d in %s)", l.job.ID, len(l.restarts), restartWindow)
		return l.start()

	case messageReport:
		segments, _ := filepath.Glob(filepath.Join(l.dir, fmt.Sprintf("video_%d", l.job.Renditions[0].Height), "*.m4s"))
		l.Send(l.owner, protocol.JobProgress{Job: l.job.ID, Role: protocol.RolePackager, Segments: len(segments), Restarts: l.total})
		l.SendAfter(l.PID(), messageReport{}, 2*time.Second)

	case gen.MessageDownPID:
		l.Log().Warning("job %s: owner %s gone (%s), stopping", l.job.ID, m.PID, m.Reason)
		return gen.TerminateReasonNormal
	}
	return nil
}

func (l *liveJob) Terminate(reason error) {
	if l.running {
		l.SendExitMeta(l.shaka, gen.TerminateReasonShutdown)
	}
}

type messageFetched struct {
	files []string // local paths, in the order of the sources
	err   error
}
type messageFetchProgress struct {
	done int
}

// vodJob packages a VOD job: it fetches the renditions from the transcoder's
// web server - over Nebula - then Shaka packages them into on-demand DASH and
// HLS, and it reports PackageDone.
type vodJob struct {
	act.Actor

	job      protocol.JobSpec
	sources  []protocol.Source
	owner    gen.PID
	dir      string
	manifest string
	playlist string
	fetched  int
	shaka    gen.Alias
	running  bool
	stderr   []string
	cancel   context.CancelFunc
}

func (v *vodJob) Init(args ...any) error {
	r := args[0].(protocol.PackageVOD)
	v.job, v.sources, v.owner = r.Job, r.Sources, r.Owner
	v.dir = args[1].(string)
	v.manifest = args[2].(string)
	v.playlist = args[3].(string)
	if err := v.MonitorPID(v.owner); err != nil {
		return err
	}
	os.RemoveAll(v.dir)
	src := filepath.Join(v.dir, "src")
	if err := os.MkdirAll(src, 0o755); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	v.cancel = cancel
	node, pid, sources := v.Node(), v.PID(), v.sources
	go func() {
		var files []string
		for i, s := range sources {
			file := filepath.Join(src, fmt.Sprintf("%d_%s", i, filepath.Base(s.URL)))
			if err := download(ctx, s.URL, file); err != nil {
				node.Send(pid, messageFetched{err: err})
				return
			}
			files = append(files, file)
			node.Send(pid, messageFetchProgress{done: i + 1})
		}
		node.Send(pid, messageFetched{files: files})
	}()
	return nil
}

func download(ctx context.Context, url, file string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("fetch %s: %w", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("fetch %s: %s", url, resp.Status)
	}
	f, err := os.Create(file)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, resp.Body); err != nil {
		f.Close()
		return fmt.Errorf("fetch %s: %w", url, err)
	}
	return f.Close()
}

func (v *vodJob) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageFetchProgress:
		v.fetched = m.done
		v.Send(v.owner, protocol.JobProgress{Job: v.job.ID, Role: protocol.RolePackager,
			Percent: float64(int(float64(m.done)/float64(len(v.sources))*1000)) / 10})

	case messageFetched:
		if m.err != nil {
			return m.err
		}
		v.Log().Info("job %s: fetched %d files over nebula, packaging", v.job.ID, len(m.files))
		return v.start(m.files)

	case meta.MessagePortStart:
		v.running = true

	case meta.MessagePortError:
		shakaError(v, v.job.ID, m.Error.Error(), &v.stderr)

	case meta.MessagePortTerminate:
		v.running = false
		// The port doesn't give the exit code: the manifests tell.
		for _, f := range []string{"manifest.mpd", "master.m3u8"} {
			if _, err := os.Stat(filepath.Join(v.dir, f)); err != nil {
				return fmt.Errorf("shaka failed: %s", strings.Join(v.stderr, "; "))
			}
		}
		os.RemoveAll(filepath.Join(v.dir, "src"))
		v.Send(v.owner, protocol.JobProgress{Job: v.job.ID, Role: protocol.RolePackager, Percent: 100})
		v.Send(v.owner, protocol.PackageDone{Job: v.job.ID, Manifest: v.manifest, Playlist: v.playlist})
		v.Log().Info("job %s: packaged", v.job.ID)
		return gen.TerminateReasonNormal

	case gen.MessageDownPID:
		v.Log().Warning("job %s: owner %s gone (%s), stopping", v.job.ID, m.PID, m.Reason)
		return gen.TerminateReasonNormal
	}
	return nil
}

// start packages the fetched files into VOD HLS and a static DASH manifest,
// with each stream cut into segment files: an init segment and numbered media
// segments. Every player reads that, unlike single files indexed by byte
// ranges (DASH SegmentBase), which ffmpeg-based players can't.
func (v *vodJob) start(files []string) error {
	var args []string
	for i, s := range v.sources {
		name := fmt.Sprintf("video_%d", s.Height)
		extra := ""
		if s.Stream == "audio" {
			name, extra = "audio", ",hls_group_id=audio,hls_name=audio"
		}
		dir := filepath.Join(v.dir, name)
		args = append(args, fmt.Sprintf("in=%s,stream=%s,init_segment=%s/init.mp4,"+
			"segment_template=%s/$Number$.m4s,playlist_name=%s.m3u8%s",
			files[i], s.Stream, dir, dir, name, extra))
	}
	args = append(args,
		"--segment_duration", strconv.Itoa(v.job.SegmentDuration),
		"--mpd_output", filepath.Join(v.dir, "manifest.mpd"),
		"--hls_master_playlist_output", filepath.Join(v.dir, "master.m3u8"),
		// With segment templates Shaka writes a live (dynamic) MPD unless
		// told otherwise; players would keep polling it for more segments.
		"--generate_static_live_mpd",
	)
	id, err := shaka(v, args)
	if err != nil {
		return err
	}
	v.shaka = id
	return nil
}

func (v *vodJob) Terminate(reason error) {
	v.cancel()
	if v.running {
		v.SendExitMeta(v.shaka, gen.TerminateReasonShutdown)
	}
}
