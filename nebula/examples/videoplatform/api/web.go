package api

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"strings"

	"github.com/paulgrammer/ergo/nebula/examples/videoplatform/protocol"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// webPool is the api_web process the web handler sends requests to: a pool
// of web workers, so slow requests don't queue behind each other.
type webPool struct {
	act.Pool
}

func (p *webPool) Init(args ...any) (act.PoolOptions, error) {
	return act.PoolOptions{
		PoolSize:      4,
		WorkerFactory: func() gen.ProcessBehavior { return &webWorker{} },
	}, nil
}

// webWorker serves the HTTP API. It holds no state: every request is a call
// to the api process.
//
//	POST   /jobs       submit a job (JobSpec as JSON)
//	GET    /jobs       list jobs, newest first
//	GET    /jobs/{id}  one job
//	DELETE /jobs/{id}  stop a running job; delete a finished one and its output
//	GET    /workers    the transcoders and packagers the api knows
//	GET    /play/{id}  a web player (Shaka Player) for a job, HLS or DASH:
//	                   ?format=hls|dash, ?embed=1 for an iframe
//	GET    /health
type webWorker struct {
	act.WebWorker
	mux *http.ServeMux
}

func (w *webWorker) Init(args ...any) error {
	w.mux = http.NewServeMux()
	w.mux.HandleFunc("POST /jobs", w.create)
	w.mux.HandleFunc("GET /jobs", w.list)
	w.mux.HandleFunc("GET /jobs/{id}", w.get)
	w.mux.HandleFunc("DELETE /jobs/{id}", w.delete)
	w.mux.HandleFunc("GET /workers", w.workers)
	w.mux.HandleFunc("GET /play/{id}", w.play)
	w.mux.HandleFunc("GET /favicon.ico", func(rw http.ResponseWriter, r *http.Request) { rw.WriteHeader(http.StatusNoContent) })
	w.mux.HandleFunc("GET /health", func(rw http.ResponseWriter, r *http.Request) {
		reply(rw, http.StatusOK, map[string]string{"status": "ok", "node": string(w.Node().Name())})
	})
	return nil
}

func (w *webWorker) HandleGet(from gen.PID, rw http.ResponseWriter, r *http.Request) error {
	w.mux.ServeHTTP(rw, r)
	return nil
}

func (w *webWorker) HandlePost(from gen.PID, rw http.ResponseWriter, r *http.Request) error {
	w.mux.ServeHTTP(rw, r)
	return nil
}

func (w *webWorker) HandleDelete(from gen.PID, rw http.ResponseWriter, r *http.Request) error {
	w.mux.ServeHTTP(rw, r)
	return nil
}

func (w *webWorker) create(rw http.ResponseWriter, r *http.Request) {
	var spec protocol.JobSpec
	dec := json.NewDecoder(http.MaxBytesReader(rw, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&spec); err != nil {
		replyHTTPError(rw, http.StatusBadRequest, err)
		return
	}
	if err := normalize(&spec); err != nil {
		replyHTTPError(rw, http.StatusBadRequest, err)
		return
	}
	w.call(rw, http.StatusAccepted, createJob{Spec: spec})
}

func (w *webWorker) list(rw http.ResponseWriter, r *http.Request) {
	w.call(rw, http.StatusOK, listJobs{})
}

func (w *webWorker) get(rw http.ResponseWriter, r *http.Request) {
	w.call(rw, http.StatusOK, getJob{ID: r.PathValue("id")})
}

func (w *webWorker) delete(rw http.ResponseWriter, r *http.Request) {
	w.call(rw, http.StatusOK, deleteJob{ID: r.PathValue("id")})
}

func (w *webWorker) workers(rw http.ResponseWriter, r *http.Request) {
	v, err := w.Call(nameRegistry, listWorkers{})
	if err != nil {
		replyHTTPError(rw, http.StatusServiceUnavailable, err)
		return
	}
	reply(rw, http.StatusOK, v)
}

// The web pages, built into the binary.
//
//go:embed www
var www embed.FS

var playerPage = template.Must(template.ParseFS(www, "www/player.html"))

// play serves the player page. The page itself follows the job, through
// GET /jobs/{id}, until it has something to play.
func (w *webWorker) play(rw http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	v, err := w.Call(nameAPI, getJob{ID: id})
	if err != nil {
		http.Error(rw, err.Error(), http.StatusServiceUnavailable)
		return
	}
	if e, ok := v.(error); ok {
		http.Error(rw, e.Error(), http.StatusNotFound)
		return
	}
	format := r.URL.Query().Get("format")
	if format != "dash" {
		format = "hls"
	}
	embed := r.URL.Query().Get("embed")
	rw.Header().Set("Content-Type", "text/html; charset=utf-8")
	playerPage.Execute(rw, map[string]any{
		"ID":     v.(Job).ID,
		"Format": format,
		"Embed":  embed == "1" || embed == "true",
	})
}

func (w *webWorker) call(rw http.ResponseWriter, status int, request any) {
	v, err := w.Call(nameAPI, request)
	if err != nil {
		replyHTTPError(rw, http.StatusServiceUnavailable, err)
		return
	}
	if e, ok := v.(error); ok {
		code := http.StatusBadRequest
		if errors.Is(e, errNotFound) {
			code = http.StatusNotFound
		}
		replyHTTPError(rw, code, e)
		return
	}
	reply(rw, status, v)
}

func reply(rw http.ResponseWriter, status int, v any) {
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(status)
	enc := json.NewEncoder(rw)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func replyHTTPError(rw http.ResponseWriter, status int, err error) {
	reply(rw, status, map[string]string{"error": err.Error()})
}

// normalize checks a submitted job and fills in the defaults.
func normalize(spec *protocol.JobSpec) error {
	spec.ID = ""
	switch spec.Kind {
	case protocol.KindLive, protocol.KindVOD:
	case "":
		return errors.New(`"type" is required: "live" or "vod"`)
	default:
		return fmt.Errorf(`type %q: want "live" or "vod"`, spec.Kind)
	}
	if err := checkInput(spec.Input, spec.Kind); err != nil {
		return err
	}
	if spec.Loop && spec.Kind != protocol.KindLive {
		return errors.New(`"loop" is for live jobs`)
	}
	if len(spec.Renditions) == 0 {
		spec.Renditions = []protocol.Rendition{{Height: 360, Bitrate: "800k"}}
	}
	if len(spec.Renditions) > 5 {
		return errors.New("at most 5 renditions")
	}
	heights := make(map[int]bool)
	for _, r := range spec.Renditions {
		if r.Height < 144 || r.Height > 2160 || r.Height%2 != 0 {
			return fmt.Errorf("height %d: want an even number from 144 to 2160", r.Height)
		}
		if heights[r.Height] {
			return fmt.Errorf("height %d appears twice", r.Height)
		}
		heights[r.Height] = true
		if _, err := protocol.ParseBitrate(r.Bitrate); err != nil {
			return err
		}
	}
	if spec.SegmentDuration == 0 {
		spec.SegmentDuration = 2
	}
	if spec.SegmentDuration < 1 || spec.SegmentDuration > 10 {
		return errors.New("segment_duration: 1 to 10 seconds")
	}
	if spec.Kind == protocol.KindLive {
		if spec.Window == 0 {
			spec.Window = 60
		}
		if spec.Window < 10 || spec.Window > 3600 {
			return errors.New("window: 10 to 3600 seconds")
		}
	} else if spec.Window != 0 {
		return errors.New(`"window" is for live jobs`)
	}
	return nil
}

// checkInput accepts a file on the transcoder or a URL ffmpeg can read.
func checkInput(input, kind string) error {
	if input == "" {
		return errors.New(`"input" is required`)
	}
	if strings.HasPrefix(input, "/") {
		if strings.Contains(input, "..") {
			return errors.New(`input: ".." not allowed`)
		}
		return nil
	}
	u, err := url.Parse(input)
	if err != nil {
		return fmt.Errorf("input: %w", err)
	}
	schemes := map[string]bool{"http": true, "https": true}
	if kind == protocol.KindLive {
		for _, s := range []string{"rtmp", "rtmps", "rtsp", "srt", "udp"} {
			schemes[s] = true
		}
	}
	if schemes[u.Scheme] == false {
		return fmt.Errorf("input: scheme %q not supported for %s jobs", u.Scheme, kind)
	}
	return nil
}
