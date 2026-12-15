// Package protocol is what the platform's nodes say to each other: the api
// schedules jobs on the workers - transcoders and packagers - and they report
// back. Every node is a Nebula member, so all of it travels inside Nebula.
package protocol

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"ergo.services/ergo/gen"
)

const (
	// The registered names of the workers' processes.
	NameTranscoder gen.Atom = "transcoder"
	NamePackager   gen.Atom = "packager"

	// A worker's role is its Nebula group.
	RoleTranscoder = "transcoder"
	RolePackager   = "packager"

	KindLive = "live"
	KindVOD  = "vod"
)

// Rendition is one output quality.
type Rendition struct {
	Height  int    `json:"height"`
	Bitrate string `json:"bitrate"` // ffmpeg syntax: 800k, 2M
}

// JobSpec is what the api sends to the workers about a job.
type JobSpec struct {
	ID              string      `json:"id"`
	Kind            string      `json:"type"` // live or vod
	Input           string      `json:"input"`
	Loop            bool        `json:"loop,omitempty"` // live: loop a file input forever
	Renditions      []Rendition `json:"renditions"`
	SegmentDuration int         `json:"segment_duration"`
	Window          int         `json:"window,omitempty"` // live: seconds of DVR window
}

// Ping asks a worker how busy it is; it answers with WorkerStatus.
type Ping struct {
	Role string
}

// WorkerStatus is a worker's answer to Ping.
type WorkerStatus struct {
	Role  string
	Jobs  int
	Slots int
}

// Transcode asks a transcoder to run a job. It answers Accepted, then reports
// to Owner: Probed, JobProgress, and for VOD TranscodeDone.
type Transcode struct {
	Job   JobSpec
	Owner gen.PID
}

// Accepted is a worker taking a job: PID is the process running it, which the
// api monitors.
type Accepted struct {
	PID gen.PID
}

// Probed is what ffprobe found in the input.
type Probed struct {
	Job      string  `json:"-"`
	Width    int     `json:"width"`
	Height   int     `json:"height"`
	FPS      string  `json:"fps"`
	Codec    string  `json:"codec"`
	Audio    bool    `json:"audio"`
	Duration float64 `json:"duration,omitempty"` // seconds; 0 for a live input
}

// StartLive tells a live transcode where the packager receives the stream.
type StartLive struct {
	Host string
	Port uint16
}

// JobProgress is pushed by the process running a job, every couple of seconds.
type JobProgress struct {
	Job      string  `json:"-"`
	Role     string  `json:"-"`
	Percent  float64 `json:"percent,omitempty"`
	Frame    string  `json:"frame,omitempty"`
	FPS      string  `json:"fps,omitempty"`
	Speed    string  `json:"speed,omitempty"`
	Bitrate  string  `json:"bitrate,omitempty"`
	OutTime  string  `json:"out_time,omitempty"`
	Segments int     `json:"segments,omitempty"`
	Restarts int     `json:"restarts"`
}

// Source is one file a VOD transcode produced, served over Nebula.
type Source struct {
	URL    string
	Stream string // video or audio
	Height int
}

// TranscodeDone ends the transcoding stage of a VOD job.
type TranscodeDone struct {
	Job     string
	Sources []Source
}

// OpenLive asks a packager to package a live stream. It answers LiveReady.
type OpenLive struct {
	Job   JobSpec
	Audio bool
	Owner gen.PID
}

// LiveReady tells the api where the transcoder must send the stream: the
// packager's Nebula address.
type LiveReady struct {
	PID      gen.PID
	Host     string
	Port     uint16
	Manifest string
	Playlist string
}

// PackageVOD asks a packager to fetch a VOD job's sources and package them.
// It answers Accepted, and reports PackageDone to Owner.
type PackageVOD struct {
	Job     JobSpec
	Sources []Source
	Owner   gen.PID
}

// PackageDone ends a VOD job.
type PackageDone struct {
	Job      string
	Manifest string
	Playlist string
}

// Cleanup tells a worker it can drop a job's files: the transcoder its
// intermediate files, the packager the packaged output.
type Cleanup struct {
	Job string
}

// Types are the types to register with the network (EDF).
func Types() []any {
	// Nested types first: EDF must know them before the types holding them.
	return []any{
		Rendition{}, JobSpec{}, Source{},
		Ping{}, WorkerStatus{}, Transcode{}, Accepted{}, Probed{}, StartLive{},
		JobProgress{}, TranscodeDone{}, OpenLive{}, LiveReady{}, PackageVOD{},
		PackageDone{}, Cleanup{},
	}
}

var jobIDRE = regexp.MustCompile(`^[a-z0-9-]{1,40}$`)

// ValidJobID guards the paths built from job ids, which come over the network.
func ValidJobID(id string) bool {
	return jobIDRE.MatchString(id)
}

var bitrateRE = regexp.MustCompile(`^([0-9]+)([kKmM]?)$`)

// ParseBitrate parses ffmpeg's bitrate syntax (800k, 2M, 500000).
func ParseBitrate(s string) (int, error) {
	m := bitrateRE.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("bitrate %q: want a number with an optional k or M suffix", s)
	}
	n, _ := strconv.Atoi(m[1])
	switch strings.ToLower(m[2]) {
	case "k":
		n *= 1000
	case "m":
		n *= 1000000
	}
	if n < 50000 || n > 50000000 {
		return 0, fmt.Errorf("bitrate %q: out of range (50k to 50M)", s)
	}
	return n, nil
}
