// Package media runs ffprobe and builds the ffmpeg command lines for live
// and VOD jobs.
package media

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/paulgrammer/ergo/nebula/examples/videoplatform/protocol"
)

// IsFile tells a local file from a URL ffmpeg reads over the network.
func IsFile(input string) bool {
	return strings.HasPrefix(input, "/")
}

// Probe runs ffprobe on the input.
func Probe(input string) (protocol.Probed, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-print_format", "json",
		"-show_format", "-show_streams", input).Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok && len(ee.Stderr) > 0 {
			return protocol.Probed{}, fmt.Errorf("ffprobe: %s", strings.TrimSpace(string(ee.Stderr)))
		}
		return protocol.Probed{}, fmt.Errorf("ffprobe: %w", err)
	}
	var r struct {
		Streams []struct {
			CodecType    string `json:"codec_type"`
			CodecName    string `json:"codec_name"`
			Width        int    `json:"width"`
			Height       int    `json:"height"`
			AvgFrameRate string `json:"avg_frame_rate"`
		} `json:"streams"`
		Format struct {
			Duration string `json:"duration"`
		} `json:"format"`
	}
	if err := json.Unmarshal(out, &r); err != nil {
		return protocol.Probed{}, fmt.Errorf("ffprobe output: %w", err)
	}
	var p protocol.Probed
	video := false
	for _, s := range r.Streams {
		switch s.CodecType {
		case "video":
			if video == false {
				video = true
				p.Width, p.Height, p.Codec, p.FPS = s.Width, s.Height, s.CodecName, s.AvgFrameRate
			}
		case "audio":
			p.Audio = true
		}
	}
	if video == false {
		return protocol.Probed{}, fmt.Errorf("input has no video stream")
	}
	p.Duration, _ = strconv.ParseFloat(r.Format.Duration, 64)
	return p, nil
}

// videoFilter splits the input video into one scaled output per rendition:
// [v0], [v1], ...
func videoFilter(rs []protocol.Rendition) string {
	var b strings.Builder
	if len(rs) == 1 {
		return fmt.Sprintf("[0:v:0]scale=-2:%d[v0]", rs[0].Height)
	}
	fmt.Fprintf(&b, "[0:v:0]split=%d", len(rs))
	for i := range rs {
		fmt.Fprintf(&b, "[s%d]", i)
	}
	for i, r := range rs {
		fmt.Fprintf(&b, ";[s%d]scale=-2:%d[v%d]", i, r.Height, i)
	}
	return b.String()
}

// h264 is the encoding of rendition i. A key frame exactly every segment
// duration, whatever the frame rate, so every segment starts on one.
func h264(i int, r protocol.Rendition, segment int, live bool) []string {
	bits, _ := protocol.ParseBitrate(r.Bitrate)
	n := strconv.Itoa(i)
	args := []string{
		"-c:v:" + n, "libx264", "-b:v:" + n, r.Bitrate,
		"-maxrate:v:" + n, r.Bitrate, "-bufsize:v:" + n, strconv.Itoa(2 * bits),
	}
	if i == 0 {
		// Options without a stream index apply to every video stream.
		args = append(args, "-preset", "veryfast", "-pix_fmt", "yuv420p", "-sc_threshold", "0",
			"-force_key_frames", fmt.Sprintf("expr:gte(t,n_forced*%d)", segment))
		if live {
			args = append(args, "-tune", "zerolatency")
		}
	}
	return args
}

var audioAAC = []string{"-c:a", "aac", "-b:a", "128k", "-ac", "2"}

func ffmpegHead() []string {
	// -progress writes key=value blocks to stdout, which reach the actor as
	// MessagePortText.
	return []string{"-hide_banner", "-loglevel", "error", "-nostdin", "-nostats", "-progress", "pipe:1", "-y"}
}

// LiveArgs encodes every rendition (and the audio) into one MPEG-TS stream
// sent over UDP. Shaka Packager picks the streams out by index: video
// renditions first, in order, then audio.
func LiveArgs(job protocol.JobSpec, audio bool, target string) []string {
	args := ffmpegHead()
	if IsFile(job.Input) || strings.HasPrefix(job.Input, "http") {
		// A file isn't a live source: read it in real time.
		args = append(args, "-re")
		if job.Loop {
			args = append(args, "-stream_loop", "-1")
		}
	}
	args = append(args, "-i", job.Input, "-filter_complex", videoFilter(job.Renditions))
	for i := range job.Renditions {
		args = append(args, "-map", fmt.Sprintf("[v%d]", i))
	}
	for i, r := range job.Renditions {
		args = append(args, h264(i, r, job.SegmentDuration, true)...)
	}
	if audio {
		args = append(args, "-map", "0:a:0")
		args = append(args, audioAAC...)
	}
	// 1316 bytes is 7 TS packets; with IP and UDP headers it fits the
	// members' Nebula MTU (1400).
	return append(args, "-f", "mpegts", fmt.Sprintf("udp://%s?pkt_size=1316", target))
}

// VODArgs encodes, as fast as the machine allows, one MP4 per rendition and
// one for the audio: video_<height>.mp4, audio.mp4.
func VODArgs(job protocol.JobSpec, audio bool, dir string) []string {
	args := ffmpegHead()
	args = append(args, "-i", job.Input, "-filter_complex", videoFilter(job.Renditions))
	for i, r := range job.Renditions {
		args = append(args, "-map", fmt.Sprintf("[v%d]", i))
		args = append(args, h264(0, r, job.SegmentDuration, false)...)
		args = append(args, "-an", "-movflags", "+faststart", filepath.Join(dir, VideoFile(r)))
	}
	if audio {
		args = append(args, "-map", "0:a:0", "-vn")
		args = append(args, audioAAC...)
		args = append(args, "-movflags", "+faststart", filepath.Join(dir, "audio.mp4"))
	}
	return args
}

// VideoFile is the name of a rendition's file in a VOD job.
func VideoFile(r protocol.Rendition) string {
	return fmt.Sprintf("video_%d.mp4", r.Height)
}
