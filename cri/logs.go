package cri

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

// A CRI log file has a line per write, or per part of a long write:
//
//	2024-05-01T10:00:00.123456789Z stdout F hello
//	2024-05-01T10:00:00.223456789Z stderr P a long line, the first part
//	2024-05-01T10:00:00.223456790Z stderr F and the rest
//
// P marks a partial line, continued in the next one of the same stream; F
// a full one, which ended with a newline.

// logEntry is a line of a CRI log file.
type logEntry struct {
	time    time.Time
	stream  string
	partial bool
	text    string
}

// parseLogLine parses a line of a CRI log file, without its newline.
func parseLogLine(line string) (logEntry, bool) {
	ts, rest, ok := strings.Cut(line, " ")
	if ok == false {
		return logEntry{}, false
	}
	stream, rest, ok := strings.Cut(rest, " ")
	if ok == false || (stream != "stdout" && stream != "stderr") {
		return logEntry{}, false
	}
	// The tag is P or F, maybe followed by more tags after a ':'.
	tag, text, ok := strings.Cut(rest, " ")
	if ok == false {
		tag, text = rest, ""
	}
	tag, _, _ = strings.Cut(tag, ":")
	if tag != "P" && tag != "F" {
		return logEntry{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return logEntry{}, false
	}
	return logEntry{time: t, stream: stream, partial: tag == "P", text: text}, true
}

// maxLogLine bounds a line of a log file: runtimes split longer writes into
// partial lines of 16 KiB.
const maxLogLine = 1 << 20

// readLog reads a CRI log file, joining partial lines, and returns its last
// tail lines (all if tail <= 0).
func readLog(path string, tail int) ([]LogLine, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close() //nolint:errcheck // read only
	s := bufio.NewScanner(f)
	s.Buffer(make([]byte, 64<<10), maxLogLine)
	var out []LogLine
	// The partial line of each stream so far.
	pending := map[string]*LogLine{}
	for s.Scan() {
		e, ok := parseLogLine(s.Text())
		if ok == false {
			continue
		}
		line := pending[e.stream]
		if line == nil {
			line = &LogLine{Time: e.time, Stream: e.stream}
		}
		line.Text += e.text
		if e.partial {
			pending[e.stream] = line
			continue
		}
		delete(pending, e.stream)
		out = append(out, *line)
		if tail > 0 && len(out) > 2*tail {
			out = append(out[:0], out[len(out)-tail:]...)
		}
	}
	if err := s.Err(); err != nil {
		return nil, err
	}
	// A partial line at the end: the container is writing it, or it never
	// ended its last line.
	for _, stream := range []string{"stdout", "stderr"} {
		if line := pending[stream]; line != nil {
			out = append(out, *line)
		}
	}
	if tail > 0 && len(out) > tail {
		out = out[len(out)-tail:]
	}
	return out, nil
}

// followInterval is how often a followed log is read again, and its
// container checked, once it is read to its end.
const followInterval = 100 * time.Millisecond

// follow follows a container's log file, from its start, until the
// container exits and the file is read.
func (c caller) follow(id, path string) *Stream {
	s := newStream(StreamOptions{})
	go func() {
		code, err := c.followLog(s, id, path)
		s.finish(code, err)
	}()
	return s
}

func (c caller) followLog(s *Stream, id, path string) (int, error) {
	// exited tells whether the container exited, and how.
	exited := func() (bool, int, error) {
		ctx, cancel := c.ctx()
		defer cancel()
		st, err := c.client.runtime.ContainerStatus(ctx, &runtimeapi.ContainerStatusRequest{ContainerId: id})
		switch {
		case notFound(err):
			return true, -1, fmt.Errorf("%w: the container is gone", ErrNotFound)
		case err != nil:
			return false, 0, nil
		case st.GetStatus().GetState() == runtimeapi.ContainerState_CONTAINER_EXITED:
			return true, int(st.GetStatus().GetExitCode()), nil
		}
		return false, 0, nil
	}
	var f *os.File
	for f == nil {
		var err error
		f, err = os.Open(path)
		switch {
		case err == nil:
		case errors.Is(err, os.ErrNotExist):
			// The runtime makes the file once the container starts. A
			// container seen exited may have made it, written and exited
			// since the last look: look again before giving up on it.
			if done, code, exitErr := exited(); done {
				var openErr error
				if f, openErr = os.Open(path); openErr == nil {
					break
				}
				if errors.Is(openErr, os.ErrNotExist) == false {
					return -1, openErr
				}
				return code, exitErr
			}
			select {
			case <-s.ctx.Done():
				return -1, ErrClosed
			case <-time.After(followInterval):
			}
		default:
			return -1, err
		}
	}
	defer f.Close() //nolint:errcheck // read only

	r := bufio.NewReaderSize(f, 64<<10)
	var partial strings.Builder
	finished, code := false, 0
	var exitErr error
	for {
		chunk, err := r.ReadString('\n')
		partial.WriteString(chunk)
		if err == nil {
			line := strings.TrimSuffix(partial.String(), "\n")
			partial.Reset()
			e, ok := parseLogLine(line)
			if ok == false {
				continue
			}
			w := s.stdoutW
			if e.stream == "stderr" && s.stderrW != nil {
				w = s.stderrW
			}
			text := e.text
			if e.partial == false {
				text += "\n"
			}
			if _, err := io.WriteString(w, text); err != nil {
				return -1, ErrClosed
			}
			continue
		}
		if err != io.EOF {
			return -1, err
		}
		// At the end of what is written so far. After the container is seen
		// exited, one more read takes what it wrote last.
		if finished {
			return code, exitErr
		}
		var done bool
		if done, code, exitErr = exited(); done {
			finished = true
			continue
		}
		select {
		case <-s.ctx.Done():
			return -1, ErrClosed
		case <-time.After(followInterval):
		}
	}
}
