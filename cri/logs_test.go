package cri

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParseLogLine(t *testing.T) {
	for line, want := range map[string]logEntry{
		"2024-05-01T10:00:00.123456789Z stdout F hello world": {stream: "stdout", text: "hello world"},
		"2024-05-01T10:00:00Z stderr P part ":                 {stream: "stderr", partial: true, text: "part "},
		"2024-05-01T10:00:00Z stdout F ":                      {stream: "stdout"},
		"2024-05-01T10:00:00Z stdout F":                       {stream: "stdout"},
		"2024-05-01T10:00:00Z stdout F:x  two spaces":         {stream: "stdout", text: " two spaces"},
	} {
		got, ok := parseLogLine(line)
		if ok == false || got.stream != want.stream || got.partial != want.partial || got.text != want.text || got.time.IsZero() {
			t.Errorf("%q: %+v %v", line, got, ok)
		}
	}
	for _, line := range []string{"", "garbage", "2024-05-01T10:00:00Z stdin F x", "2024-05-01T10:00:00Z stdout X x", "yesterday stdout F x"} {
		if _, ok := parseLogLine(line); ok {
			t.Errorf("%q parsed", line)
		}
	}
}

func TestReadLog(t *testing.T) {
	path := filepath.Join(tempDir(t), "0.log")
	content := "" +
		"2024-05-01T10:00:00.1Z stdout F one\n" +
		"2024-05-01T10:00:00.2Z stdout P tw\n" +
		"2024-05-01T10:00:00.3Z stderr F oops\n" +
		"2024-05-01T10:00:00.4Z stdout F o\n" +
		"not a log line\n" +
		"2024-05-01T10:00:00.5Z stdout F three\n" +
		"2024-05-01T10:00:00.6Z stderr P unfinished\n"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	lines, err := readLog(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []LogLine{
		{Stream: "stdout", Text: "one"},
		{Stream: "stderr", Text: "oops"},
		{Stream: "stdout", Text: "two"},
		{Stream: "stdout", Text: "three"},
		{Stream: "stderr", Text: "unfinished"},
	}
	if len(lines) != len(want) {
		t.Fatalf("lines: %+v", lines)
	}
	for i := range want {
		if lines[i].Stream != want[i].Stream || lines[i].Text != want[i].Text {
			t.Errorf("line %d: %+v, want %+v", i, lines[i], want[i])
		}
	}
	// A joined line has the time of its first part.
	if lines[2].Time != time.Date(2024, 5, 1, 10, 0, 0, 200000000, time.UTC) {
		t.Errorf("time: %s", lines[2].Time)
	}
	tail, _ := readLog(path, 2)
	if len(tail) != 2 || tail[0].Text != "three" || tail[1].Text != "unfinished" {
		t.Errorf("tail: %+v", tail)
	}
	if _, err := readLog(filepath.Join(filepath.Dir(path), "nope.log"), 0); err == nil {
		t.Error("read a missing file")
	}
}
