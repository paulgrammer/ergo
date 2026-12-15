package packager

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestPlayback(t *testing.T) {
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "job", "video_360"), 0o755)
	os.WriteFile(filepath.Join(dir, "job", "master.m3u8"), []byte("#EXTM3U\n"), 0o644)
	os.WriteFile(filepath.Join(dir, "job", "manifest.mpd"), []byte("<MPD/>"), 0o644)
	os.WriteFile(filepath.Join(dir, "job", "video_360", "1.m4s"), make([]byte, 1000), 0o644)
	h := playback(dir)

	serve := func(method, path string, header map[string]string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, nil)
		r.Header.Set("Origin", "http://player.example")
		for k, v := range header {
			r.Header.Set(k, v)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}

	// The preflight a browser sends before a Range request.
	w := serve(http.MethodOptions, "/job/video_360/1.m4s", map[string]string{
		"Access-Control-Request-Method": "GET", "Access-Control-Request-Headers": "range"})
	if w.Code != http.StatusNoContent || w.Header().Get("Access-Control-Allow-Headers") != "Range" ||
		w.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Errorf("preflight: %d %v", w.Code, w.Header())
	}

	for path, want := range map[string]string{
		"/job/master.m3u8":     "application/vnd.apple.mpegurl",
		"/job/manifest.mpd":    "application/dash+xml",
		"/job/video_360/1.m4s": "video/iso.segment",
	} {
		w := serve(http.MethodGet, path, nil)
		if w.Code != http.StatusOK || w.Header().Get("Content-Type") != want {
			t.Errorf("%s: %d %q, want %q", path, w.Code, w.Header().Get("Content-Type"), want)
		}
	}
	if c := serve(http.MethodGet, "/job/master.m3u8", nil).Header().Get("Cache-Control"); c != "no-cache" {
		t.Errorf("manifest cached: %q", c)
	}

	w = serve(http.MethodGet, "/job/video_360/1.m4s", map[string]string{"Range": "bytes=0-99"})
	if w.Code != http.StatusPartialContent || w.Body.Len() != 100 ||
		w.Header().Get("Access-Control-Expose-Headers") == "" {
		t.Errorf("range: %d, %d bytes, %v", w.Code, w.Body.Len(), w.Header())
	}

	if w := serve(http.MethodPost, "/job/master.m3u8", nil); w.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST: %d", w.Code)
	}
}
