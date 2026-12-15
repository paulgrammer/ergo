package packager

import (
	"net/http"
	"path/filepath"
)

// playback serves the packaged output to players.
//
//   - CORS for players on another origin, including the preflight for Range
//     requests, and the headers players read from range responses.
//   - The streaming content types: some players check them, and Go's guesses
//     for .m3u8 and .mpd depend on the host's mime tables.
//   - Manifests are never cached: live ones change every segment. Segments
//     never change once written.
func playback(dir string) http.Handler {
	files := http.FileServer(http.Dir(dir))
	types := map[string]string{
		".m3u8": "application/vnd.apple.mpegurl",
		".mpd":  "application/dash+xml",
		".m4s":  "video/iso.segment",
		".mp4":  "video/mp4",
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Access-Control-Allow-Origin", "*")
		h.Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
		h.Set("Access-Control-Allow-Headers", "Range")
		h.Set("Access-Control-Expose-Headers", "Content-Length, Content-Range, Accept-Ranges")
		h.Set("Access-Control-Max-Age", "86400")
		switch r.Method {
		case http.MethodOptions:
			w.WriteHeader(http.StatusNoContent)
			return
		case http.MethodGet, http.MethodHead:
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		ext := filepath.Ext(r.URL.Path)
		if t, ok := types[ext]; ok {
			h.Set("Content-Type", t)
		}
		if ext == ".m3u8" || ext == ".mpd" {
			h.Set("Cache-Control", "no-cache")
		} else {
			h.Set("Cache-Control", "public, max-age=86400")
		}
		files.ServeHTTP(w, r)
	})
}
