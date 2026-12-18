// Package api is the kv example's HTTP API: handlers that act on the raft
// group through a process, since the raft helpers take a gen.Process.
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"

	"github.com/paulgrammer/ergo/raft"
)

// Start spawns the process the handlers act through, and returns the
// handler serving the group's key-value store.
func Start(node gen.Node, group string) (http.Handler, error) {
	w := &watchers{subs: map[chan raft.KVChanged]string{}}
	pid, err := node.SpawnRegister("api", func() gen.ProcessBehavior { return &api{} }, gen.ProcessOptions{}, group, w)
	if err != nil {
		return nil, err
	}
	s := &server{group: group, node: node, api: pid, watchers: w}
	return s.routes(), nil
}

// api is the process the HTTP handlers act through. It also hands the
// group's events to the watchers.
type api struct {
	act.Actor
	group    string
	watchers *watchers
}

type run func(gen.Process) any

func (a *api) Init(args ...any) error {
	a.group, a.watchers = args[0].(string), args[1].(*watchers)
	_, err := a.MonitorEvent(raft.Event(a, a.group))
	return err
}

func (a *api) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	return request.(run)(a), nil
}

func (a *api) HandleEvent(message gen.MessageEvent) error {
	switch e := message.Message.(type) {
	case raft.LeaderChanged:
		if e.Leader == "" {
			a.Log().Warning("no leader (term %d)", e.Term)
		} else {
			a.Log().Info("%s leads (term %d)", e.Leader, e.Term)
		}
	case raft.KVChanged:
		a.watchers.publish(e)
	}
	return nil
}

// watchers are the open /watch requests, with their prefixes.
type watchers struct {
	mu   sync.Mutex
	subs map[chan raft.KVChanged]string
}

func (w *watchers) add(prefix string) chan raft.KVChanged {
	ch := make(chan raft.KVChanged, 64)
	w.mu.Lock()
	w.subs[ch] = prefix
	w.mu.Unlock()
	return ch
}

func (w *watchers) remove(ch chan raft.KVChanged) {
	w.mu.Lock()
	delete(w.subs, ch)
	w.mu.Unlock()
}

func (w *watchers) publish(e raft.KVChanged) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for ch, prefix := range w.subs {
		if strings.HasPrefix(e.Key, prefix) {
			select {
			case ch <- e:
			default: // a slow reader misses writes
			}
		}
	}
}

type server struct {
	group    string
	node     gen.Node
	api      gen.PID
	watchers *watchers
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key...}", s.get)
	mux.HandleFunc("PUT /kv/{key...}", s.put)
	mux.HandleFunc("DELETE /kv/{key...}", s.delete)
	mux.HandleFunc("GET /keys", s.keys)
	mux.HandleFunc("GET /watch", s.watch)
	mux.HandleFunc("GET /status", s.status)
	return mux
}

// do runs f as the api process and returns what it returned.
func (s *server) do(f run) (any, error) {
	return s.node.CallWithTimeout(s.api, f, int(raft.DefaultCallTimeout.Seconds())+5)
}

func (s *server) get(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	v, err := s.do(func(p gen.Process) any {
		kv, err := raft.Get(p, s.group, key)
		if err != nil {
			return err
		}
		return kv
	})
	if kv, ok := v.(raft.KV); ok {
		w.Header().Set("X-Revision", fmt.Sprint(kv.Revision))
		_, _ = w.Write(kv.Value)
		return
	}
	httpError(w, v, err)
}

func (s *server) put(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	v, err := s.do(func(p gen.Process) any {
		rev, err := raft.Put(p, s.group, key, body)
		if err != nil {
			return err
		}
		return rev
	})
	if rev, ok := v.(uint64); ok {
		_, _ = fmt.Fprintf(w, "%d\n", rev)
		return
	}
	httpError(w, v, err)
}

func (s *server) delete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	v, err := s.do(func(p gen.Process) any {
		rev, err := raft.Delete(p, s.group, key)
		if err != nil {
			return err
		}
		return rev
	})
	if rev, ok := v.(uint64); ok {
		_, _ = fmt.Fprintf(w, "%d\n", rev)
		return
	}
	httpError(w, v, err)
}

func (s *server) keys(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	v, err := s.do(func(p gen.Process) any {
		list, err := raft.List(p, s.group, prefix)
		if err != nil {
			return err
		}
		return list
	})
	if list, ok := v.([]raft.KV); ok {
		out := []map[string]any{}
		for _, kv := range list {
			out = append(out, map[string]any{"key": kv.Key, "value": string(kv.Value), "revision": kv.Revision})
		}
		writeJSON(w, out)
		return
	}
	httpError(w, v, err)
}

func (s *server) watch(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	flusher, _ := w.(http.Flusher)
	ch := s.watchers.add(prefix)
	defer s.watchers.remove(ch)
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	if flusher != nil {
		flusher.Flush()
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case e := <-ch:
			line := fmt.Sprintf("%d put %s=%s\n", e.Revision, e.Key, e.Value)
			if e.Deleted {
				line = fmt.Sprintf("%d delete %s\n", e.Revision, e.Key)
			}
			if _, err := io.WriteString(w, line); err != nil {
				return // the client went away
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
	}
}

func (s *server) status(w http.ResponseWriter, r *http.Request) {
	v, err := s.do(func(p gen.Process) any {
		st, err := raft.Status(p, s.group)
		if err != nil {
			return err
		}
		return st
	})
	if st, ok := v.(raft.GroupStatus); ok {
		writeJSON(w, st)
		return
	}
	httpError(w, v, err)
}

// httpError answers with the error the call or the helper returned.
func httpError(w http.ResponseWriter, v any, err error) {
	if err == nil {
		err, _ = v.(error)
	}
	switch {
	case errors.Is(err, raft.ErrNotFound):
		http.Error(w, err.Error(), http.StatusNotFound)
	case errors.Is(err, raft.ErrNoLeader), errors.Is(err, raft.ErrLeaderChanged), errors.Is(err, raft.ErrTimeout):
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	case err != nil:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	default:
		http.Error(w, "unexpected answer", http.StatusInternalServerError)
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
