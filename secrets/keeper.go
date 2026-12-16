package secrets

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

func factoryKeeper() gen.ProcessBehavior {
	return &keeper{}
}

// keeper owns the backends and their credentials. It fetches each secret,
// keeps it current - fetching again every RefreshInterval, renewing a lease
// before it ends, fetching anew when it can't - and serves it to the
// processes the secret's Access allows. Backend calls run in goroutines, so a
// slow backend doesn't hold up the others or the answers.
type keeper struct {
	act.Actor

	options Options
	token   gen.Ref
	secrets map[string]*entry
}

type entry struct {
	spec    Secret
	backend Backend

	value Value
	has   bool
	hash  string
	err   string

	lease    Lease // the current value's lease
	original time.Duration

	busy    bool   // a fetch or renewal is running
	gen     uint64 // of the pending timer; older ones are dropped
	waiting []waiter
}

func (k *keeper) Init(args ...any) error {
	k.options = args[0].(Options)
	k.secrets = map[string]*entry{}

	token, err := k.RegisterEvent(EventName, gen.EventOptions{})
	if err != nil {
		return fmt.Errorf("secrets: register event %q: %w", EventName, err)
	}
	k.token = token

	for _, s := range k.options.Secrets {
		e := &entry{spec: s, backend: k.options.Backends[s.Backend]}
		k.secrets[s.Name] = e
		k.Send(k.PID(), messageFetch{name: s.Name, gen: e.gen})
	}
	return nil
}

func (k *keeper) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageFetch:
		if e := k.secrets[m.name]; e != nil && e.gen == m.gen && e.busy == false {
			k.fetch(e)
		}

	case messageFetched:
		if e := k.secrets[m.name]; e != nil {
			e.busy = false
			k.fetched(e, m)
		}

	case messageRenew:
		if e := k.secrets[m.name]; e != nil && e.gen == m.gen && e.busy == false {
			k.renew(e)
		}

	case messageRenewed:
		if e := k.secrets[m.name]; e != nil {
			e.busy = false
			k.renewed(e, m)
		}
	}
	return nil
}

func (k *keeper) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	local := from.Node == k.Node().Name()
	switch r := request.(type) {
	case requestGet:
		e := k.secrets[r.Name]
		if e == nil {
			return reply{Error: fmt.Sprintf("secrets: no secret named %q on %s", r.Name, k.Node().Name()), NotFound: true}, nil
		}
		if local == false && e.spec.mayRead(from.Node) == false {
			return reply{Error: fmt.Sprintf("secrets: %s may not read %q", from.Node, r.Name), Denied: true}, nil
		}
		if e.has {
			return reply{Values: []Value{e.value}}, nil
		}
		if e.err != "" && e.busy == false {
			return reply{Error: e.err}, nil
		}
		// Not fetched yet: answer once it is.
		e.waiting = append(e.waiting, waiter{to: from, ref: ref})
		return nil, nil

	case requestList:
		var out []Info
		for _, name := range slices.Sorted(maps.Keys(k.secrets)) {
			e := k.secrets[name]
			if local || e.spec.mayRead(from.Node) {
				out = append(out, e.info())
			}
		}
		return reply{Infos: out}, nil
	}
	return nil, nil
}

func (k *keeper) HandleInspect(from gen.PID, item ...string) map[string]string {
	out := map[string]string{"secrets": fmt.Sprintf("%d", len(k.secrets))}
	for name, e := range k.secrets {
		state := "fetching"
		switch {
		case e.err != "":
			state = "error: " + e.err
		case e.has:
			state = "version " + e.value.Version
		}
		out["secret "+name] = state
	}
	return out
}

func (k *keeper) Terminate(reason error) {
	if k.options.RevokeOnStop == false {
		return
	}
	for _, e := range k.secrets {
		l, ok := e.backend.(Leaser)
		if ok == false || e.lease.ID == "" {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), k.options.FetchTimeout)
		if err := l.Revoke(ctx, e.lease.ID); err != nil {
			k.Log().Warning("secrets: revoke the lease of %q: %s", e.spec.Name, err)
		}
		cancel()
	}
}

func (k *keeper) fetch(e *entry) {
	e.busy = true
	pid, name, b, path, timeout := k.PID(), e.spec.Name, e.backend, e.spec.Path, k.options.FetchTimeout
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		f, err := b.Fetch(ctx, path)
		k.Node().Send(pid, messageFetched{name: name, fetched: f, err: err, at: time.Now()})
	}()
}

func (k *keeper) fetched(e *entry, m messageFetched) {
	if m.err != nil {
		reason := m.err.Error()
		if errors.Is(m.err, ErrNotFound) {
			reason = fmt.Sprintf("secrets: %q: %s not found in backend %q", e.spec.Name, e.spec.Path, e.spec.Backend)
		}
		k.Log().Warning("secrets: fetch %q: %s (retrying in %s)", e.spec.Name, reason, k.options.RetryInterval)
		if e.err != reason {
			e.err = reason
			k.publish(Changed{Name: e.spec.Name, Version: e.value.Version, Error: reason})
		}
		k.answer(e)
		k.schedule(e, messageFetch{name: e.spec.Name}, k.options.RetryInterval)
		return
	}

	hash := hashData(m.fetched.Data)
	version := m.fetched.Version
	if version == "" {
		version = hash
	}
	changed := e.has == false || hash != e.hash || version != e.value.Version
	recovered := e.err != ""
	e.err = ""
	e.hash = hash
	e.value = Value{
		Name:      e.spec.Name,
		Version:   version,
		Data:      m.fetched.Data,
		FetchedAt: m.at,
	}
	e.has = true
	e.lease = m.fetched.Lease
	e.original = m.fetched.Lease.Duration
	if e.lease.Duration > 0 {
		e.value.ExpiresAt = m.at.Add(e.lease.Duration)
	}
	k.answer(e)
	if changed || recovered {
		if changed {
			k.Log().Info("secrets: %q is at version %s", e.spec.Name, version)
		}
		k.publish(Changed{Name: e.spec.Name, Version: version})
	}
	k.scheduleNext(e)
}

// scheduleNext plans what keeps a fetched secret current.
func (k *keeper) scheduleNext(e *entry) {
	if e.lease.Duration <= 0 {
		interval := e.spec.RefreshInterval
		if interval <= 0 {
			interval = k.options.RefreshInterval
		}
		k.schedule(e, messageFetch{name: e.spec.Name}, interval)
		return
	}
	// Act with a third of the lease left.
	at := e.lease.Duration * 2 / 3
	if _, ok := e.backend.(Leaser); ok && e.lease.Renewable && e.lease.ID != "" {
		k.schedule(e, messageRenew{name: e.spec.Name}, at)
		return
	}
	k.schedule(e, messageFetch{name: e.spec.Name}, at)
}

func (k *keeper) renew(e *entry) {
	e.busy = true
	pid, name, l, lease, inc, timeout := k.PID(), e.spec.Name, e.backend.(Leaser), e.lease.ID, e.original, k.options.FetchTimeout
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		d, err := l.Renew(ctx, lease, inc)
		k.Node().Send(pid, messageRenewed{name: name, lease: lease, duration: d, err: err, at: time.Now()})
	}()
}

func (k *keeper) renewed(e *entry, m messageRenewed) {
	if m.lease != e.lease.ID {
		return // a lease we no longer hold
	}
	// A lease that can't be renewed for long has reached its maximum: get
	// a new secret while the old one still works.
	if m.err != nil || m.duration < e.original/3 {
		if m.err != nil {
			k.Log().Warning("secrets: renew the lease of %q: %s; fetching it anew", e.spec.Name, m.err)
		}
		k.fetch(e)
		return
	}
	e.lease.Duration = m.duration
	e.value.ExpiresAt = m.at.Add(m.duration)
	k.scheduleNext(e)
}

// schedule replaces the entry's pending timer.
func (k *keeper) schedule(e *entry, message any, after time.Duration) {
	e.gen++
	switch m := message.(type) {
	case messageFetch:
		m.gen = e.gen
		message = m
	case messageRenew:
		m.gen = e.gen
		message = m
	}
	k.SendAfter(k.PID(), message, after)
}

// answer replies to the Gets waiting for the entry's first fetch.
func (k *keeper) answer(e *entry) {
	if len(e.waiting) == 0 {
		return
	}
	out := reply{Error: e.err}
	if e.has {
		out = reply{Values: []Value{e.value}}
	}
	for _, w := range e.waiting {
		if err := k.SendResponse(w.to, w.ref, out); err != nil {
			k.Log().Debug("secrets: answer %s: %s", w.to, err)
		}
	}
	e.waiting = nil
}

func (k *keeper) publish(c Changed) {
	if err := k.SendEvent(EventName, k.token, c); err != nil {
		k.Log().Warning("secrets: publish %q: %s", c.Name, err)
	}
}

func (e *entry) info() Info {
	return Info{
		Name:      e.spec.Name,
		Backend:   e.spec.Backend,
		Version:   e.value.Version,
		FetchedAt: e.value.FetchedAt,
		ExpiresAt: e.value.ExpiresAt,
		Error:     e.err,
	}
}

// hashData is a stable hash of a secret's fields.
func hashData(data map[string]string) string {
	h := sha256.New()
	for _, k := range slices.Sorted(maps.Keys(data)) {
		fmt.Fprintf(h, "%d:%s%d:%s", len(k), k, len(data[k]), data[k])
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}
