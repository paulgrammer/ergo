package secrets

import (
	"errors"
	"strings"
	"testing"
	"time"

	"ergo.services/ergo/gen"
)

func getOn(t *testing.T, node gen.Node, pid gen.PID, owner gen.Atom, name string) (Value, error) {
	t.Helper()
	out := run(t, node, pid, func(p gen.Process) any {
		v, err := GetFrom(p, owner, name)
		if err != nil {
			return err
		}
		return v
	})
	if err, ok := out.(error); ok {
		return Value{}, err
	}
	return out.(Value), nil
}

// The keeper serves a secret here and to the nodes its Access lets read it,
// and nobody else.
func TestKeeper_GetAndAccess(t *testing.T) {
	b := newFakeBackend()
	b.set("app/db", map[string]string{"username": "app", "password": "s3cret"})
	b.block = make(chan struct{}) // the first fetch waits
	o := Options{
		Backends: map[string]Backend{"fake": b},
		Secrets: []Secret{
			{Name: "db", Backend: "fake", Path: "app/db", Access: &Access{Read: []string{"^api@"}}},
			{Name: "gone", Backend: "fake", Path: "app/missing"},
		},
		RetryInterval: time.Hour,
	}
	owner, port := startNode(t, "owner@localhost", o)
	pid, _ := spawnProbe(t, owner)

	// A Get before the first fetch waits for it.
	done := make(chan Value, 1)
	go func() {
		v, err := getOn(t, owner, pid, owner.Name(), "db")
		if err != nil {
			t.Error(err)
		}
		done <- v
	}()
	time.Sleep(100 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("Get answered before the secret was fetched")
	default:
	}
	b.mu.Lock()
	close(b.block)
	b.block = nil
	b.mu.Unlock()
	v := <-done
	if v.Get("password") != "s3cret" || v.Name != "db" || v.Version == "" || v.FetchedAt.IsZero() {
		t.Fatalf("value: %+v", v)
	}

	api, apiPID, _ := client(t, "api@localhost", owner.Name(), port)
	if v, err := getOn(t, api, apiPID, owner.Name(), "db"); err != nil || v.Get("username") != "app" {
		t.Errorf("api: %+v %v", v, err)
	}
	web, webPID, _ := client(t, "web@localhost", owner.Name(), port)
	if _, err := getOn(t, web, webPID, owner.Name(), "db"); errors.Is(err, ErrAccessDenied) == false || strings.Contains(err.Error(), "may not read") == false {
		t.Errorf("web read db: %v", err)
	}
	if _, err := getOn(t, api, apiPID, owner.Name(), "nope"); errors.Is(err, ErrNotFound) == false {
		t.Errorf("unknown secret: %v", err)
	}
	if _, err := getOn(t, api, apiPID, owner.Name(), "gone"); err == nil || strings.Contains(err.Error(), "not found in backend") == false {
		t.Errorf("missing in the backend: %v", err)
	}

	// List shows only what the caller may read, and no values.
	list := run(t, web, webPID, func(p gen.Process) any { l, _ := List(p, owner.Name()); return l }).([]Info)
	if len(list) != 1 || list[0].Name != "gone" {
		t.Errorf("web's list: %+v", list)
	}
}

// A rotated secret is picked up at the next refresh: watchers get a
// Changed and read the new version. A failing backend keeps the last value.
func TestKeeper_RefreshAndWatch(t *testing.T) {
	b := newFakeBackend()
	b.set("api-key", map[string]string{"value": "one"})
	o := Options{
		Backends:        map[string]Backend{"fake": b},
		Secrets:         []Secret{{Name: "key", Backend: "fake", Path: "api-key"}},
		RefreshInterval: 50 * time.Millisecond,
		RetryInterval:   50 * time.Millisecond,
	}
	owner, port := startNode(t, "rot-owner@localhost", o)
	api, pid, events := client(t, "rot-api@localhost", owner.Name(), port)

	out := run(t, api, pid, func(p gen.Process) any {
		v, err := WatchGet(p, owner.Name(), "key")
		if err != nil {
			return err
		}
		return v
	})
	first, ok := out.(Value)
	if ok == false || first.Get("value") != "one" {
		t.Fatalf("WatchGet: %v", out)
	}

	b.set("api-key", map[string]string{"value": "two"})
	c := nextChanged(t, events, "key", first.Version)
	if c.Version == first.Version || c.Error != "" {
		t.Fatalf("changed: %+v", c)
	}
	if v, err := getOn(t, api, pid, owner.Name(), "key"); err != nil || v.Get("value") != "two" || v.Version != c.Version {
		t.Errorf("after the change: %+v %v", v, err)
	}

	// The backend fails: the change says so, Get still serves "two".
	b.fail(errFake)
	if c := nextChanged(t, events, "key"); strings.Contains(c.Error, errFake.Error()) == false {
		t.Errorf("failure: %+v", c)
	}
	if v, err := getOn(t, api, pid, owner.Name(), "key"); err != nil || v.Get("value") != "two" {
		t.Errorf("during the failure: %+v %v", v, err)
	}
	// It recovers.
	b.fail(nil)
	if c := nextChanged(t, events, "key"); c.Error != "" {
		t.Errorf("recovery: %+v", c)
	}
}

// A secret with a renewable lease is renewed before it ends; when it can't
// be renewed for long (its maximum), the keeper fetches new credentials and
// watchers see a new version.
func TestKeeper_Leases(t *testing.T) {
	b := newFakeBackend()
	b.setLeased("database/creds/app", map[string]string{"username": "v-app"}, 300*time.Millisecond)
	o := Options{
		Backends:     map[string]Backend{"fake": b},
		Secrets:      []Secret{{Name: "db", Backend: "fake", Path: "database/creds/app"}},
		RevokeOnStop: true,
	}
	owner, _ := startNode(t, "lease-owner@localhost", o)
	pid, events := spawnProbe(t, owner)
	out := run(t, owner, pid, func(p gen.Process) any {
		v, err := WatchGet(p, owner.Name(), "db")
		if err != nil {
			return err
		}
		return v
	})
	first := out.(Value)
	if first.ExpiresAt.IsZero() || first.Get("serial") == "" {
		t.Fatalf("leased value: %+v", first)
	}

	eventually(t, "renewals", func() bool { _, r := b.counts(); return r >= 2 })
	if fetches, _ := b.counts(); fetches != 1 {
		t.Errorf("fetched %d times while the lease renewed", fetches)
	}
	v, _ := getOn(t, owner, pid, owner.Name(), "db")
	if v.Version != first.Version || v.ExpiresAt.After(first.ExpiresAt) == false {
		t.Errorf("a renewal should move ExpiresAt only: %+v -> %+v", first, v)
	}

	// The lease hits its maximum: renewals come back short.
	b.mu.Lock()
	b.renewTo = 10 * time.Millisecond
	b.mu.Unlock()
	c := nextChanged(t, events, "db", first.Version)
	if c.Version == first.Version {
		t.Fatalf("no new credentials: %+v", c)
	}
	v, _ = getOn(t, owner, pid, owner.Name(), "db")
	if v.Get("serial") == first.Get("serial") {
		t.Errorf("same credentials after the lease ran out: %+v", v)
	}

	// Stopping revokes the lease held.
	owner.Stop()
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.revoked) == 0 {
		t.Error("RevokeOnStop revoked nothing")
	}
}

func TestValidate(t *testing.T) {
	b := newFakeBackend()
	for name, o := range map[string]Options{
		"no backend":  {Secrets: []Secret{{Name: "a", Backend: "x", Path: "p"}}},
		"no path":     {Backends: map[string]Backend{"x": b}, Secrets: []Secret{{Name: "a", Backend: "x"}}},
		"duplicate":   {Backends: map[string]Backend{"x": b}, Secrets: []Secret{{Name: "a", Backend: "x", Path: "p"}, {Name: "a", Backend: "x", Path: "q"}}},
		"bad pattern": {Backends: map[string]Backend{"x": b}, Secrets: []Secret{{Name: "a", Backend: "x", Path: "p", Access: &Access{Read: []string{"("}}}}},
		"nil backend": {Backends: map[string]Backend{"x": nil}},
	} {
		if err := validate(o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := validate(Options{}); err != nil {
		t.Errorf("empty options: %v", err)
	}
}

func TestDataFromString(t *testing.T) {
	if d := dataFromString(`{"user":"a","pass":"b"}`); d["user"] != "a" || d["pass"] != "b" {
		t.Errorf("json: %v", d)
	}
	if d := dataFromString("plain"); d["value"] != "plain" || len(d) != 1 {
		t.Errorf("plain: %v", d)
	}
	if d := dataFromString(`{"n": 1}`); d["value"] != `{"n": 1}` {
		t.Errorf("not all strings: %v", d)
	}
}
