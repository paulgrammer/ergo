package secrets

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"filippo.io/age"
)

func TestFileBackend(t *testing.T) {
	id, err := age.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "secrets.json.age")
	err = WriteFile(path, map[string]map[string]string{
		"db": {"username": "app", "password": "one"},
	}, id.Recipient().String())
	if err != nil {
		t.Fatal(err)
	}
	if raw, _ := os.ReadFile(path); string(raw) == "" || bytes.Contains(raw, []byte("password")) {
		t.Fatal("the file isn't encrypted")
	}

	b, err := NewFile(FileOptions{Path: path, Identity: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	f, err := b.Fetch(ctx, "db")
	if err != nil || f.Data["password"] != "one" {
		t.Fatalf("fetch: %+v %v", f, err)
	}
	if _, err := b.Fetch(ctx, "nope"); errors.Is(err, ErrNotFound) == false {
		t.Errorf("missing: %v", err)
	}

	// Rewritten: the next fetch sees it.
	time.Sleep(10 * time.Millisecond) // a new mtime on coarse filesystems
	err = WriteFile(path, map[string]map[string]string{
		"db": {"username": "app", "password": "two"},
	}, id.Recipient().String())
	if err != nil {
		t.Fatal(err)
	}
	if f, _ := b.Fetch(ctx, "db"); f.Data["password"] != "two" {
		t.Errorf("after the rewrite: %+v", f)
	}

	// Another identity can't read it.
	other, _ := age.GenerateHybridIdentity()
	ob, _ := NewFile(FileOptions{Path: path, Identity: other.String()})
	if _, err := ob.Fetch(ctx, "db"); err == nil {
		t.Error("decrypted with the wrong identity")
	}
	if _, err := NewFile(FileOptions{Path: path, Identity: "not a key"}); err == nil {
		t.Error("accepted a bad identity")
	}
}
