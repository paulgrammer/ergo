//go:build integration && (secrets_gcp || secrets_cloud)

package secrets

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"ergo.services/ergo/gen"
)

// Secret Manager, emulated by blackwell-systems' gcp-secret-manager-emulator.
func TestIntegration_GCP(t *testing.T) {
	endpoint := os.Getenv("GCP_ENDPOINT")
	if endpoint == "" {
		t.Skip("GCP_ENDPOINT not set")
	}
	const project = "test"
	// Unique: the emulator may hold secrets from an earlier run.
	name := fmt.Sprintf("db-%d", time.Now().UnixNano())
	b, err := NewGCP(GCPOptions{Project: project, Endpoint: endpoint, Emulator: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	admin, err := b.(*gcpBackend).connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	parent := "projects/" + project
	eventually(t, "gcp emulator", func() bool {
		_, err := admin.CreateSecret(ctx, &secretmanagerpb.CreateSecretRequest{
			Parent: parent, SecretId: name,
			Secret: &secretmanagerpb.Secret{Replication: &secretmanagerpb.Replication{
				Replication: &secretmanagerpb.Replication_Automatic_{Automatic: &secretmanagerpb.Replication_Automatic{}},
			}},
		})
		return err == nil
	})
	add := func(data string) string {
		v, err := admin.AddSecretVersion(ctx, &secretmanagerpb.AddSecretVersionRequest{
			Parent:  parent + "/secrets/" + name,
			Payload: &secretmanagerpb.SecretPayload{Data: []byte(data)},
		})
		if err != nil {
			t.Fatal(err)
		}
		return v.GetName()[len(parent+"/secrets/"+name+"/versions/"):]
	}
	v1 := add(`{"username":"app","password":"one"}`)

	f, err := b.Fetch(ctx, name)
	if err != nil || f.Data["password"] != "one" || f.Version != v1 {
		t.Fatalf("fetch: %+v %v, want version %s", f, err, v1)
	}
	if _, err := b.Fetch(ctx, "nope"); errors.Is(err, ErrNotFound) == false {
		t.Errorf("missing: %v", err)
	}

	node, _ := startNode(t, "igcp@localhost", Options{
		Backends: map[string]Backend{"gcp": b},
		Secrets:  []Secret{{Name: "db", Backend: "gcp", Path: name, RefreshInterval: 200 * time.Millisecond}},
	})
	pid, events := spawnProbe(t, node)
	out := run(t, node, pid, func(p gen.Process) any {
		v, err := WatchGet(p, node.Name(), "db")
		if err != nil {
			return err
		}
		return v
	})
	first, ok := out.(Value)
	if ok == false || first.Get("username") != "app" {
		t.Fatalf("WatchGet: %v", out)
	}
	v2 := add(`{"username":"app","password":"two"}`)
	if c := nextChanged(t, events, "db", first.Version); c.Version != v2 {
		t.Errorf("changed: %+v, want version %s", c, v2)
	}
	if v, _ := getOn(t, node, pid, node.Name(), "db"); v.Get("password") != "two" {
		t.Errorf("new value: %+v", v)
	}
	// A pinned version stays.
	if f, err := b.Fetch(ctx, name+"@"+v1); err != nil || f.Data["password"] != "one" {
		t.Errorf("pinned: %+v %v", f, err)
	}
}
