//go:build integration && (secrets_azure || secrets_cloud)

package secrets

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	"github.com/Azure/azure-sdk-for-go/sdk/security/keyvault/azsecrets"
)

// Key Vault, emulated by Lowkey Vault.
func TestIntegration_Azure(t *testing.T) {
	url := os.Getenv("AZURE_VAULT_URL")
	if url == "" {
		t.Skip("AZURE_VAULT_URL not set")
	}
	// Unique: the emulator may hold secrets from an earlier run.
	name := fmt.Sprintf("db-%d", time.Now().UnixNano())
	b, err := NewAzure(AzureOptions{VaultURL: url, Emulator: true})
	if err != nil {
		t.Fatal(err)
	}
	admin := b.(*azureBackend).client
	ctx := context.Background()
	set := func(value string) string {
		var res azsecrets.SetSecretResponse
		eventually(t, "lowkey vault", func() bool {
			res, err = admin.SetSecret(ctx, name, azsecrets.SetSecretParameters{Value: &value}, nil)
			return err == nil
		})
		return res.ID.Version()
	}
	v1 := set(`{"username":"app","password":"one"}`)

	f, err := b.Fetch(ctx, name)
	if err != nil || f.Data["password"] != "one" || f.Version != v1 {
		t.Fatalf("fetch: %+v %v, want version %s", f, err, v1)
	}
	if _, err := b.Fetch(ctx, "nope"); errors.Is(err, ErrNotFound) == false {
		t.Errorf("missing: %v", err)
	}

	node, _ := startNode(t, "iazure@localhost", Options{
		Backends: map[string]Backend{"azure": b},
		Secrets:  []Secret{{Name: "db", Backend: "azure", Path: name, RefreshInterval: 200 * time.Millisecond}},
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
	v2 := set(`{"username":"app","password":"two"}`)
	if c := nextChanged(t, events, "db", first.Version); c.Version != v2 {
		t.Errorf("changed: %+v, want version %s", c, v2)
	}
	if v, _ := getOn(t, node, pid, node.Name(), "db"); v.Get("password") != "two" {
		t.Errorf("new value: %+v", v)
	}
	if f, err := b.Fetch(ctx, name+"@"+v1); err != nil || f.Data["password"] != "one" {
		t.Errorf("pinned: %+v %v", f, err)
	}
}
