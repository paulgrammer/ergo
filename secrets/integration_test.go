//go:build integration

package secrets

// Against real servers: Vault and OpenBao (KV v2, AppRole, dynamic Postgres
// credentials) and moto's Secrets Manager. test/docker-compose.yml runs
// them all:
//
//	docker compose -f test/docker-compose.yml run --rm test

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	vault "github.com/hashicorp/vault/api"
)

// setupVault prepares a dev server: a KV v2 secret, an AppRole that may read
// it and the database credentials, and the database engine on Postgres.
func setupVault(t *testing.T, addr string) (roleID, secretID string, admin *vault.Client) {
	t.Helper()
	cfg := vault.DefaultConfig()
	cfg.Address = addr
	c, err := vault.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c.SetToken("root")
	eventually(t, addr+" up", func() bool {
		h, err := c.Sys().Health()
		return err == nil && h.Initialized && h.Sealed == false
	})
	must := func(_ any, err error) {
		t.Helper()
		if err != nil && strings.Contains(err.Error(), "path is already in use") == false {
			t.Fatal(err)
		}
	}
	must(c.Logical().Write("secret/data/app", map[string]any{"data": map[string]any{"api_key": "one", "port": 5432}}))
	must(nil, c.Sys().PutPolicy("app", `
path "secret/data/app" { capabilities = ["read"] }
path "secret/data/missing" { capabilities = ["read"] }
path "database/creds/app" { capabilities = ["read"] }
path "sys/leases/renew" { capabilities = ["update"] }
path "sys/leases/revoke" { capabilities = ["update"] }
`))
	must(nil, c.Sys().EnableAuthWithOptions("approle", &vault.EnableAuthOptions{Type: "approle"}))
	must(c.Logical().Write("auth/approle/role/app", map[string]any{"token_policies": "app", "token_ttl": "1h"}))
	r, err := c.Logical().Read("auth/approle/role/app/role-id")
	if err != nil {
		t.Fatal(err)
	}
	s, err := c.Logical().Write("auth/approle/role/app/secret-id", nil)
	if err != nil {
		t.Fatal(err)
	}

	must(nil, c.Sys().Mount("database", &vault.MountInput{Type: "database"}))
	eventually(t, "the database engine on postgres", func() bool {
		_, err := c.Logical().Write("database/config/pg", map[string]any{
			"plugin_name":    "postgresql-database-plugin",
			"connection_url": "postgresql://{{username}}:{{password}}@postgres:5432/postgres?sslmode=disable",
			"allowed_roles":  "app",
			"username":       "postgres",
			"password":       "postgres",
		})
		return err == nil
	})
	must(c.Logical().Write("database/roles/app", map[string]any{
		"db_name":             "pg",
		"creation_statements": `CREATE ROLE "{{name}}" WITH LOGIN PASSWORD '{{password}}' VALID UNTIL '{{expiration}}';`,
		// Short, so renewals and the maximum come within the test.
		"default_ttl": "6s",
		"max_ttl":     "12s",
	}))
	return r.Data["role_id"].(string), s.Data["secret_id"].(string), c
}

func TestIntegration_Vault(t *testing.T) {
	addrs := os.Getenv("VAULT_ADDRS")
	if addrs == "" {
		t.Skip("VAULT_ADDRS not set")
	}
	for i, addr := range strings.Split(addrs, ",") {
		t.Run(addr, func(t *testing.T) {
			roleID, secretID, admin := setupVault(t, addr)
			b, err := NewVault(VaultOptions{Address: addr, AppRole: &VaultAppRole{RoleID: roleID, SecretID: secretID}})
			if err != nil {
				t.Fatal(err)
			}
			o := Options{
				Backends: map[string]Backend{"vault": b},
				Secrets: []Secret{
					{Name: "app", Backend: "vault", Path: "secret/data/app", RefreshInterval: 200 * time.Millisecond},
					{Name: "db", Backend: "vault", Path: "database/creds/app"},
					{Name: "missing", Backend: "vault", Path: "secret/data/missing"},
					{Name: "forbidden", Backend: "vault", Path: "secret/data/forbidden"},
				},
				RetryInterval: time.Second,
				RevokeOnStop:  true,
			}
			node, _ := startNode(t, gen.Atom(fmt.Sprintf("ivault%d@localhost", i)), o)
			pid, events := spawnProbe(t, node)
			watch := func(name string) Value {
				t.Helper()
				out := run(t, node, pid, func(p gen.Process) any {
					v, err := WatchGet(p, node.Name(), name)
					if err != nil {
						return err
					}
					return v
				})
				v, ok := out.(Value)
				if ok == false {
					t.Fatalf("%s: %v", name, out)
				}
				return v
			}

			// KV v2: the fields, as strings, and the version from metadata.
			app := watch("app")
			// The server may hold versions from an earlier run.
			meta, err := admin.Logical().Read("secret/metadata/app")
			if err != nil {
				t.Fatal(err)
			}
			current := fmt.Sprint(meta.Data["current_version"])
			if app.Get("api_key") != "one" || app.Get("port") != "5432" || app.Version != current {
				t.Fatalf("kv: %+v", app)
			}
			if _, err := admin.Logical().Write("secret/data/app", map[string]any{"data": map[string]any{"api_key": "two"}}); err != nil {
				t.Fatal(err)
			}
			next, _ := strconv.Atoi(current)
			if c := nextChanged(t, events, "app", app.Version); c.Version != strconv.Itoa(next+1) {
				t.Errorf("after a new version: %+v", c)
			}
			if v, _ := getOn(t, node, pid, node.Name(), "app"); v.Get("api_key") != "two" {
				t.Errorf("new value: %+v", v)
			}
			if _, err := getOn(t, node, pid, node.Name(), "missing"); err == nil || strings.Contains(err.Error(), "not found") == false {
				t.Errorf("missing: %v", err)
			}
			// Outside the AppRole's policy: Vault won't say whether it exists.
			if _, err := getOn(t, node, pid, node.Name(), "forbidden"); err == nil || strings.Contains(err.Error(), "permission denied") == false {
				t.Errorf("forbidden: %v", err)
			}

			// A dynamic secret: renewed, then replaced at its maximum TTL.
			db := watch("db")
			if db.Get("username") == "" || db.Get("password") == "" || db.ExpiresAt.IsZero() {
				t.Fatalf("db: %+v", db)
			}
			deadline := time.Now().Add(20 * time.Second)
			renewed := false
			for time.Now().Before(deadline) {
				v, err := getOn(t, node, pid, node.Name(), "db")
				if err != nil {
					t.Fatal(err)
				}
				if v.Version == db.Version && v.ExpiresAt.After(db.ExpiresAt) {
					renewed = true
				}
				if v.Get("username") != db.Get("username") {
					if renewed == false {
						t.Error("replaced without being renewed first")
					}
					t.Logf("renewed, then replaced: %s -> %s", db.Get("username"), v.Get("username"))
					return
				}
				time.Sleep(200 * time.Millisecond)
			}
			t.Fatalf("the database credentials weren't replaced at their max TTL (renewed: %t)", renewed)
		})
	}
}
