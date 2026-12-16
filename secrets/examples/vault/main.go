// Command vault serves secrets from OpenBao (or Vault) to Ergo nodes that
// have no OpenBao credentials of their own.
//
//	setup  configures OpenBao once, with the root token: a KV secret, the
//	       database engine on Postgres, and an AppRole it hands to the owner
//	       through a shared volume. Then it exits.
//	owner  the only node with OpenBao credentials (the AppRole). It serves
//	       "app" (an API key) and "db" (short-lived Postgres credentials,
//	       renewed, and replaced at their maximum TTL) to api@ only.
//	api    no credentials. It watches both secrets on the owner, and connects
//	       to Postgres with whatever "db" holds now.
//	web    no credentials either, and not in the secrets' Access: refused.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	vault "github.com/hashicorp/vault/api"
	"github.com/jackc/pgx/v5"

	"github.com/paulgrammer/ergo/secrets"
)

func main() {
	role := flag.String("role", "", "setup, owner, api or web")
	addr := flag.String("addr", "http://openbao:8200", "OpenBao's address (setup, owner)")
	approle := flag.String("approle", "/approle", "where setup leaves the AppRole for the owner")
	owner := flag.String("owner", "owner@owner", "the owner's node name (api, web)")
	ownerHost := flag.String("owner-host", "owner", "the owner's host (api, web)")
	postgres := flag.String("postgres", "postgres:5432", "Postgres (api)")
	flag.Parse()

	if *role == "setup" {
		setup(*addr, *approle)
		return
	}

	host, _ := os.Hostname()
	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = "secrets-example"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

	switch *role {
	case "owner":
		roleID, secretID := waitFile(filepath.Join(*approle, "role-id")), waitFile(filepath.Join(*approle, "secret-id"))
		bao, err := secrets.NewVault(secrets.VaultOptions{
			Address: *addr,
			AppRole: &secrets.VaultAppRole{RoleID: roleID, SecretID: secretID},
		})
		fail(err)
		onlyAPI := &secrets.Access{Read: []string{"^api@"}}
		nopt.Applications = []gen.ApplicationBehavior{secrets.CreateApp(secrets.Options{
			Backends: map[string]secrets.Backend{"openbao": bao},
			Secrets: []secrets.Secret{
				{Name: "app", Backend: "openbao", Path: "secret/data/app", Access: onlyAPI, RefreshInterval: 3 * time.Second},
				{Name: "db", Backend: "openbao", Path: "database/creds/app", Access: onlyAPI},
			},
		})}
		node, err := ergo.StartNode(gen.Atom("owner@"+host), nopt)
		fail(err)
		node.Wait()

	case "api", "web":
		// The application with no backends: it registers the types the owner
		// answers with. This node holds no credentials.
		nopt.Applications = []gen.ApplicationBehavior{secrets.CreateApp(secrets.Options{})}
		node, err := ergo.StartNode(gen.Atom(*role+"@"+host), nopt)
		fail(err)
		route := gen.NetworkRoute{Route: gen.Route{Host: *ownerHost, Port: gen.DefaultPort}}
		fail(node.Network().AddRoute("^"+regexp.QuoteMeta(*owner)+"$", route, 10))
		_, err = node.SpawnRegister(gen.Atom(*role), func() gen.ProcessBehavior { return &consumer{} },
			gen.ProcessOptions{}, gen.Atom(*owner), *postgres)
		fail(err)
		node.Wait()

	default:
		fmt.Fprintln(os.Stderr, "-role must be setup, owner, api or web")
		os.Exit(2)
	}
}

type tick struct{}

// consumer watches "app" and "db" on the owner, and uses "db" to reach
// Postgres.
type consumer struct {
	act.Actor
	owner    gen.Atom
	postgres string
	watching bool
}

func (c *consumer) Init(args ...any) error {
	c.owner, c.postgres = args[0].(gen.Atom), args[1].(string)
	c.Send(c.PID(), tick{})
	return nil
}

func (c *consumer) HandleMessage(from gen.PID, message any) error {
	if c.watching {
		return nil
	}
	ok := true
	for _, name := range []string{"app", "db"} {
		v, err := secrets.WatchGet(c, c.owner, name)
		if errors.Is(err, secrets.ErrAccessDenied) {
			c.Log().Error("%s: %s", name, err) // asking again won't help
			continue
		}
		if err != nil {
			c.Log().Warning("read %q from %s: %s", name, c.owner, err)
			ok = false
			continue
		}
		c.use(v)
	}
	if ok {
		c.watching = true
		return nil
	}
	c.SendAfter(c.PID(), tick{}, 5*time.Second)
	return nil
}

// HandleEvent gets the owner's Changed: a secret has a new version.
func (c *consumer) HandleEvent(message gen.MessageEvent) error {
	ch, ok := message.Message.(secrets.Changed)
	if ok == false {
		return nil
	}
	if ch.Error != "" {
		c.Log().Warning("%q can't be refreshed now (the last value still works): %s", ch.Name, ch.Error)
		return nil
	}
	v, err := secrets.GetFrom(c, c.owner, ch.Name)
	if err != nil {
		c.Log().Warning("read %q: %s", ch.Name, err)
		return nil
	}
	c.use(v)
	return nil
}

func (c *consumer) use(v secrets.Value) {
	switch v.Name {
	case "app":
		c.Log().Info("app: api_key=%s (version %s)", v.Get("api_key"), v.Version)
	case "db":
		user := v.Get("username")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://%s:%s@%s/postgres?sslmode=disable", user, v.Get("password"), c.postgres))
		if err != nil {
			c.Log().Error("db: connect as %s: %s", user, err)
			return
		}
		defer conn.Close(ctx)
		var current string
		if err := conn.QueryRow(ctx, "select current_user").Scan(&current); err != nil {
			c.Log().Error("db: query as %s: %s", user, err)
			return
		}
		c.Log().Info("db: connected to Postgres as %s, credentials valid until %s", current, v.ExpiresAt.Format(time.TimeOnly))
	}
}

// setup configures OpenBao with the root token. In production an operator
// (or Terraform) does this; the owner only ever gets the AppRole.
func setup(addr, dir string) {
	cfg := vault.DefaultConfig()
	cfg.Address = addr
	c, err := vault.NewClient(cfg)
	fail(err)
	c.SetToken(os.Getenv("BAO_ROOT_TOKEN"))
	for {
		if h, err := c.Sys().Health(); err == nil && h.Sealed == false {
			break
		}
		time.Sleep(time.Second)
	}
	ignoreExists := func(err error) {
		if err != nil && strings.Contains(err.Error(), "already in use") == false {
			fail(err)
		}
	}
	_, err = c.Logical().Write("secret/data/app", map[string]any{"data": map[string]any{"api_key": "first-key"}})
	fail(err)
	fail(c.Sys().PutPolicy("app", `
path "secret/data/app" { capabilities = ["read"] }
path "database/creds/app" { capabilities = ["read"] }
path "sys/leases/renew" { capabilities = ["update"] }
`))
	ignoreExists(c.Sys().EnableAuthWithOptions("approle", &vault.EnableAuthOptions{Type: "approle"}))
	_, err = c.Logical().Write("auth/approle/role/app", map[string]any{"token_policies": "app", "token_ttl": "1h"})
	fail(err)

	ignoreExists(c.Sys().Mount("database", &vault.MountInput{Type: "database"}))
	for {
		_, err = c.Logical().Write("database/config/pg", map[string]any{
			"plugin_name":    "postgresql-database-plugin",
			"connection_url": "postgresql://{{username}}:{{password}}@postgres:5432/postgres?sslmode=disable",
			"allowed_roles":  "app",
			"username":       "postgres",
			"password":       os.Getenv("POSTGRES_PASSWORD"),
		})
		if err == nil {
			break
		}
		fmt.Println("waiting for postgres:", err)
		time.Sleep(2 * time.Second)
	}
	_, err = c.Logical().Write("database/roles/app", map[string]any{
		"db_name":             "pg",
		"creation_statements": `CREATE ROLE "{{name}}" WITH LOGIN PASSWORD '{{password}}' VALID UNTIL '{{expiration}}';`,
		// Short, to see renewals and a replacement within a couple of minutes.
		"default_ttl": "30s",
		"max_ttl":     "90s",
	})
	fail(err)

	r, err := c.Logical().Read("auth/approle/role/app/role-id")
	fail(err)
	s, err := c.Logical().Write("auth/approle/role/app/secret-id", nil)
	fail(err)
	fail(os.MkdirAll(dir, 0o700))
	fail(os.WriteFile(filepath.Join(dir, "role-id"), []byte(r.Data["role_id"].(string)), 0o600))
	fail(os.WriteFile(filepath.Join(dir, "secret-id"), []byte(s.Data["secret_id"].(string)), 0o600))
	fmt.Println("openbao is set up; the AppRole is in", dir)
}

func waitFile(path string) string {
	for {
		if b, err := os.ReadFile(path); err == nil && len(b) > 0 {
			return strings.TrimSpace(string(b))
		}
		time.Sleep(time.Second)
	}
}

func fail(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
