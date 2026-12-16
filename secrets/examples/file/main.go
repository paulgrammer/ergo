// Command file serves secrets from an age-encrypted file: no secret service
// needed. It runs two Ergo nodes in one process:
//
//	keeper@localhost  holds the age identity and the file, and serves the
//	                  secret "db" to app@ only.
//	app@localhost     has neither. It watches "db" on the keeper.
//
// Every few seconds the example rotates the password in the file, as an
// operator would with `age -r ... -o secrets.json.age secrets.json`, and the
// app picks up each new version.
//
//	go run ./file
package main

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"filippo.io/age"

	"github.com/paulgrammer/ergo/secrets"
)

func main() {
	dir, err := os.MkdirTemp("", "secrets-example")
	fail(err)
	defer os.RemoveAll(dir)

	// A post-quantum age identity; its recipient encrypts the file.
	id, err := age.GenerateHybridIdentity()
	fail(err)
	path := filepath.Join(dir, "secrets.json.age")
	rotate := func() {
		fail(secrets.WriteFile(path, map[string]map[string]string{
			"db": {"username": "app", "password": randomHex()},
		}, id.Recipient().String()))
	}
	rotate()

	file, err := secrets.NewFile(secrets.FileOptions{Path: path, Identity: id.String()})
	fail(err)
	keeperPort, appPort := uint16(15601), uint16(15602)
	keeper := start("keeper@localhost", keeperPort, secrets.Options{
		Backends: map[string]secrets.Backend{"file": file},
		Secrets: []secrets.Secret{{
			Name: "db", Backend: "file", Path: "db",
			Access: &secrets.Access{Read: []string{"^app@"}},
		}},
		RefreshInterval: time.Second, // notice a rewritten file quickly
	})
	app := start("app@localhost", appPort, secrets.Options{})
	route := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: keeperPort}}
	fail(app.Network().AddRoute("^keeper@localhost$", route, 10))
	_, err = app.Spawn(func() gen.ProcessBehavior { return &consumer{} }, gen.ProcessOptions{}, keeper.Name())
	fail(err)

	for range 3 {
		time.Sleep(4 * time.Second)
		keeper.Log().Info("rotating the password in %s", filepath.Base(path))
		rotate()
	}
	time.Sleep(3 * time.Second)
	app.Stop()
	keeper.Stop()
}

type consumer struct {
	act.Actor
	keeper gen.Atom
}

func (c *consumer) Init(args ...any) error {
	c.keeper = args[0].(gen.Atom)
	c.Send(c.PID(), "start")
	return nil
}

func (c *consumer) HandleMessage(from gen.PID, message any) error {
	v, err := secrets.WatchGet(c, c.keeper, "db")
	if err != nil {
		c.Log().Warning("read db: %s; retrying", err)
		c.SendAfter(c.PID(), "start", time.Second)
		return nil
	}
	c.Log().Info("db: %s / %s (version %s)", v.Get("username"), v.Get("password"), v.Version)
	return nil
}

func (c *consumer) HandleEvent(message gen.MessageEvent) error {
	if ch, ok := message.Message.(secrets.Changed); ok && ch.Error == "" {
		v, err := secrets.GetFrom(c, c.keeper, ch.Name)
		if err != nil {
			return nil
		}
		c.Log().Info("db changed: %s / %s (version %s)", v.Get("username"), v.Get("password"), v.Version)
	}
	return nil
}

func start(name gen.Atom, port uint16, o secrets.Options) gen.Node {
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{secrets.CreateApp(o)}}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = "secrets-file-example"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: port}}
	node, err := ergo.StartNode(name, nopt)
	fail(err)
	return node
}

func randomHex() string {
	b := make([]byte, 6)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func fail(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
