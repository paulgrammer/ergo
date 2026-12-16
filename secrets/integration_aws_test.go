//go:build integration && (secrets_aws || secrets_cloud)

package secrets

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
)

// Secrets Manager, emulated by moto.
func TestIntegration_AWS(t *testing.T) {
	endpoint := os.Getenv("AWS_ENDPOINT")
	if endpoint == "" {
		t.Skip("AWS_ENDPOINT not set")
	}
	// Unique: the emulator may hold secrets from an earlier run.
	name := fmt.Sprintf("app/db-%d", time.Now().UnixNano())
	o := AWSOptions{Region: "us-east-1", AccessKeyID: "test", SecretAccessKey: "test", Endpoint: endpoint}
	b, err := NewAWS(o)
	if err != nil {
		t.Fatal(err)
	}
	admin := b.(*awsBackend).client
	ctx := context.Background()
	eventually(t, "moto", func() bool {
		_, err := admin.ListSecrets(ctx, &secretsmanager.ListSecretsInput{})
		return err == nil
	})
	created, err := admin.CreateSecret(ctx, &secretsmanager.CreateSecretInput{
		Name:         aws.String(name),
		SecretString: aws.String(`{"username":"app","password":"one"}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	f, err := b.Fetch(ctx, name)
	if err != nil || f.Data["password"] != "one" || f.Version != aws.ToString(created.VersionId) {
		t.Fatalf("fetch: %+v %v", f, err)
	}
	if _, err := b.Fetch(ctx, "nope"); errors.Is(err, ErrNotFound) == false {
		t.Errorf("missing: %v", err)
	}

	// Through the keeper: a new value is a new version.
	node, _ := startNode(t, "iaws@localhost", Options{
		Backends: map[string]Backend{"aws": b},
		Secrets:  []Secret{{Name: "db", Backend: "aws", Path: name, RefreshInterval: 200 * time.Millisecond}},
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
	put, err := admin.PutSecretValue(ctx, &secretsmanager.PutSecretValueInput{
		SecretId:     aws.String(name),
		SecretString: aws.String(`{"username":"app","password":"two"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if c := nextChanged(t, events, "db", first.Version); c.Version != aws.ToString(put.VersionId) {
		t.Errorf("changed: %+v, want version %s", c, aws.ToString(put.VersionId))
	}
	if v, _ := getOn(t, node, pid, node.Name(), "db"); v.Get("password") != "two" {
		t.Errorf("new value: %+v", v)
	}
}
