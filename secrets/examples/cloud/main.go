// Command cloud serves secrets from the three cloud secret managers, run here
// on emulators: AWS Secrets Manager (moto), Google Secret Manager
// (gcp-secret-manager-emulator) and Azure Key Vault (Lowkey Vault).
//
//	seed   plays the operator: it creates a "db" secret in each manager and
//	       puts a new password into one of them every few seconds.
//	owner  the only node with cloud credentials. It serves "aws-db",
//	       "gcp-db" and "azure-db" to app@ only. Build it with
//	       -tags secrets_cloud (the Dockerfile does).
//	app    no credentials. It watches the three secrets on the owner.
package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"flag"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"

	secretmanager "cloud.google.com/go/secretmanager/apiv1"
	"cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/security/keyvault/azsecrets"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/paulgrammer/ergo/secrets"
)

var (
	awsEndpoint = flag.String("aws", "http://moto:5000", "AWS Secrets Manager endpoint")
	gcpEndpoint = flag.String("gcp", "gcp:9090", "Google Secret Manager endpoint")
	azureURL    = flag.String("azure", "https://lowkey-vault:8443", "Azure Key Vault URL")
	project     = flag.String("project", "example", "Google project")
)

const secretName = "db"

func main() {
	role := flag.String("role", "", "seed, owner or app")
	owner := flag.String("owner", "owner@owner", "the owner's node name (app)")
	ownerHost := flag.String("owner-host", "owner", "the owner's host (app)")
	flag.Parse()

	if *role == "seed" {
		seed()
		return
	}

	host, _ := os.Hostname()
	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = "secrets-example"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

	switch *role {
	case "owner":
		// Placeholder credentials: the emulators accept any. Against the real
		// services, leave them out and the SDKs' usual credential chains
		// apply (environment, instance or workload identity).
		aws, err := secrets.NewAWS(secrets.AWSOptions{
			Region: "us-east-1", AccessKeyID: "test", SecretAccessKey: "test", Endpoint: *awsEndpoint,
		})
		fail(err)
		gcp, err := secrets.NewGCP(secrets.GCPOptions{Project: *project, Endpoint: *gcpEndpoint, Emulator: true})
		fail(err)
		azure, err := secrets.NewAzure(secrets.AzureOptions{VaultURL: *azureURL, Emulator: true})
		fail(err)

		onlyApp := &secrets.Access{Read: []string{"^app@"}}
		nopt.Applications = []gen.ApplicationBehavior{secrets.CreateApp(secrets.Options{
			Backends: map[string]secrets.Backend{"aws": aws, "gcp": gcp, "azure": azure},
			Secrets: []secrets.Secret{
				{Name: "aws-db", Backend: "aws", Path: secretName, Access: onlyApp},
				{Name: "gcp-db", Backend: "gcp", Path: secretName, Access: onlyApp},
				{Name: "azure-db", Backend: "azure", Path: secretName, Access: onlyApp},
			},
			RefreshInterval: 2 * time.Second, // the managers don't push changes: poll them
		})}
		node, err := ergo.StartNode(gen.Atom("owner@"+host), nopt)
		fail(err)
		node.Wait()

	case "app":
		nopt.Applications = []gen.ApplicationBehavior{secrets.CreateApp(secrets.Options{})}
		node, err := ergo.StartNode(gen.Atom("app@"+host), nopt)
		fail(err)
		route := gen.NetworkRoute{Route: gen.Route{Host: *ownerHost, Port: gen.DefaultPort}}
		fail(node.Network().AddRoute("^"+regexp.QuoteMeta(*owner)+"$", route, 10))
		_, err = node.SpawnRegister("app", func() gen.ProcessBehavior { return &consumer{} },
			gen.ProcessOptions{}, gen.Atom(*owner))
		fail(err)
		node.Wait()

	default:
		fmt.Fprintln(os.Stderr, "-role must be seed, owner or app")
		os.Exit(2)
	}
}

type tick struct{}

// consumer watches the owner's secrets; each Changed brings a new version.
type consumer struct {
	act.Actor
	owner gen.Atom
	names []string
	seen  map[string]string // name: the version shown last
}

func (c *consumer) Init(args ...any) error {
	c.owner = args[0].(gen.Atom)
	c.names = []string{"aws-db", "gcp-db", "azure-db"}
	c.seen = map[string]string{}
	c.Send(c.PID(), tick{})
	return nil
}

func (c *consumer) HandleMessage(from gen.PID, message any) error {
	var waiting []string
	for _, name := range c.names {
		v, err := secrets.WatchGet(c, c.owner, name)
		if err != nil {
			c.Log().Warning("read %q from %s: %s", name, c.owner, err)
			waiting = append(waiting, name)
			continue
		}
		c.show(v)
	}
	if c.names = waiting; len(waiting) > 0 {
		c.SendAfter(c.PID(), tick{}, 3*time.Second)
	}
	return nil
}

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
	c.show(v)
	return nil
}

func (c *consumer) show(v secrets.Value) {
	if c.seen[v.Name] == v.Version {
		return // WatchGet and the first Changed can bring the same version
	}
	c.seen[v.Name] = v.Version
	c.Log().Info("%-8s user=%s password=%s (version %s)", v.Name, v.Get("username"), v.Get("password"), short(v.Version))
}

func short(s string) string {
	if len(s) > 12 {
		return s[:12] + "…"
	}
	return s
}

// seed creates the secrets, then rotates one manager's password at a time.
// In production an operator or a rotation job does this; the owner only reads.
func seed() {
	ctx := context.Background()
	managers := []struct {
		name string
		put  func(value string) error
	}{
		{"aws", seedAWS(ctx)},
		{"gcp", seedGCP(ctx)},
		{"azure", seedAzure(ctx)},
	}
	for i := 0; ; i++ {
		m := managers[i%len(managers)]
		password := randomHex()
		if err := m.put(fmt.Sprintf(`{"username":"app","password":%q}`, password)); err != nil {
			fmt.Println(m.name, "put:", err)
		} else if i >= len(managers) {
			fmt.Printf("rotated the %s password to %s\n", m.name, password)
		}
		if i < len(managers)-1 {
			continue // seed all three first
		}
		if i == len(managers)-1 {
			fmt.Println("seeded the three managers")
		}
		time.Sleep(8 * time.Second)
	}
}

func seedAWS(ctx context.Context) func(string) error {
	client := secretsmanager.New(secretsmanager.Options{
		Region:       "us-east-1",
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
		BaseEndpoint: awsEndpoint,
	})
	retry("aws", func() error {
		_, err := client.CreateSecret(ctx, &secretsmanager.CreateSecretInput{Name: aws.String(secretName)})
		if err != nil && strings.Contains(err.Error(), "ResourceExists") {
			return nil
		}
		return err
	})
	return func(value string) error {
		_, err := client.PutSecretValue(ctx, &secretsmanager.PutSecretValueInput{
			SecretId: aws.String(secretName), SecretString: aws.String(value),
		})
		return err
	}
}

func seedGCP(ctx context.Context) func(string) error {
	client, err := secretmanager.NewClient(ctx, option.WithEndpoint(*gcpEndpoint), option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())))
	fail(err)
	parent := "projects/" + *project
	retry("gcp", func() error {
		_, err := client.CreateSecret(ctx, &secretmanagerpb.CreateSecretRequest{
			Parent: parent, SecretId: secretName,
			Secret: &secretmanagerpb.Secret{Replication: &secretmanagerpb.Replication{
				Replication: &secretmanagerpb.Replication_Automatic_{Automatic: &secretmanagerpb.Replication_Automatic{}},
			}},
		})
		if err != nil && strings.Contains(err.Error(), "AlreadyExists") {
			return nil
		}
		return err
	})
	return func(value string) error {
		_, err := client.AddSecretVersion(ctx, &secretmanagerpb.AddSecretVersionRequest{
			Parent:  parent + "/secrets/" + secretName,
			Payload: &secretmanagerpb.SecretPayload{Data: []byte(value)},
		})
		return err
	}
}

func seedAzure(ctx context.Context) func(string) error {
	// Lowkey Vault has a self-signed certificate and takes any token.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	options := &azsecrets.ClientOptions{DisableChallengeResourceVerification: true}
	options.Transport = &http.Client{Transport: transport}
	client, err := azsecrets.NewClient(*azureURL, anyToken{}, options)
	fail(err)
	put := func(value string) error {
		_, err := client.SetSecret(ctx, secretName, azsecrets.SetSecretParameters{Value: &value}, nil)
		return err
	}
	retry("azure", func() error { return put(`{"username":"app","password":"initial"}`) })
	return put
}

type anyToken struct{}

func (anyToken) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: "example", ExpiresOn: time.Now().Add(time.Hour)}, nil
}

// retry waits for an emulator to start.
func retry(name string, f func() error) {
	for {
		err := f()
		if err == nil {
			return
		}
		fmt.Printf("waiting for %s: %s\n", name, err)
		time.Sleep(2 * time.Second)
	}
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
