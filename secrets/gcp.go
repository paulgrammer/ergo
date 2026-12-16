//go:build secrets_gcp || secrets_cloud

package secrets

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	secretmanager "cloud.google.com/go/secretmanager/apiv1"
	"cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// NewGCP returns a Backend reading Google Secret Manager. It connects at
// the first fetch.
func NewGCP(o GCPOptions) (Backend, error) {
	if o.Project == "" {
		return nil, errors.New("secrets: gcp: Project is required")
	}
	if o.Emulator && o.Endpoint == "" {
		return nil, errors.New("secrets: gcp: Emulator needs an Endpoint")
	}
	return &gcpBackend{options: o}, nil
}

type gcpBackend struct {
	options GCPOptions
	mu      sync.Mutex
	client  *secretmanager.Client
}

func (g *gcpBackend) connect(ctx context.Context) (*secretmanager.Client, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.client != nil {
		return g.client, nil
	}
	var opts []option.ClientOption
	if g.options.CredentialsFile != "" {
		opts = append(opts, option.WithAuthCredentialsFile(option.ServiceAccount, g.options.CredentialsFile))
	}
	if g.options.Endpoint != "" {
		opts = append(opts, option.WithEndpoint(g.options.Endpoint))
	}
	if g.options.Emulator {
		opts = append(opts, option.WithoutAuthentication(),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())))
	}
	// The client outlives this fetch: don't tie it to its context.
	c, err := secretmanager.NewClient(context.WithoutCancel(ctx), opts...)
	if err != nil {
		return nil, fmt.Errorf("secrets: gcp: %w", err)
	}
	g.client = c
	return c, nil
}

func (g *gcpBackend) Fetch(ctx context.Context, path string) (Fetched, error) {
	c, err := g.connect(ctx)
	if err != nil {
		return Fetched{}, err
	}
	name := path
	if strings.HasPrefix(path, "projects/") == false {
		secret, version := splitVersion(path)
		if version == "" {
			version = "latest"
		}
		name = fmt.Sprintf("projects/%s/secrets/%s/versions/%s", g.options.Project, secret, version)
	}
	res, err := c.AccessSecretVersion(ctx, &secretmanagerpb.AccessSecretVersionRequest{Name: name})
	if status.Code(err) == codes.NotFound {
		return Fetched{}, ErrNotFound
	}
	if err != nil {
		return Fetched{}, fmt.Errorf("secrets: gcp: %s: %w", path, err)
	}
	version := res.GetName()
	if i := strings.LastIndex(version, "/"); i >= 0 {
		version = version[i+1:]
	}
	return Fetched{Data: dataFromString(string(res.GetPayload().GetData())), Version: version}, nil
}
