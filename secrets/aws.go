//go:build secrets_aws || secrets_cloud

package secrets

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
)

// NewAWS returns a Backend reading AWS Secrets Manager. A Secret's Path is
// a secret's name or ARN.
func NewAWS(o AWSOptions) (Backend, error) {
	var opts []func(*config.LoadOptions) error
	if o.Region != "" {
		opts = append(opts, config.WithRegion(o.Region))
	}
	if o.AccessKeyID != "" {
		opts = append(opts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(o.AccessKeyID, o.SecretAccessKey, o.SessionToken)))
	}
	cfg, err := config.LoadDefaultConfig(context.Background(), opts...)
	if err != nil {
		return nil, fmt.Errorf("secrets: aws: %w", err)
	}
	client := secretsmanager.NewFromConfig(cfg, func(so *secretsmanager.Options) {
		if o.Endpoint != "" {
			so.BaseEndpoint = aws.String(o.Endpoint)
		}
	})
	return &awsBackend{client: client}, nil
}

type awsBackend struct {
	client *secretsmanager.Client
}

func (a *awsBackend) Fetch(ctx context.Context, path string) (Fetched, error) {
	out, err := a.client.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: aws.String(path)})
	var nf *types.ResourceNotFoundException
	if errors.As(err, &nf) {
		return Fetched{}, ErrNotFound
	}
	if err != nil {
		return Fetched{}, fmt.Errorf("secrets: aws: %s: %w", path, err)
	}
	f := Fetched{Version: aws.ToString(out.VersionId)}
	switch {
	case out.SecretString != nil:
		f.Data = dataFromString(*out.SecretString)
	default:
		f.Data = map[string]string{"value": string(out.SecretBinary)}
	}
	return f, nil
}
