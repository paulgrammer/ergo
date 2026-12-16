//go:build secrets_azure || secrets_cloud

package secrets

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/security/keyvault/azsecrets"
)

// NewAzure returns a Backend reading Azure Key Vault.
func NewAzure(o AzureOptions) (Backend, error) {
	if o.VaultURL == "" {
		return nil, errors.New("secrets: azure: VaultURL is required")
	}
	var cred azcore.TokenCredential
	var err error
	options := &azsecrets.ClientOptions{}
	switch {
	case o.Emulator:
		cred = emulatorToken{}
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
		options.Transport = &http.Client{Transport: transport}
		options.DisableChallengeResourceVerification = true
	case o.ClientSecret != "":
		cred, err = azidentity.NewClientSecretCredential(o.TenantID, o.ClientID, o.ClientSecret, nil)
	default:
		cred, err = azidentity.NewDefaultAzureCredential(nil)
	}
	if err != nil {
		return nil, fmt.Errorf("secrets: azure: credentials: %w", err)
	}
	client, err := azsecrets.NewClient(o.VaultURL, cred, options)
	if err != nil {
		return nil, fmt.Errorf("secrets: azure: %w", err)
	}
	return &azureBackend{client: client}, nil
}

type azureBackend struct {
	client *azsecrets.Client
}

func (a *azureBackend) Fetch(ctx context.Context, path string) (Fetched, error) {
	name, version := splitVersion(path)
	res, err := a.client.GetSecret(ctx, name, version, nil)
	var re *azcore.ResponseError
	if errors.As(err, &re) && re.StatusCode == http.StatusNotFound {
		return Fetched{}, ErrNotFound
	}
	if err != nil {
		return Fetched{}, fmt.Errorf("secrets: azure: %s: %w", path, err)
	}
	f := Fetched{}
	if res.Value != nil {
		f.Data = dataFromString(*res.Value)
	}
	if res.ID != nil {
		f.Version = res.ID.Version()
	}
	return f, nil
}

// emulatorToken is the placeholder token an emulator accepts.
type emulatorToken struct{}

func (emulatorToken) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: "emulator", ExpiresOn: time.Now().Add(time.Hour)}, nil
}
