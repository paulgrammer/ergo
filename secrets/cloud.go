package secrets

import "fmt"

// The cloud secret managers' SDKs are large, so each is compiled in only
// with its build tag, like rclone's backends:
//
//	-tags secrets_aws      AWS Secrets Manager (NewAWS)
//	-tags secrets_gcp      Google Secret Manager (NewGCP)
//	-tags secrets_azure    Azure Key Vault (NewAzure)
//	-tags secrets_cloud    all three
//
// Without its tag, a constructor returns an error saying which to add.
//
// A secret stored as one string is a JSON object of string fields - how the
// consoles store key/value secrets - or else the single field "value".

// AWSOptions configures NewAWS.
type AWSOptions struct {
	// Region, e.g. "eu-west-1". Default: the SDK's (AWS_REGION, profile).
	Region string
	// AccessKeyID and SecretAccessKey are static credentials. Default: the
	// SDK's chain (environment, profile, instance or task role).
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	// Endpoint replaces AWS's, e.g. LocalStack's "http://localstack:4566".
	Endpoint string
}

// GCPOptions configures NewGCP.
type GCPOptions struct {
	// Project holding the secrets. A Secret's Path is a secret's name in it
	// ("db", or "db@3" for version 3; default the latest), or a full
	// "projects/.../secrets/.../versions/..." name.
	Project string
	// CredentialsFile is a service account key file. Default: Application
	// Default Credentials.
	CredentialsFile string
	// Endpoint replaces Google's.
	Endpoint string
	// Emulator talks to an emulator at Endpoint (host:port): plain gRPC and
	// no credentials. For tests only.
	Emulator bool
}

// AzureOptions configures NewAzure.
type AzureOptions struct {
	// VaultURL, e.g. "https://my-vault.vault.azure.net/". A Secret's Path is
	// a secret's name ("db", or "db@<version>").
	VaultURL string
	// TenantID, ClientID and ClientSecret are a service principal's. Default:
	// DefaultAzureCredential (environment, managed identity, Azure CLI).
	TenantID     string
	ClientID     string
	ClientSecret string
	// Emulator talks to a Key Vault emulator such as Lowkey Vault: it
	// accepts a self-signed certificate, skips the check that the vault is
	// Azure's, and sends a placeholder token. For tests only.
	Emulator bool
}

func errNotBuilt(backend, tag string) error {
	return fmt.Errorf("secrets: %s isn't compiled in: build with -tags %s (or secrets_cloud)", backend, tag)
}

// splitVersion splits "name@version".
func splitVersion(path string) (name, version string) {
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] == '@' {
			return path[:i], path[i+1:]
		}
	}
	return path, ""
}
