//go:build !(secrets_azure || secrets_cloud)

package secrets

// NewAzure needs the build tag secrets_azure (or secrets_cloud).
func NewAzure(o AzureOptions) (Backend, error) {
	return nil, errNotBuilt("Azure Key Vault", "secrets_azure")
}
