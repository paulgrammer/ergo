//go:build !(secrets_aws || secrets_cloud)

package secrets

// NewAWS needs the build tag secrets_aws (or secrets_cloud).
func NewAWS(o AWSOptions) (Backend, error) {
	return nil, errNotBuilt("AWS Secrets Manager", "secrets_aws")
}
