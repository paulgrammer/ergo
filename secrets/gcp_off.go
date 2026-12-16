//go:build !(secrets_gcp || secrets_cloud)

package secrets

// NewGCP needs the build tag secrets_gcp (or secrets_cloud).
func NewGCP(o GCPOptions) (Backend, error) {
	return nil, errNotBuilt("Google Secret Manager", "secrets_gcp")
}
