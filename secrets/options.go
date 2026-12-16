package secrets

import (
	"fmt"
	"regexp"
	"time"

	"ergo.services/ergo/gen"
)

// Options configures the application. A node that only reads secrets from
// other nodes runs it with empty Options: it registers the types they answer
// with.
type Options struct {
	// Backends by name. Their credentials stay on this node.
	Backends map[string]Backend
	// Secrets this node serves, each read from a backend.
	Secrets []Secret

	// RefreshInterval is how often a secret without a lease is read again.
	// Default: DefaultRefreshInterval.
	RefreshInterval time.Duration
	// RetryInterval is how long a failed fetch waits. Default:
	// DefaultRetryInterval.
	RetryInterval time.Duration
	// FetchTimeout bounds a fetch or a renewal. Default: DefaultFetchTimeout.
	FetchTimeout time.Duration
	// RevokeOnStop revokes the leases this node holds when the application
	// stops. Off by default: other nodes may still use them, and a restarted
	// keeper fetches new ones anyway.
	RevokeOnStop bool
}

// Secret is a secret this node serves: consumers ask for Name and never see
// Backend or Path.
type Secret struct {
	Name    string
	Backend string
	// Path in the backend: "secret/data/app" (Vault KV v2),
	// "database/creds/app" (a Vault dynamic secret), a secret's name in a
	// cloud manager, or a key in an encrypted file.
	Path string
	// Access lists the nodes that may read the secret from other nodes. Nil:
	// every node that can reach this one. Processes on this node always may.
	Access *Access
	// RefreshInterval overrides Options.RefreshInterval for this secret.
	RefreshInterval time.Duration
}

// Access lists node names, as regular expressions ("^api@").
type Access struct {
	Read []string
}

func applyDefaults(o Options) Options {
	if o.RefreshInterval <= 0 {
		o.RefreshInterval = DefaultRefreshInterval
	}
	if o.RetryInterval <= 0 {
		o.RetryInterval = DefaultRetryInterval
	}
	if o.FetchTimeout <= 0 {
		o.FetchTimeout = DefaultFetchTimeout
	}
	return o
}

func validate(o Options) error {
	names := map[string]bool{}
	for _, s := range o.Secrets {
		if s.Name == "" {
			return fmt.Errorf("secrets: a secret has no Name")
		}
		if names[s.Name] {
			return fmt.Errorf("secrets: two secrets are named %q", s.Name)
		}
		names[s.Name] = true
		if _, ok := o.Backends[s.Backend]; ok == false {
			return fmt.Errorf("secrets: secret %q: no backend named %q", s.Name, s.Backend)
		}
		if s.Path == "" {
			return fmt.Errorf("secrets: secret %q has no Path", s.Name)
		}
		if s.Access != nil {
			for _, p := range s.Access.Read {
				if _, err := regexp.Compile(p); err != nil {
					return fmt.Errorf("secrets: secret %q: Access: %w", s.Name, err)
				}
			}
		}
	}
	for name, b := range o.Backends {
		if b == nil {
			return fmt.Errorf("secrets: backend %q is nil", name)
		}
	}
	return nil
}

// mayRead reports whether node may read the secret from another node.
func (s Secret) mayRead(node gen.Atom) bool {
	if s.Access == nil {
		return true
	}
	for _, p := range s.Access.Read {
		if ok, _ := regexp.MatchString(p, string(node)); ok {
			return true
		}
	}
	return false
}
