package secrets

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	vault "github.com/hashicorp/vault/api"
)

// VaultOptions configures NewVault, for HashiCorp Vault and OpenBao (same
// API).
type VaultOptions struct {
	// Address of the server, e.g. "https://vault:8200". Default: VAULT_ADDR,
	// as Vault's own client reads it.
	Address string
	// Token authenticates with a token (or TokenFile, a file holding one).
	// It must stay valid: use a periodic token, or AppRole.
	Token     string
	TokenFile string
	// AppRole logs in with AppRole instead, and again when the token it got
	// is refused (expired).
	AppRole *VaultAppRole
	// Namespace is a Vault Enterprise / OpenBao namespace.
	Namespace string
	// CACert is a PEM file of the CA that signed the server's certificate.
	CACert string
	// InsecureSkipVerify skips verifying the server's certificate. Tests only.
	InsecureSkipVerify bool
}

// VaultAppRole is an AppRole login.
type VaultAppRole struct {
	RoleID   string
	SecretID string
	// Mount is where AppRole is enabled. Default: "approle".
	Mount string
}

// NewVault returns a Backend reading Vault or OpenBao. A Secret's Path is
// what `vault read` takes: "secret/data/app" for a KV v2 secret (its fields,
// version from its metadata), or a dynamic secret such as
// "database/creds/app", whose lease the keeper renews. It doesn't contact
// the server until the first fetch.
func NewVault(o VaultOptions) (Backend, error) {
	cfg := vault.DefaultConfig()
	if cfg.Error != nil {
		return nil, fmt.Errorf("secrets: vault: %w", cfg.Error)
	}
	if o.Address != "" {
		cfg.Address = o.Address
	}
	if o.CACert != "" || o.InsecureSkipVerify {
		if err := cfg.ConfigureTLS(&vault.TLSConfig{CACert: o.CACert, Insecure: o.InsecureSkipVerify}); err != nil {
			return nil, fmt.Errorf("secrets: vault: tls: %w", err)
		}
	}
	c, err := vault.NewClient(cfg)
	if err != nil {
		return nil, fmt.Errorf("secrets: vault: %w", err)
	}
	if o.Namespace != "" {
		c.SetNamespace(o.Namespace)
	}
	token := o.Token
	if o.TokenFile != "" {
		b, err := os.ReadFile(o.TokenFile)
		if err != nil {
			return nil, fmt.Errorf("secrets: vault: token file: %w", err)
		}
		token = strings.TrimSpace(string(b))
	}
	switch {
	case o.AppRole != nil:
		if o.AppRole.RoleID == "" || o.AppRole.SecretID == "" {
			return nil, errors.New("secrets: vault: AppRole needs RoleID and SecretID")
		}
		c.ClearToken() // log in at the first fetch
	case token != "":
		c.SetToken(token)
	case c.Token() == "":
		return nil, errors.New("secrets: vault: no Token, TokenFile, AppRole or VAULT_TOKEN")
	}
	return &vaultBackend{client: c, appRole: o.AppRole}, nil
}

type vaultBackend struct {
	client  *vault.Client
	appRole *VaultAppRole
	mu      sync.Mutex // logging in
}

func (v *vaultBackend) Fetch(ctx context.Context, path string) (Fetched, error) {
	var s *vault.Secret
	err := v.do(ctx, func() error {
		var err error
		s, err = v.client.Logical().ReadWithContext(ctx, path)
		return err
	})
	var re *vault.ResponseError
	if errors.As(err, &re) && re.StatusCode == http.StatusNotFound {
		return Fetched{}, ErrNotFound
	}
	if err != nil {
		return Fetched{}, fmt.Errorf("secrets: vault: read %s: %w", path, err)
	}
	if s == nil || s.Data == nil {
		return Fetched{}, ErrNotFound
	}
	f := Fetched{Data: map[string]string{}}
	data := s.Data
	// KV v2 wraps the fields, next to their metadata.
	if inner, ok := s.Data["data"].(map[string]any); ok {
		if meta, ok := s.Data["metadata"].(map[string]any); ok {
			if meta["deletion_time"] != nil && meta["deletion_time"] != "" {
				return Fetched{}, ErrNotFound // the latest version is deleted
			}
			data = inner
			if ver, ok := meta["version"]; ok {
				f.Version = fmt.Sprint(ver)
			}
		}
	}
	for k, val := range data {
		f.Data[k] = stringify(val)
	}
	if s.LeaseID != "" && s.LeaseDuration > 0 {
		f.Lease = Lease{ID: s.LeaseID, Duration: time.Duration(s.LeaseDuration) * time.Second, Renewable: s.Renewable}
	}
	return f, nil
}

func (v *vaultBackend) Renew(ctx context.Context, lease string, increment time.Duration) (time.Duration, error) {
	var s *vault.Secret
	err := v.do(ctx, func() error {
		var err error
		s, err = v.client.Sys().RenewWithContext(ctx, lease, int(increment.Seconds()))
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("secrets: vault: renew: %w", err)
	}
	if s == nil {
		return 0, errors.New("secrets: vault: renew: empty answer")
	}
	return time.Duration(s.LeaseDuration) * time.Second, nil
}

func (v *vaultBackend) Revoke(ctx context.Context, lease string) error {
	return v.do(ctx, func() error { return v.client.Sys().RevokeWithContext(ctx, lease) })
}

// do runs a request, logging in with AppRole first if there's no token
// yet, and again if the token was refused.
func (v *vaultBackend) do(ctx context.Context, request func() error) error {
	if v.appRole == nil {
		return request()
	}
	if v.client.Token() == "" {
		if err := v.login(ctx); err != nil {
			return err
		}
	}
	err := request()
	var re *vault.ResponseError
	if errors.As(err, &re) && re.StatusCode == http.StatusForbidden {
		if lerr := v.login(ctx); lerr != nil {
			return lerr
		}
		return request()
	}
	return err
}

func (v *vaultBackend) login(ctx context.Context) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	mount := v.appRole.Mount
	if mount == "" {
		mount = "approle"
	}
	// Log in with a client without the stale token.
	c, err := v.client.Clone()
	if err != nil {
		return err
	}
	c.ClearToken()
	s, err := c.Logical().WriteWithContext(ctx, "auth/"+mount+"/login", map[string]any{
		"role_id":   v.appRole.RoleID,
		"secret_id": v.appRole.SecretID,
	})
	if err != nil {
		return fmt.Errorf("secrets: vault: approle login: %w", err)
	}
	if s == nil || s.Auth == nil || s.Auth.ClientToken == "" {
		return errors.New("secrets: vault: approle login: no token")
	}
	v.client.SetToken(s.Auth.ClientToken)
	return nil
}

func stringify(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case nil:
		return ""
	case json.Number:
		return x.String()
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}
