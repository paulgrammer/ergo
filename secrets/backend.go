package secrets

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// ErrNotFound is returned by a Backend for a path it doesn't hold, and by Get
// for a secret the keeper doesn't know.
var ErrNotFound = errors.New("secrets: not found")

// Backend is where secrets come from: Vault or OpenBao (NewVault), a cloud
// secret manager (NewAWS, NewGCP, NewAzure) or an encrypted file (NewFile).
// Only the keeper calls it, from one goroutine per fetch.
type Backend interface {
	// Fetch reads the secret at path. A missing one is ErrNotFound.
	Fetch(ctx context.Context, path string) (Fetched, error)
}

// Leaser is a Backend whose secrets can come with a lease, such as Vault's
// dynamic database credentials. The keeper renews a renewable lease before
// it ends, and fetches the secret again when it can't.
type Leaser interface {
	Backend
	// Renew extends a lease and returns how long it now lasts.
	Renew(ctx context.Context, lease string, increment time.Duration) (time.Duration, error)
	// Revoke ends a lease (Options.RevokeOnStop).
	Revoke(ctx context.Context, lease string) error
}

// Fetched is what a Backend returns.
type Fetched struct {
	// Data are the secret's fields: "username" and "password", say. A
	// secret with a single unnamed value has it under "value".
	Data map[string]string
	// Version is the backend's version of the secret, if it has one.
	Version string
	// Lease is set for a secret that expires.
	Lease Lease
}

// Lease is a fetched secret's lease.
type Lease struct {
	ID        string
	Duration  time.Duration
	Renewable bool
}

// dataFromString makes the fields of a secret stored as one string: a JSON
// object of strings (how AWS and other consoles store key/value secrets)
// gives its fields, anything else is the field "value".
func dataFromString(s string) map[string]string {
	var fields map[string]string
	if err := json.Unmarshal([]byte(s), &fields); err == nil && len(fields) > 0 {
		return fields
	}
	return map[string]string{"value": s}
}
