package nebula

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"ergo.services/ergo/gen"
)

// CA is a certificate authority the Authority keeps. Key is the signing key;
// a CA kept only so its certificates stay trusted has no key.
type CA struct {
	Cert []byte
	Key  []byte
	// ActivateAt is set on a CA staged by a rotation: trusted, but signing
	// only from then on.
	ActivateAt time.Time `json:",omitzero"`
	// SigningSince is when a rotation promoted the CA to signing.
	SigningSince time.Time `json:",omitzero"`
}

// Lease records the Nebula address issued to a node, so it keeps the same
// address across restarts and renewals.
type Lease struct {
	Node     gen.Atom  `json:"node"`
	Addr     string    `json:"addr"`
	Groups   []string  `json:"groups,omitempty"`
	ErgoPort uint16    `json:"ergo_port,omitempty"`
	NotAfter time.Time `json:"not_after"`
	// Issuer is the fingerprint of the CA that signed the certificate.
	Issuer string `json:"issuer,omitempty"`
	// Unsafe are the non-Nebula networks the node is a gateway for.
	Unsafe []string `json:"unsafe_networks,omitempty"`
}

// Store persists the Authority state. The Authority only uses it from the
// signer actor, so an implementation used by a single signer needs no locking
// of its own. Several signers sharing one CA need a Store they all reach (a
// database, etcd, ...) and must not allocate addresses concurrently.
type Store interface {
	// LoadCAs returns the CAs; the first one signs. Empty means none yet.
	LoadCAs() ([]CA, error)
	SaveCAs(cas []CA) error
	LoadLeases() ([]Lease, error)
	SaveLease(lease Lease) error
}

// NewMemoryStore returns a Store that keeps everything in memory. A restarted
// signer creates a new CA, so every member re-enrolls; fine for tests and
// examples.
func NewMemoryStore() Store {
	return &memoryStore{}
}

type memoryStore struct {
	mu     sync.Mutex
	cas    []CA
	leases []Lease
}

func (m *memoryStore) LoadCAs() ([]CA, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.cas), nil
}

func (m *memoryStore) SaveCAs(cas []CA) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cas = slices.Clone(cas)
	return nil
}

func (m *memoryStore) LoadLeases() ([]Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.leases), nil
}

func (m *memoryStore) SaveLease(lease Lease) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.leases = upsertLease(m.leases, lease)
	return nil
}

// NewFileStore returns a Store keeping its state in dir: ca.json (the CAs,
// signing keys included) and leases.json. The directory is created with 0700
// and the files with 0600; it holds the CA signing key, so protect it.
func NewFileStore(dir string) (Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("nebula: file store: %w", err)
	}
	return &fileStore{dir: dir}, nil
}

type fileStore struct {
	dir string
}

func (f *fileStore) LoadCAs() ([]CA, error) {
	var cas []CA
	return cas, f.read("ca.json", &cas)
}

func (f *fileStore) SaveCAs(cas []CA) error {
	return f.write("ca.json", cas)
}

func (f *fileStore) LoadLeases() ([]Lease, error) {
	var leases []Lease
	return leases, f.read("leases.json", &leases)
}

func (f *fileStore) SaveLease(lease Lease) error {
	leases, err := f.LoadLeases()
	if err != nil {
		return err
	}
	return f.write("leases.json", upsertLease(leases, lease))
}

func (f *fileStore) read(name string, v any) error {
	data, err := os.ReadFile(filepath.Join(f.dir, name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("nebula: file store: %w", err)
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("nebula: file store: %s: %w", name, err)
	}
	return nil
}

// write replaces the file atomically, so a crash never leaves it half written.
func (f *fileStore) write(name string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("nebula: file store: %w", err)
	}
	tmp, err := os.CreateTemp(f.dir, name+".*")
	if err != nil {
		return fmt.Errorf("nebula: file store: %w", err)
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("nebula: file store: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("nebula: file store: %w", err)
	}
	if err := os.Rename(tmp.Name(), filepath.Join(f.dir, name)); err != nil {
		return fmt.Errorf("nebula: file store: %w", err)
	}
	return nil
}

func upsertLease(leases []Lease, lease Lease) []Lease {
	out := slices.Clone(leases)
	for i := range out {
		if out[i].Node == lease.Node {
			out[i] = lease
			return out
		}
	}
	return append(out, lease)
}
