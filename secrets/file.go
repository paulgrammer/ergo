package secrets

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"filippo.io/age"
)

// FileOptions configures NewFile.
type FileOptions struct {
	// Path of the file: a JSON object of secrets, each an object of string
	// fields, encrypted with age (https://age-encryption.org):
	//
	//	{"db": {"username": "app", "password": "..."}, "api-key": {"value": "..."}}
	//
	//	age-keygen -pq -o key.txt     # a post-quantum identity, age1pq1... recipient
	//	age -r age1pq1... -o secrets.json.age secrets.json
	//
	// A Secret's Path is a key in it. The file is read again when it changes.
	Path string
	// Identity is the age identity that decrypts it ("AGE-SECRET-KEY-PQ-1..."),
	// or IdentityFile a file of identities, as age-keygen writes.
	Identity     string
	IdentityFile string
}

// NewFile returns a Backend reading an age-encrypted JSON file. It needs no
// service, so it suits small deployments and tests.
func NewFile(o FileOptions) (Backend, error) {
	if o.Path == "" {
		return nil, errors.New("secrets: file: Path is required")
	}
	text := o.Identity
	if o.IdentityFile != "" {
		b, err := os.ReadFile(o.IdentityFile)
		if err != nil {
			return nil, fmt.Errorf("secrets: file: identity: %w", err)
		}
		text = string(b)
	}
	ids, err := age.ParseIdentities(strings.NewReader(text))
	if err != nil {
		return nil, fmt.Errorf("secrets: file: identity: %w", err)
	}
	return &fileBackend{path: o.Path, identities: ids}, nil
}

type fileBackend struct {
	path       string
	identities []age.Identity

	mu      sync.Mutex
	modTime time.Time
	size    int64
	secrets map[string]map[string]string
}

func (f *fileBackend) Fetch(ctx context.Context, path string) (Fetched, error) {
	secrets, err := f.load()
	if err != nil {
		return Fetched{}, err
	}
	data, ok := secrets[path]
	if ok == false {
		return Fetched{}, ErrNotFound
	}
	return Fetched{Data: data}, nil
}

// load decrypts the file, or returns what it held if it hasn't changed.
func (f *fileBackend) load() (map[string]map[string]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, err := os.Stat(f.path)
	if err != nil {
		return nil, fmt.Errorf("secrets: file: %w", err)
	}
	if f.secrets != nil && st.ModTime().Equal(f.modTime) && st.Size() == f.size {
		return f.secrets, nil
	}
	raw, err := os.ReadFile(f.path)
	if err != nil {
		return nil, fmt.Errorf("secrets: file: %w", err)
	}
	r, err := age.Decrypt(bytes.NewReader(raw), f.identities...)
	if err != nil {
		return nil, fmt.Errorf("secrets: file: decrypt %s: %w", f.path, err)
	}
	plain, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("secrets: file: decrypt %s: %w", f.path, err)
	}
	var secrets map[string]map[string]string
	if err := json.Unmarshal(plain, &secrets); err != nil {
		return nil, fmt.Errorf("secrets: file: %s: %w", f.path, err)
	}
	f.secrets, f.modTime, f.size = secrets, st.ModTime(), st.Size()
	return secrets, nil
}

// WriteFile encrypts secrets to path for the age recipients, in the format
// NewFile reads, replacing the file atomically. Use post-quantum recipients
// ("age1pq1...", from age-keygen -pq or age.GenerateHybridIdentity); older
// X25519 ones ("age1...") work too.
func WriteFile(path string, secrets map[string]map[string]string, recipients ...string) error {
	rs, err := age.ParseRecipients(strings.NewReader(strings.Join(recipients, "\n")))
	if err != nil {
		return fmt.Errorf("secrets: recipients: %w", err)
	}
	if len(rs) == 0 {
		return errors.New("secrets: WriteFile needs a recipient")
	}
	plain, err := json.Marshal(secrets)
	if err != nil {
		return err
	}
	var out bytes.Buffer
	w, err := age.Encrypt(&out, rs...)
	if err != nil {
		return err
	}
	if _, err := w.Write(plain); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, out.Bytes(), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
