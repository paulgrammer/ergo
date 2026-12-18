package csi

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
)

// VolumeRecord is a volume as the controller node keeps it: what List shows,
// and the secrets the plugin calls need.
type VolumeRecord struct {
	Info    VolumeInfo        `json:"info"`
	Secrets map[string]string `json:"secrets,omitempty"`
}

// Store persists the volume registry (on the controller node) and the mount
// table (on every node). The registry is only used by the controller actor
// and the mount table only by the node actor, so an implementation needs no
// more locking than keeping the two apart.
type Store interface {
	LoadVolumes() ([]VolumeRecord, error)
	SaveVolume(v VolumeRecord) error
	DeleteVolume(name string) error
	LoadMounts() ([]MountInfo, error)
	SaveMounts(mounts []MountInfo) error
}

// NewMemoryStore returns a Store that keeps everything in memory: a
// restarted node forgets its volumes and mounts. Fine for tests and
// examples; the same Store given to a restarted application keeps them.
func NewMemoryStore() Store {
	return &memoryStore{volumes: map[string]VolumeRecord{}}
}

type memoryStore struct {
	mu      sync.Mutex
	volumes map[string]VolumeRecord
	mounts  []MountInfo
}

func (m *memoryStore) LoadVolumes() ([]VolumeRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []VolumeRecord
	for _, name := range slices.Sorted(maps.Keys(m.volumes)) {
		out = append(out, cloneRecord(m.volumes[name]))
	}
	return out, nil
}

func (m *memoryStore) SaveVolume(v VolumeRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.volumes[v.Info.Name] = cloneRecord(v)
	return nil
}

func (m *memoryStore) DeleteVolume(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.volumes, name)
	return nil
}

func (m *memoryStore) LoadMounts() ([]MountInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.mounts), nil
}

func (m *memoryStore) SaveMounts(mounts []MountInfo) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mounts = slices.Clone(mounts)
	return nil
}

// cloneRecord copies what the controller changes in place, so the memory
// store doesn't share it.
func cloneRecord(v VolumeRecord) VolumeRecord {
	v.Info.Claims = slices.Clone(v.Info.Claims)
	return v
}

// NewFileStore returns a Store keeping its state as JSON in dir:
// volumes.json (the registry, secrets included) and mounts.json. The
// directory is created with 0700 and the files with 0600.
func NewFileStore(dir string) (Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("csi: file store: %w", err)
	}
	return &fileStore{dir: dir}, nil
}

type fileStore struct {
	// mu guards volumes.json; mounts.json has a single writer.
	mu  sync.Mutex
	dir string
}

func (f *fileStore) LoadVolumes() ([]VolumeRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var volumes []VolumeRecord
	return volumes, f.read("volumes.json", &volumes)
}

func (f *fileStore) SaveVolume(v VolumeRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var volumes []VolumeRecord
	if err := f.read("volumes.json", &volumes); err != nil {
		return err
	}
	i := slices.IndexFunc(volumes, func(r VolumeRecord) bool { return r.Info.Name == v.Info.Name })
	if i < 0 {
		volumes = append(volumes, v)
	} else {
		volumes[i] = v
	}
	return f.write("volumes.json", volumes)
}

func (f *fileStore) DeleteVolume(name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var volumes []VolumeRecord
	if err := f.read("volumes.json", &volumes); err != nil {
		return err
	}
	volumes = slices.DeleteFunc(volumes, func(r VolumeRecord) bool { return r.Info.Name == name })
	return f.write("volumes.json", volumes)
}

func (f *fileStore) LoadMounts() ([]MountInfo, error) {
	var mounts []MountInfo
	return mounts, f.read("mounts.json", &mounts)
}

func (f *fileStore) SaveMounts(mounts []MountInfo) error {
	return f.write("mounts.json", mounts)
}

func (f *fileStore) read(name string, v any) error {
	data, err := os.ReadFile(filepath.Join(f.dir, name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("csi: file store: %w", err)
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("csi: file store: %s: %w", name, err)
	}
	return nil
}

// write replaces the file atomically, so a crash never leaves it half written.
func (f *fileStore) write(name string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("csi: file store: %w", err)
	}
	tmp, err := os.CreateTemp(f.dir, name+".*")
	if err != nil {
		return fmt.Errorf("csi: file store: %w", err)
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("csi: file store: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("csi: file store: %w", err)
	}
	if err := os.Rename(tmp.Name(), filepath.Join(f.dir, name)); err != nil {
		return fmt.Errorf("csi: file store: %w", err)
	}
	return nil
}
