package csi

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestStores(t *testing.T) {
	fs, err := NewFileStore(filepath.Join(t.TempDir(), "state"))
	if err != nil {
		t.Fatal(err)
	}
	for name, s := range map[string]Store{"memory": NewMemoryStore(), "file": fs} {
		t.Run(name, func(t *testing.T) {
			if v, err := s.LoadVolumes(); err != nil || len(v) != 0 {
				t.Fatalf("empty store: %v %v", v, err)
			}
			a := VolumeRecord{
				Info: VolumeInfo{
					Name: "a", Plugin: "ebs", ID: "vol-1", Capacity: 1 << 30,
					Capabilities: []Capability{{AccessMode: SingleNodeWriter, FSType: "ext4"}},
					Topology:     []map[string]string{{"zone": "a"}},
					Access:       &Access{Write: []string{"^db@"}},
					Claims:       []Claim{{Node: "db@host", NodeID: "i-1", Target: "/mnt/a", PublishContext: map[string]string{"dev": "/dev/xvdf"}}},
					Created:      time.Now().Truncate(time.Second),
				},
				Secrets: map[string]string{"key": "value"},
			}
			b := VolumeRecord{Info: VolumeInfo{Name: "b", Plugin: "ebs", ID: "vol-2"}}
			for _, r := range []VolumeRecord{a, b} {
				if err := s.SaveVolume(r); err != nil {
					t.Fatal(err)
				}
			}
			a.Info.Claims = nil
			if err := s.SaveVolume(a); err != nil { // replaces
				t.Fatal(err)
			}
			if err := s.DeleteVolume("b"); err != nil {
				t.Fatal(err)
			}
			got, err := s.LoadVolumes()
			if err != nil || len(got) != 1 {
				t.Fatalf("volumes: %+v %v", got, err)
			}
			g := got[0]
			if g.Info.ID != "vol-1" || len(g.Info.Claims) != 0 || g.Secrets["key"] != "value" ||
				g.Info.Topology[0]["zone"] != "a" || g.Info.Access.Write[0] != "^db@" || g.Info.Created.Equal(a.Info.Created) == false {
				t.Errorf("volume: %+v", g)
			}

			mounts := []MountInfo{{Volume: "a", Target: "/mnt/a", State: MountReady, Staging: "/var/lib/ergo-csi/staging/ebs/a"}}
			if err := s.SaveMounts(mounts); err != nil {
				t.Fatal(err)
			}
			m, err := s.LoadMounts()
			if err != nil || len(m) != 1 || m[0].State != MountReady || m[0].Staging != mounts[0].Staging {
				t.Errorf("mounts: %+v %v", m, err)
			}
		})
	}
	info, err := os.Stat(filepath.Join(fs.(*fileStore).dir, "volumes.json"))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("volumes.json: %v %v", info, err)
	}
}
