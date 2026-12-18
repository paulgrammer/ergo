package cni

import (
	"bytes"
	"flag"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
)

var update = flag.Bool("update", false, "rewrite the golden files")

// The configuration for a subnet, as testdata/05-ergo.conflist has it.
func TestConflist_Golden(t *testing.T) {
	o := applyDefaults(Options{ClusterCIDR: testCluster})
	got := conflist(o, netip.MustParsePrefix("10.244.3.0/24"))
	golden := filepath.Join("testdata", ConfFile)
	if *update {
		if err := os.WriteFile(golden, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(got, want) == false {
		t.Errorf("configuration\n%s\nwant\n%s", got, want)
	}
}

// writeConf replaces the file whole, leaves nothing else in the directory,
// and leaves a file that says the same alone.
func TestConflist_Write(t *testing.T) {
	o := applyDefaults(Options{ClusterCIDR: testCluster, ConfDir: filepath.Join(tempDir(t), "net.d")})
	path := filepath.Join(o.ConfDir, ConfFile)
	if err := writeConf(o, netip.MustParsePrefix("10.244.3.0/24")); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o644 {
		t.Errorf("mode %v", st.Mode())
	}
	before := st.ModTime()
	if err := writeConf(o, netip.MustParsePrefix("10.244.3.0/24")); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(path); st.ModTime() != before {
		t.Error("the same configuration was written again")
	}
	if err := writeConf(o, netip.MustParsePrefix("10.244.9.0/24")); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(path)
	if bytes.Contains(b, []byte("10.244.9.0/24")) == false || bytes.Contains(b, []byte(`"gateway": "10.244.9.1"`)) == false {
		t.Errorf("not rewritten for the new subnet:\n%s", b)
	}
	entries, _ := os.ReadDir(o.ConfDir)
	if len(entries) != 1 {
		t.Errorf("left in the directory: %v", entries)
	}
}
