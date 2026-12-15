package rclone

import (
	"context"
	"strings"
	"testing"

	"github.com/rclone/rclone/cmd/mountlib"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/vfs/vfscommon"
)

func TestParseOptions(t *testing.T) {
	o, err := parseOptions(Drive{ReadOnly: true, Options: map[string]string{
		"--vfs-cache-mode": "writes", // flag spelling
		"allow_other":      "true",
		"transfers":        "8",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if o.vfs["vfs_cache_mode"] != "writes" || o.vfs["read_only"] != "true" ||
		o.mount["allow_other"] != "true" || o.global["transfers"] != "8" {
		t.Errorf("sorted options: %+v", o)
	}

	var mountOpt mountlib.Options
	if err := setOptions(mountlib.OptionsInfo, o.mount, &mountOpt); err != nil || mountOpt.AllowOther == false {
		t.Errorf("mount options: %v %+v", err, mountOpt)
	}
	var vfsOpt vfscommon.Options
	if err := setOptions(vfscommon.OptionsInfo, o.vfs, &vfsOpt); err != nil ||
		vfsOpt.CacheMode != vfscommon.CacheModeWrites || vfsOpt.ReadOnly == false {
		t.Errorf("vfs options: %v cache mode %v read only %v", err, vfsOpt.CacheMode, vfsOpt.ReadOnly)
	}

	for _, bad := range []map[string]string{{"no_such_option": "1"}, {"daemon": "true"}} {
		if _, err := parseOptions(Drive{Options: bad}); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
	var vfsBad vfscommon.Options
	if err := setOptions(vfscommon.OptionsInfo, map[string]string{"vfs_cache_mode": "sometimes"}, &vfsBad); err == nil {
		t.Error("a bad option value accepted")
	}
}

func TestRemotes(t *testing.T) {
	ctx := context.Background()
	names, err := addRemotes(ctx, map[string]Remote{
		"opt-mem":  {Type: "memory"},
		"opt-sftp": {Type: "sftp", Params: map[string]string{"host": "example.com", "user": "u", "pass": "secret"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { removeRemotes(names) })
	if v, _ := config.LoadedData().GetValue("opt-sftp", "pass"); v == "" || v == "secret" {
		t.Errorf("password not obscured: %q", v)
	}
	if _, err := addRemotes(ctx, map[string]Remote{"opt-mem": {Type: "memory"}}); err == nil {
		t.Error("a remote replaced")
	}
	if _, err := addRemotes(ctx, map[string]Remote{"opt-x": {Type: "nosuchbackend"}}); err == nil ||
		strings.Contains(err.Error(), "-tags rclone_all_backends") == false {
		t.Errorf("unknown backend: %v", err)
	}
	if config.LoadedData().HasSection("opt-x") {
		t.Error("a failed remote left behind")
	}

	loaded, err := loadConfig("# remotes\n[opt-ini]\ntype = memory\n\n[opt-ini2]\ntype = local\n")
	if err != nil || len(loaded) != 2 {
		t.Fatalf("loadConfig: %v %v", loaded, err)
	}
	if v, _ := config.LoadedData().GetValue("opt-ini2", "type"); v != "local" {
		t.Errorf("ini value: %q", v)
	}
	removeRemotes(loaded)
	if config.LoadedData().HasSection("opt-ini") {
		t.Error("removeRemotes left a remote")
	}
	if _, err := loadConfig("type = memory\n"); err == nil {
		t.Error("a key outside a section accepted")
	}
}

func TestValidate(t *testing.T) {
	ok := Drive{Name: "a", Remote: "r:bucket", Path: "/mnt/a"}
	for name, o := range map[string]Options{
		"no name":        {Drives: []Drive{{Remote: "r:", Path: "/mnt/a"}}},
		"no remote path": {Drives: []Drive{{Name: "a", Remote: "r", Path: "/mnt/a"}}},
		"relative path":  {Drives: []Drive{{Name: "a", Remote: "r:", Path: "mnt/a"}}},
		"same name":      {Drives: []Drive{ok, {Name: "a", Remote: "r:", Path: "/mnt/b"}}},
		"same path":      {Drives: []Drive{ok, {Name: "b", Remote: "r:", Path: "/mnt/a/"}}},
		"bad option":     {Drives: []Drive{{Name: "a", Remote: "r:", Path: "/mnt/a", Options: map[string]string{"x": "1"}}}},
		"remote no type": {Remotes: map[string]Remote{"r": {}}},
		"remote name":    {Remotes: map[string]Remote{"r:x": {Type: "memory"}}},
	} {
		if err := validate(o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := validate(Options{Drives: []Drive{ok}}); err != nil {
		t.Error(err)
	}
}
