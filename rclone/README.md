# rclone Application

Gives Ergo nodes storage through [rclone](https://rclone.org): S3, GCS, Azure Blob, Google Drive, SFTP, WebDAV and every other backend rclone supports. rclone runs **as a Go library inside the node**. You don't need an rclone binary or an `rclone.conf` on disk; remotes live in rclone's in-memory config.

A **drive** is a remote path known by name on a node. It can be used in two ways:

- **Directly (the default).** Files are read and written straight on the remote. Both APIs are a standard [`io/fs`](https://pkg.go.dev/io/fs) file system with writes added: `Files` reaches a drive through the actors from any node, and `FS` works on a remote on the node itself. No FUSE and no privileges.
- **Mounted.** With a `Path`, the drive is also mounted there through FUSE, so any program on the node uses it as a plain directory. The mount is kept up: one that exits is mounted again. Mounts can be added and removed at run time, also on other nodes.

Credentials stay on the node that owns a drive, as in Ergo's [owning resources](https://docs.ergo.services/basics/application#owning-resources). Other nodes send it requests, and the drive's `Access` says which of them may read and which may write. A node without credentials can even mount another node's drive (see [The ergo backend](#the-ergo-backend)).

## Installation

```bash
go get github.com/paulgrammer/ergo/rclone
```

## Starting

Load and start the rclone application on a **storage** node. Its drive `media` is a bucket, used directly:

```go
import (
    "ergo.services/ergo"
    "ergo.services/ergo/gen"
    "github.com/paulgrammer/ergo/rclone"
)

func main() {
    options := gen.NodeOptions{
        Applications: []gen.ApplicationBehavior{
            rclone.CreateApp(rclone.Options{
                Remotes: map[string]rclone.Remote{
                    "store": {Type: "s3", Params: map[string]string{
                        "provider":          "Other",
                        "endpoint":          "http://rustfs:9000",
                        "access_key_id":     "...",
                        "secret_access_key": "...",
                    }},
                },
                Drives: []rclone.Drive{{
                    Name:   "media",
                    Remote: "store:media", // no Path: used directly
                    // Node names (regexps) that may use it from other nodes.
                    Access: &rclone.Access{Read: []string{"^reader@"}, Write: []string{"^writer@"}},
                }},
            }),
        },
    }
    options.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

    node, _ := ergo.StartNode("storage@storage", options)
    node.Wait()
}
```

Load and start it on a **worker** node that mounts the same bucket as a directory:

```go
rclone.CreateApp(rclone.Options{
    Remotes: map[string]rclone.Remote{"store": store},
    Drives: []rclone.Drive{{
        Name:   "media",
        Remote: "store:media",
        Path:   "/mnt/media",
        // rclone's mount, VFS and global options, by flag name.
        Options: map[string]string{"vfs_cache_mode": "writes", "allow_other": "true"},
    }},
})
```

A node with no drives of its own runs the application with empty `Options`, so it can use other nodes' drives. It needs no credentials.

## Using from actors

`Files` is the files of a drive, through its node's actors. It implements `fs.FS`, `fs.StatFS`, `fs.ReadDirFS`, `fs.ReadFileFS` and `fs.SubFS`, so the standard library works on it (`fs.WalkDir`, `fs.Glob`, `fs.ReadFile`, `http.FS`, `template.ParseFS`, `fstest.TestFS`), plus os-like writes:

```go
// A drive on another node, over Ergo. The drive doesn't have to be mounted.
files := rclone.FilesOn(process, "storage@storage", "media")

err := files.WriteFile("reports/q1.txt", data, 0o644) // parent directories as needed
w, err := files.Create("reports/q2.txt")              // an io.WriteCloser; sent on Close
data, err := files.ReadFile("reports/q1.txt")
f, err := files.Open("reports/q1.txt")                // fs.File with io.ReaderAt and io.Seeker: read in chunks
info, err := files.Stat("reports")
entries, err := files.ReadDir("reports")
err = fs.WalkDir(files, ".", walkFn)
sub, err := fs.Sub(files, "reports")
err = files.Mkdir("archive", 0o755)
err = files.Remove("reports/q1.txt") // a file, or an empty directory

// Errors are *fs.PathError: errors.Is(err, fs.ErrNotExist) for a missing file.

files = rclone.FilesOf(process, "media") // a drive on this node
```

Names are `io/fs` names: slash-separated, relative, `.` for the root. Each call runs in the calling process and waits for the answer; file operations run aside from the mounter actor, so a slow remote doesn't hold it up. Reads come in 1 MiB requests (`FilesChunkSize`). A write is one message, so `Files` suits small and medium files. For large ones, stream with `FS` on the node that has the remote.

`FS` is the same file system on a remote, used on this node with no actor in between. `Create` streams to the remote:

```go
fsys := rclone.NewFS("store:media") // or an on-the-fly remote: ":s3,provider=Other,endpoint='http://host:9000':media"
w, err := fsys.Create("videos/big.mp4")
_, err = io.Copy(w, reader)
err = w.Close()
f, err := fsys.Open("videos/big.mp4")
fsys = fsys.WithContext(ctx) // calls use ctx
```

Both satisfy `rclone.WritableFS`.

Mount drives, on this node or another:

```go
info, err := rclone.MountOn(process, "worker@worker-b", rclone.Drive{
    Name: "media", Remote: "store:media", Path: "/mnt/media",
})
mounts, err := rclone.ListOn(process, "worker@worker-b")
err = rclone.UnmountOn(process, "worker@worker-b", "media")

// The same on this node: Mount, Unmount, List. Monitor subscribes to MountUp / MountDown.
```

A drive added at run time can bring its own remotes in `Drive.Remotes`. They're added for it and removed when it's unmounted, and a remote name already in use is refused.

## Who may do what

The node with a drive decides:

- `Drive.Access` lists, as regexps on node names, which other nodes may **read** (stat, read, list) and which may **write** (write, remove, mkdir, rmdir). A writer may read too. With no `Access`, every node that can reach this one may do both. Processes on the node itself always may.
- `Options.MountFrom` lists the nodes that may mount, unmount and list drives here with `MountOn`/`UnmountOn`/`ListOn`. Nil means every node; an empty list means none.

A refused request fails with an error that says the node `may not` read or write the drive.

## The ergo backend

The application registers an rclone backend named `ergo`. Its storage is a drive on another node: every operation is a request to that node, which does it with its own credentials. So rclone itself, and a mount in particular, can use a drive on a node that has no credentials:

```go
// On worker-b, which has no remotes: mount worker-a's drive "media".
info, err := rclone.Mount(process, rclone.Drive{
    Name:   "media",
    Remote: rclone.DriveRemote("worker@worker-a", "media", ""), // :ergo,node='worker@worker-a',drive='media':
    Path:   "/mnt/media",
})
```

The remote's parameters are `node` (the drive's node), `drive` and, when one process runs several nodes, `from` (the local node to send from). worker-a's `Access` must let worker-b read, and write if it should. Build the string with `DriveRemote`: a `gen.Atom` formatted with `%s` comes out quoted.

## Processes

| Process | Role |
|---|---|
| `rclone_sup` | Supervisor (one-for-one, transient) |
| `rclone_radar` | Reports to the radar application, when `Options.Radar` is set (see Health and metrics) |
| `rclone_mounter` | Owns the drives, the mounts and rclone's config; answers `Mount`/`Unmount`/`List`, `Files` and the ergo backend; publishes `MountUp`/`MountDown` to the `rclone` event |

The application is permanent: if the mounter can't be kept up, the node stops. Stopping the application unmounts everything, once what was written is uploaded.

## Options

| Option | Default | Description |
|---|---|---|
| Remotes | none | Remotes by name: `Type` (the backend) and `Params`. Passwords are given in plain text and obscured the way rclone stores them. |
| Config | none | The text of an `rclone.conf` (remotes from `rclone config`, passwords already obscured) |
| Drives | none | Drives, mounted at start if they have a `Path`, and mounted again if they exit |
| MountFrom | every node | Node names (regexps) that may mount, unmount and list drives here from other nodes. Empty: none. |
| CacheDir / TempDir | rclone's | Where the VFS cache and temporary files go |
| RetryInterval | 5s | Wait before mounting a failed or exited mount again |
| CacheSyncTimeout | 2m | How long an unmount waits for uploads |
| UnmountTimeout | 30s | How long a graceful unmount may take before the mount is detached |
| Radar / RadarInterval | false / 2s | Report health and metrics to the radar application (see Health and metrics) |

| Drive | Description |
|---|---|
| Name | Identifies the drive on its node |
| Remote | `remote:path`, with a remote from Options or `Drive.Remotes`, or an on-the-fly remote |
| Path | Where to mount it. Empty (the default) means the drive is used directly and not mounted. |
| Options | rclone options by flag name (`vfs-cache-mode` or `vfs_cache_mode`): mount (`allow_other`, `uid`, ...), VFS (`vfs_cache_mode`, `dir_cache_time`, `vfs_write_back`, ...) and global (`transfers`, ...), the last for this drive only. Unknown names are refused. |
| ReadOnly | Mount read-only |
| Method | `mount` or `mount2` (FUSE implementation). Default: rclone's choice. |
| Access | Node names (regexps) that may `Read` and `Write` the drive from other nodes. Nil: every node. |
| Remotes | Remotes only this drive uses |

## Health and metrics

With `Radar: true`, the drives are reported to the [radar application](https://docs.ergo.services/extra-library/applications/radar), which must run on the node too, listed before rclone:

```go
Applications: []gen.ApplicationBehavior{
    radar.CreateApp(radar.Options{Port: 9090}),
    rclone.CreateApp(rclone.Options{Radar: true, ...}),
}
```

- **Readiness:** each drive with a `Path` is a signal, `rclone_<name>`, down while the drive isn't mounted, so `/health/ready` answers 503 until every mount is up. A drive unmounted with `Unmount` stops counting. Drives used directly have no signal.
- **Metrics** on `/metrics`, each with radar's `node` label:

| Metric | Type | What |
|---|---|---|
| `rclone_drive_mounted{drive}` | gauge | 1 while the drive is mounted |
| `rclone_drive_uploads{drive}` | gauge | Files written to the mount and not uploaded yet |
| `rclone_file_requests_total{drive,op,result}` | counter | File requests answered for `Files` and the ergo backend; `result` is `ok`, `not_exist`, `error` or `denied` (refused by `Access`) |

## Backends

Like the [rclone CSI driver](https://github.com/veloxpack/csi-driver-rclone), the backends compiled in are chosen with a build tag:

| Build | Backends |
|---|---|
| default | s3, azureblob, b2, box, drive, dropbox, ftp, googlecloudstorage, local, memory, onedrive, sftp, swift, webdav |
| `-tags rclone_all_backends` | every rclone backend |

A remote of a backend that isn't compiled in is refused with a hint to build with `-tags rclone_all_backends`.

## Mounting in a container

Mounting needs Linux and FUSE. In a container:

- the device `/dev/fuse` and `CAP_SYS_ADMIN`;
- on hosts with AppArmor, `apparmor:unconfined`;
- the `fuse3` package, for the kernel's `fusermount3` helper (this isn't rclone);
- `user_allow_other` in `/etc/fuse.conf` for `allow_other`.

Direct use (`Files`, `FS`) needs none of these.

A process that serves a FUSE mount shouldn't open the mount's files itself: Go's runtime poller can end up waiting on a FUSE request that the same process has to answer. Other programs on the node use the mount; the process uses `FS` or `Files`.

## Tests

```bash
go test ./...                                   # anywhere: mounts are faked, files use rclone's memory backend
docker compose -f test/docker-compose.yml run --rm test                         # FUSE and S3 for real, against RustFS
TAGS="integration rclone_all_backends" docker compose -f test/docker-compose.yml run --rm test  # the same with every backend
```

## Examples

Both run with Docker Compose against [RustFS](https://rustfs.com), an S3-compatible store. They live in [`examples/`](examples), one Go module that uses this one.

- [`examples/files`](examples/files): one node writes files, another reads them. Only `storage` has the S3 credentials: it owns the drive, and its `Access` lets `writer@` write and `reader@` read. The `writer` writes a report every few seconds with `FilesOn`. The `reader` reads new ones with `fs.WalkDir` and `fs.ReadFile`, and its one attempt to write is refused. No FUSE and no privileges.

  ```bash
  cd examples/files && docker compose up --build
  ```

- [`examples/drives`](examples/drives): the bucket mounted as `/mnt/media` on two workers. Only `worker-a` has the S3 credentials: it owns the drive, mounts it from its Options, and lets `worker-b` use it. The `controller`, which has no credentials either, mounts worker-a's drive on `worker-b` through the ergo backend with `MountOn`, and reports both workers' mounts. A file written on one worker is read on the other:

  ```bash
  cd examples/drives && docker compose up --build -d
  docker compose exec worker-a sh -c 'echo hello > /mnt/media/hello.txt'
  docker compose exec worker-b cat /mnt/media/hello.txt   # within a few seconds
  ```

## License

MIT, see [LICENSE](../LICENSE).
