# Drives

An S3 bucket (RustFS) mounted as `/mnt/media` on two workers, with FUSE through rclone as a library. A file written on one worker is read on the other.

| Service | What it is |
|---|---|
| `rustfs` | The S3 store |
| `worker-a` | The only node with the S3 credentials. It owns the drive `media`, mounts it at start, and lets `worker-b` use it |
| `worker-b` | No credentials, no mounts of its own |
| `controller` | No credentials either. It mounts worker-a's drive on `worker-b` with `rclone.MountOn`, through the ergo backend, then logs both workers' mounts |

```bash
docker compose up --build -d
docker compose exec worker-a sh -c 'echo hello > /mnt/media/hello.txt'
docker compose exec worker-b cat /mnt/media/hello.txt   # within a few seconds
docker compose down -v
```

The workers need FUSE: `/dev/fuse`, `SYS_ADMIN` and an unconfined AppArmor profile, as the compose file sets.
