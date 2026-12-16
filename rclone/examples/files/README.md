# Files

One node writes files, another reads them, through the rclone application's actors, straight on an S3 bucket (RustFS). No FUSE, no privileges, no rclone binary.

| Service | What it is |
|---|---|
| `rustfs` | The S3 store |
| `storage` | The only node with the S3 credentials. It owns the drive `media`. Its `Access` lets `writer@` write and `reader@` read |
| `writer` | Writes a report every few seconds with `rclone.FilesOn` |
| `reader` | Reads new reports with `fs.WalkDir` and `fs.ReadFile`. Its one attempt to write is refused |

```bash
docker compose up --build
docker compose down -v
```
