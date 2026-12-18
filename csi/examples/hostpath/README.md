# Hostpath

A volume of the [CSI hostpath driver](https://github.com/kubernetes-csi/csi-driver-host-path), written on one worker and read back on another. The driver keeps its volumes as directories on its host and bind-mounts them where it's asked; it stands in for a real storage system.

| Service | What it is |
|---|---|
| `driver` | The hostpath driver, serving the CSI services on `/csi/csi.sock` in the shared volume `csi` |
| `controller` | Keeps the volume registry, and creates the volume `shared` at start. Only `worker@...` nodes may mount it (`Access`). |
| `worker-a` | Mounts `shared` at `/mnt/data/worker-a`, writes `hello.txt`, and unmounts it |
| `worker-b` | Mounts `shared` at `/mnt/data/worker-b` once worker-a let it go, reads `hello.txt` back, and unmounts it |

The volume is single-node-writer, so while one worker has it the controller refuses the other: watch worker-b's log say so, then read the file.

```bash
docker compose up --build
docker compose down -v && rm -rf state mnt
```

The driver mounts in its own container, so the workers share `./state` (staging) and `./mnt` (the targets) with it, with `rshared` mount propagation. That needs a Docker host that allows shared bind mounts there, as Linux does.
