# Image

One node with its CSI plugin run from the driver's official image, as a Kubernetes DaemonSet runs it. The [cri application](../../../cri) has containerd run the [CSI hostpath driver](https://github.com/kubernetes-csi/csi-driver-host-path)'s image in the pod `csi-plugin-hostpath`, and keeps it running:

```go
csi.Plugin{
    Name:     "hostpath",
    Endpoint: "/run/csi/hostpath.sock",
    Image:    "registry.k8s.io/sig-storage/hostpathplugin:v1.15.0",
    Args:     []string{"--endpoint=unix:///run/csi/hostpath.sock", "--nodeid=storage", "--statedir=/var/lib/csi-hostpath", ...},
    Paths:    []string{"/mnt", "/var/lib/csi-hostpath"},
}
```

The node is the controller node and mounts too, as in [`selfcontained`](../selfcontained). Once the plugin is up (its image is pulled first) it creates the volume `notes`, mounts it at `/mnt/notes`, writes `hello.txt`, unmounts it, mounts it again read-only to read the file back (a write is refused), deletes the volume, and exits. The pod is removed as the node stops.

```bash
docker compose up --build
docker compose down -v
```

containerd and runc run in the node's own container, which is privileged, as a node that runs containers is; its entrypoint starts containerd, makes the container's mounts shared (`mount --make-rshared /`), then starts the node. The driver's container shares `/run/csi` (the socket), `/var/lib/ergo-csi` (staging) and the `Paths` with the node, with mounts propagating both ways, so the volumes it mounts show in the node. The image is built from the csi module, with the cri module as a second build context.
