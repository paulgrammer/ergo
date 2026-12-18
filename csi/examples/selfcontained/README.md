# Self-contained

One node with its CSI plugin inside it. The application starts the [CSI hostpath driver](https://github.com/kubernetes-csi/csi-driver-host-path) as the plugin's `Command`, and starts it again if it exits. There is no driver container, no shared socket and no mount propagation: the node and the plugin share one container, so they see the same paths.

```go
csi.Plugin{
    Name:     "hostpath",
    Endpoint: "/run/csi/hostpath.sock",
    Command:  []string{"/usr/local/bin/hostpathplugin", "--endpoint=unix:///run/csi/hostpath.sock", "--nodeid=storage", ...},
}
```

The node is the controller node and mounts too. Once the plugin is up it creates the volume `notes`, mounts it at `/mnt/notes`, writes `hello.txt`, unmounts it, mounts it again read-only to read the file back (a write is refused), deletes the volume, and exits.

```bash
docker compose up --build
docker compose down
```

The image carries both binaries: the node, and `hostpathplugin` copied from the driver's image. The container is privileged because the driver mounts.
