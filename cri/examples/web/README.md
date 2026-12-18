# Web

One node that keeps an [nginx](https://nginx.org) pod running, with the pod's port 80 mapped to port 8080 of the host. The pod is in the application's `Options`, so it starts with the node and starts again whenever it exits:

```go
cri.Options{
    Pods: []cri.Pod{{
        Name:       "web",
        Ports:      []cri.Port{{Container: 80, Host: 8080}},
        Containers: []cri.Container{{Name: "nginx", Image: "docker.io/library/nginx:1.27-alpine"}},
    }},
}
```

The node logs the pod's events. Once the pod is up, it fetches the page, then runs `kill 1` in the container with `ExecSync`, which stops nginx: the pod exits, waits out its backoff, starts again, and the node fetches the page again.

```bash
docker compose up --build
curl localhost:8080        # in another terminal: nginx, through two port mappings
docker compose down -v
```

containerd, runc and the CNI plugins run in the node's own container, which is privileged, as a node that runs containers is; its entrypoint starts containerd, then the node. The pods get addresses on a bridge network (`10.88.0.0/16`), and their host ports are mapped by the CNI `portmap` plugin.
