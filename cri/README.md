# CRI Application

Makes an Ergo node a small kubelet. The application talks to a container runtime, [containerd](https://containerd.io) or [CRI-O](https://cri-o.io), over the Kubernetes [Container Runtime Interface](https://kubernetes.io/docs/concepts/architecture/cri/) (CRI): the gRPC API the kubelet itself uses. The node runs **pods** from images, keeps them running, runs commands in them and reads their logs, for actors on this node or others.

- A pod is a group of containers sharing a network, as in Kubernetes. The runtime gives it an address on its **CNI** network when it creates the pod's sandbox, so pods get networking, and host ports, without the application touching CNI.
- Pods in `Options` start with the node and are kept running. Pods started at run time with `Run` live as long as the application.
- Other applications build on it: [csi](../csi) can run official CSI driver images, and [exec](../exec) can run commands in images and open shells in containers.

## Installation

```bash
go get github.com/paulgrammer/ergo/cri
```

Until `cri/v0.1.0` is tagged, a module in this repository that uses it requires `github.com/paulgrammer/ergo/cri v0.0.0` with `replace github.com/paulgrammer/ergo/cri => ../cri`, as the examples do. The replace goes once the tag exists.

## Starting

```go
import (
    "ergo.services/ergo"
    "ergo.services/ergo/gen"
    "github.com/paulgrammer/ergo/cri"
)

func main() {
    options := gen.NodeOptions{
        Applications: []gen.ApplicationBehavior{
            cri.CreateApp(cri.Options{
                // containerd's socket, the default. CRI-O: unix:///var/run/crio/crio.sock
                Endpoint: "unix:///run/containerd/containerd.sock",
                Pods: []cri.Pod{{
                    Name:  "web",
                    Ports: []cri.Port{{Container: 80, Host: 8080}},
                    Containers: []cri.Container{{
                        Name:   "nginx",
                        Image:  "docker.io/library/nginx:1.27-alpine",
                        Memory: 128 << 20,
                        Mounts: []cri.Mount{{HostPath: "/srv/www", ContainerPath: "/usr/share/nginx/html", ReadOnly: true}},
                    }},
                }},
                Registries: map[string]cri.Auth{"ghcr.io": {Username: "bot", Password: "..."}},
            }),
        },
    }
    node, _ := ergo.StartNode("web@host1", options)
    node.Wait()
}
```

The runtime checks happen in the background: the node starts even if the runtime is down, and the pods start once it is up.

## Using from actors

Pods, on this node or another:

```go
info, err := cri.Run(process, cri.Pod{
    Name: "job",
    Containers: []cri.Container{{Name: "main", Image: "docker.io/library/busybox:1.36", Command: []string{"sh", "-c", "echo hi"}}},
})                                                    // returns once its containers are started
info, err = cri.RunOn(process, "worker@host2", pod)   // on another node
pods, err := cri.List(process)
info, err = cri.Get(process, "job")                   // State, IP, containers, exit codes, restarts
lines, err := cri.Logs(process, "job", "", 100)       // the last 100 lines; "" is the pod's only container
err = cri.Stop(process, "job")                        // SIGTERM, SIGKILL after StopTimeout; kept, with its logs
err = cri.StopWithTimeout(process, "job", 0)          // SIGKILL at once (or SIGTERM, SIGKILL after the timeout given)
err = cri.Remove(process, "job")                      // stopped, and removed with its logs
```

Each has an `...On` variant for another node, as `RunOn`, `StopOn`, `StopWithTimeoutOn`, `LogsOn`. The runtime counts the timeout in whole seconds, rounded up.

`Run` pulls the images the pod needs (see `PullPolicy`), creates its sandbox, then creates and starts its containers. If a step fails, what was made is removed and the error is returned. Running a pod again with the same spec returns it as it is while it runs; a pod that exited or was stopped is removed and run anew; a pod of the same name with another spec is refused with `ErrExists`.

Images:

```go
img, err := cri.Pull(process, "ghcr.io/org/app:v2")  // with the credentials in Options.Registries
images, err := cri.Images(process)
```

Commands in a running container:

```go
res, err := cri.ExecSync(process, "web", "nginx", []string{"nginx", "-t"}, 10*time.Second)
// res.Stdout, res.Stderr, res.ExitCode: an exit code other than 0 is no error
```

Streams, on the local node only. A `Stream` is a Go value holding a connection and pipes: it can't be sent to another node, so a process serving other nodes carries the data itself.

```go
// A shell, with a terminal.
s, err := cri.Exec(process, "web", "nginx", []string{"/bin/sh"}, cri.StreamOptions{Stdin: true, TTY: true, Rows: 24, Cols: 80})
go io.Copy(os.Stdout, s.Stdout)     // with a terminal, stderr comes on Stdout too
io.WriteString(s.Stdin, "ls /\n")
s.Resize(40, 120)
code, err := s.Wait()               // the exit code; err if it isn't known
s.Close()                           // ends the stream, before the process exits

// The main process of a container (created with Stdin to send it input;
// with StdinOnce too, closing s.Stdin closes the container's input).
s, err = cri.Attach(process, "repl", "", cri.StreamOptions{Stdin: true})

// A container's output from its log file, stdout and stderr apart, until it exits.
s, err = cri.Follow(process, "job", "")
```

| Stream | |
|---|---|
| `Stdin io.WriteCloser` | The process's input, with `StreamOptions.Stdin`; closing it closes the input |
| `Stdout io.Reader` | Its output, and with a terminal its errors too |
| `Stderr io.Reader` | Its errors; nil with a terminal |
| `Resize(rows, cols uint16) error` | Changes the terminal's size |
| `Wait() (code int, err error)` | Waits for the exit code: the command's for `Exec`, the container's for `Attach` and `Follow` |
| `Done() <-chan struct{}` | Closed once the process exited or the stream ended |
| `Close() error` | Ends the stream; `Wait` then returns `ErrClosed` |

Read `Stdout` and `Stderr` until they end, as with the pipes of `os/exec`: the process waits while what it wrote isn't read. `Exec` and `Attach` connect to the runtime's streaming server, with websocket (the v5 protocol, which can close the process's input) or SPDY when the server doesn't offer it, which is the case of containerd and CRI-O today. `Follow` reads the container's CRI log file instead: it needs no connection, and keeps stdout and stderr apart, which suits a one-off pod with no input and no terminal. The CRI has no call to signal a process run with `Exec`: closing its stream doesn't stop it, and with a terminal, `^C` written to `Stdin` does what it does in a terminal.

The runtime and events:

```go
rt, err := cri.Runtime(process)      // Name, Version, Up, Conditions, and whether events are followed
pods, err := cri.Monitor(process)    // then, in HandleEvent:
func (a *MyActor) HandleEvent(ev gen.MessageEvent) error {
    switch e := ev.Message.(type) {
    case cri.PodStarted:    // e.Info: PodInfo; also after each container restart
    case cri.PodExited:     // e.Name, e.Container, e.Code, e.Reason ("Completed", "Error", "OOMKilled")
    case cri.PodRestarting: // e.Name, e.Container, e.Backoff; e.Error for a pod that couldn't start
    case cri.PodStopped:    // e.Name
    case cri.PodRemoved:    // e.Name
    case cri.RuntimeUp:     // e.Info: RuntimeInfo
    case cri.RuntimeDown:
    }
    return nil
}
```

Errors match their sentinel with `errors.Is`, also from another node: `ErrNotRunning` (no application on the node, or it stopped before it answered), `ErrNotFound` (no such pod or container, or it doesn't run), `ErrImageRefused`, `ErrNotAllowed`, `ErrRuntimeDown` and `ErrExists`.

## Restarts

A container that exits is started again as its pod's `RestartPolicy` says: `Always` (the default for `Options.Pods`), `OnFailure` (an exit code other than 0), or `Never` (the default for `Run`). It is restarted in the same sandbox, so the pod keeps its address, after a backoff that starts at `RetryInterval` and doubles up to `MaxBackoff`; it starts over once the container has run longer than `MaxBackoff`. If the sandbox is gone, as after the runtime lost it, the whole pod starts again. A pod from `Options` that can't start, say because its image can't be pulled, is tried again with the same backoff.

Exits are followed through the runtime's event stream (`GetContainerEvents`) when it has one, with a slow poll for what the events miss; otherwise containers are polled every `RetryInterval`.

## Labels and restarts of the node

Every sandbox and container the application creates is labelled:

| Label | Value |
|---|---|
| `ergo.services/managed` | `true` |
| `ergo.services/node` | the node's name |
| `ergo.services/pod` | the pod's name |
| `ergo.services/container` | the container's name (containers) |
| `ergo.services/spec` | a hash of the pod's spec (sandboxes) |

When the application starts, and whenever the runtime comes back, it lists the sandboxes labelled with its node. A pod from `Options` whose sandbox still runs with all its containers, and with the same spec, is **adopted**: it goes on running, untouched. Every other sandbox of the node is stopped and removed, with its logs: pods from `Run` don't outlive the application (they are also removed when it stops), and a pod whose spec changed starts anew. Sandboxes of other nodes sharing the runtime are left alone.

## Who may do what

- `Options.ManageFrom` lists, as regexps on node names, the other nodes that may run, stop and remove pods, run commands in them, read their logs and pull images here. Nil means every node that connected; an empty list means none. Listing pods and images, and `RuntimeOn`, is open to every node.
- `Options.Images` lists, as regexps on image references, the images other nodes may run and pull. Nil means any. Processes on the node itself may run any image.

A refused request fails with `ErrNotAllowed` or `ErrImageRefused`, and an error that says why.

## Processes

| Process | Role |
|---|---|
| `cri_sup` | Supervisor (one-for-one, transient) |
| `cri_pods` | Owns the pods: starts, restarts, stops and removes them, adopts or cleans up after a restart, follows container exits; answers the requests; publishes the `cri` event |
| `cri_runtime` | Checks the runtime's version and status every `RetryInterval`, for `RuntimeUp` and `RuntimeDown` |
| `cri_radar` | Reports to the radar application, when `Options.Radar` is set (see Health and metrics) |

Runtime calls run in goroutines, so the actors keep answering while an image is pulled; operations on one pod run one at a time, in the order they came. The application is permanent: if its actors can't be kept up, the node stops.

## Options

| Option | Default | Description |
|---|---|---|
| Endpoint | `unix:///run/containerd/containerd.sock` | The runtime's CRI socket. CRI-O: `unix:///var/run/crio/crio.sock` |
| Pods | none | Pods started with the application and kept running (restart policy `Always` by default) |
| Registries | none | Credentials for pulls, by registry host (`docker.io`, `ghcr.io`, `registry.local:5000`): `Username` and `Password`, `IdentityToken` or `RegistryToken` |
| Images | any | Image references (regexps) other nodes may run and pull. Empty: none. |
| ManageFrom | every node | Node names (regexps) that may manage pods here from other nodes. Empty: none. |
| Namespace | `ergo` | The pods' namespace in the runtime |
| LogDir | `/var/log/pods` | The containers' log files, as `<namespace>_<pod>_<uid>/<container>/<attempt>.log`. `Logs` and `Follow` read them, so the node must see them at the same path as the runtime. |
| StopTimeout | 10s | Time a container has to exit after SIGTERM, before SIGKILL |
| RetryInterval | 2s | How often the runtime is checked; the first restart backoff; the poll interval without events |
| MaxBackoff | 5m | Bound on the restart backoff |
| CallTimeout | 1m | Bound on each runtime call, other than pulls |
| PullTimeout | 10m | Bound on an image pull |
| Radar / RadarInterval | false / 2s | Report health and metrics to the radar application (see Health and metrics) |

| Pod | Description |
|---|---|
| Name | Letters, digits, `-`, `_` and `.`, up to 63 |
| Containers | The containers, started in order |
| RestartPolicy | `Always`, `OnFailure` or `Never` |
| HostNetwork, HostPID, HostIPC | Share the host's namespaces instead of the pod's own |
| Hostname | The host name, without HostNetwork. Default: the pod's name |
| Ports | `{Container, Host, Protocol, HostIP}`: host ports mapped by the CNI `portmap` plugin, without HostNetwork |
| DNS | `{Servers, Searches, Options}` for resolv.conf. Default: the host's |
| Labels | Added to the sandbox's and containers' labels |

| Container | Description |
|---|---|
| Name, Image | The container's name in its pod, and its image reference |
| PullPolicy | `IfNotPresent` (default), `Always` or `Never` |
| Command, Args, Env, WorkingDir | Replace the image's entrypoint, command, add to its environment (`KEY=value`), replace its working directory |
| Mounts | `{HostPath, ContainerPath, ReadOnly, Propagation}`, propagation `private` (default), `host-to-container` or `bidirectional` (privileged containers only) |
| Devices | `{HostPath, ContainerPath, Permissions}`, permissions `rwm` by default |
| Privileged, Capabilities | All capabilities and devices, or capabilities added (`NET_ADMIN`, ...) |
| User | The user ID the process runs as |
| TTY, Stdin | A terminal, and an input kept open for `Attach` |
| StdinOnce | With Stdin: the input closes when the first `Attach` that sends input closes its `Stdin`, and stays closed. The process reads the end of its input, as `cat` does |
| CPU, Memory | Limits: cores (0.5 is half a core) and bytes; 0 is none |

## Health and metrics

With `Radar: true`, the runtime and the pods are reported to the [radar application](https://docs.ergo.services/extra-library/applications/radar), which must run on the node too, listed before cri:

```go
Applications: []gen.ApplicationBehavior{
    radar.CreateApp(radar.Options{Port: 9090}),
    cri.CreateApp(cri.Options{Radar: true, ...}),
}
```

- **Readiness:** the runtime is a signal, `cri_runtime`, down while it doesn't answer or isn't ready; each pod in `Options.Pods` is one too, `cri_<pod>`, down while none of its containers runs. `/health/ready` answers 503 until they are all up.
- **Metrics** on `/metrics`, each with radar's `node` label:

| Metric | Type | What |
|---|---|---|
| `cri_runtime_up` | gauge | 1 while the runtime answers and is ready |
| `cri_pods_running` | gauge | Pods with a container running |
| `cri_containers_running` | gauge | Containers running |
| `cri_restarts_total{pod}` | counter | Container restarts |
| `cri_calls_total{method,result}` | counter | Calls to the runtime; `result` is `ok` or the gRPC code, like `NotFound` or `Unavailable` |

## Running the runtime

The node talks to the runtime over its socket, and needs to see the runtime's files at the same paths in two cases: `LogDir`, for `Logs` and `Follow`, and the streaming server's address, which containerd binds to `127.0.0.1` by default, for `Exec` and `Attach`. Run the node on the host, or in a container that shares the host's network and `/var/log/pods`, or with the runtime in the node's own container, as the integration test and the example do: a privileged container with containerd, runc and the CNI plugins, its cgroups set up for nested containers, `/var/lib/containerd` on a volume (overlay snapshots don't nest in overlayfs), and a bridge network for the pods ([`test/containerd`](test/containerd)).

Without the CNI configuration (`/etc/cni/net.d`), the runtime reports `NetworkReady` false and only pods with `HostNetwork` start; the conditions are in `RuntimeInfo.Conditions`.

## Limitations

- Log files aren't rotated: the kubelet rotates them, the runtimes don't. A pod that writes a lot for a long time fills `LogDir`; `Logs` reads the current container's file in full.
- No probes (liveness, readiness), init containers, volumes other than host paths, or Kubernetes objects: pods are what the CRI offers.
- Exec'd processes can't be signalled, and they go on running when their stream is closed, as with `kubectl exec`.

## Tests

```bash
go test ./...                                             # anywhere: a fake CRI runtime on a unix socket, real Ergo nodes
docker compose -f test/docker-compose.yml run --rm test  # containerd for real, in a privileged container
```

The fake serves the CRI over gRPC, keeps sandboxes and containers in memory, and streams `Exec` and `Attach` through the CRI streaming server (`k8s.io/cri-streaming`). The integration test pulls busybox, runs a pod and reads its logs, runs commands with `ExecSync` and an interactive shell with a terminal, attaches to a container, lets a pod restart after it exits, reaches a pod through its address and a host port on the bridge network, and removes the pods.

## Examples

[`examples/web`](examples/web) is one node keeping an nginx pod running, with a host port. It logs the pod's events, fetches the page, kills nginx with `ExecSync` and shows the restart. containerd runs in the node's container. The examples are one Go module, in [`examples/`](examples), that uses this one.

```bash
cd examples/web && docker compose up --build
```

## License

MIT, see [LICENSE](../LICENSE).
