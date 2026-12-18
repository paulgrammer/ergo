# exec Application

Runs commands and shells on Ergo nodes for processes on other nodes. A node defines **named commands** (`"disk": df -h <path>`) that the nodes in each command's `Access` may run. A stricter list, `Anything`, says which nodes may run any command line or open a shell. Output streams back as Ergo messages, with flow control. Input, signals and terminal resizes go the other way, and an interactive shell gets a real terminal (PTY). With the [cri](../cri) application on the node, commands can also run in containers: in a new pod from an image, or in a running container (see Containers).

The access lists work like rclone's: regular expressions on node names, decided by the node that runs the commands.

## Installation

```bash
go get github.com/paulgrammer/ergo/exec
```

exec requires the [cri](../cri) module. Until `cri/v0.1.0` is tagged, this module requires `github.com/paulgrammer/ergo/cri v0.0.0` with `replace github.com/paulgrammer/ergo/cri => ../cri`, which only works inside this repository: **tag cri before releasing exec**, then drop the replace.

## Starting

Load and start the exec application on each node that runs commands:

```go
import (
    "ergo.services/ergo"
    "ergo.services/ergo/gen"
    "github.com/paulgrammer/ergo/exec"
)

func main() {
    options := gen.NodeOptions{
        Applications: []gen.ApplicationBehavior{
            exec.CreateApp(exec.Options{
                Commands: map[string]exec.Command{
                    "uptime": {Argv: []string{"uptime"}}, // every node
                    "disk": {
                        Argv:    []string{"df", "-h"},
                        Args:    `/[A-Za-z0-9/._-]*`, // callers may add a path
                        MaxArgs: 1,
                    },
                    "restart": {
                        Argv:    []string{"systemctl", "restart", "app"},
                        Access:  &exec.Access{Run: []string{"^deploy@"}},
                        Timeout: time.Minute,
                    },
                },
                // Any command, script or shell: ops@ only.
                Anything: &exec.Access{Run: []string{"^ops@"}},
            }),
        },
    }
    node, err := ergo.StartNode("exec@host-a", options)
    if err != nil {
        panic(err)
    }
    node.Wait()
}
```

The calling nodes start the application with empty `Options`. That registers the types the hosts answer with, and runs nothing for anyone else:

```go
exec.CreateApp(exec.Options{})
```

## Running a command

`RunOn` runs a command to its end and returns its exit code and output. A non-zero exit code isn't an error:

```go
r, err := exec.RunOn(process, "exec@host-a", exec.Cmd{Name: "disk", Args: []string{"/var"}})
fmt.Print(string(r.Stdout))   // r.Stderr, r.Code, r.Signal, r.TimedOut, r.Truncated

r, err = exec.RunOn(process, "exec@host-a", exec.Cmd{Argv: []string{"uname", "-a"}})   // needs Anything
r, err = exec.RunOn(process, "exec@host-a", exec.Cmd{Script: "ls /var/log | wc -l"}) // the node's shell, -c
r, err = exec.RunOn(process, "exec@host-a", exec.Cmd{Argv: []string{"wc", "-c"}, Stdin: data})
```

A `Cmd` names exactly one of these:

| Field | Runs | Who may run it |
|---|---|---|
| `Name` (+ `Args`) | a command the node defines, with the arguments its `Args` pattern allows | that command's `Access` (nil: every node) |
| `Argv` | a program and its arguments | `Options.Anything` |
| `Script` | a line run with the node's shell (`-c`) | `Options.Anything` |
| `Shell` | the node's shell itself, usually with `TTY` | `Options.Anything` |

A `Cmd` may also say where it runs, with `Image` or `Container` (see Containers). Neither means the node itself.

Errors to check with `errors.Is`: `exec.ErrAccessDenied`, `exec.ErrUnknownCommand` and `exec.ErrNotRunning`.

## Sessions: streaming, input and shells

`StartOn` starts a command in a **session** that belongs to the calling process. The command's output comes to the process as messages, and the process sends input and control back:

```go
func (a *Ops) HandleMessage(from gen.PID, message any) error {
    switch m := message.(type) {
    case exec.Output:              // m.Data, m.Stderr
        os.Stdout.Write(m.Data)
        exec.Ack(a, m)             // ask for more
    case exec.Exited:              // m.Code, m.Signal, m.Error ("timed out")
        // the session is over, and all its output has arrived
    }
    return nil
}

session, err := exec.StartOn(a, "exec@host-a", exec.Cmd{Shell: true, TTY: true, Rows: 40, Cols: 120})
exec.Write(a, session, []byte("tail -f /var/log/app.log\n"))
exec.Write(a, session, []byte{3})           // Ctrl-C, in a terminal
exec.Resize(a, session, 50, 160)
exec.Signal(a, session, "INT")              // to the command's process group
exec.CloseStdin(a, session)                 // end of input (Ctrl-D in a terminal)
```

- **Flow control.** A session sends `Options.Window` bytes (1 MiB by default) that haven't been acknowledged, then stops reading the command's output until `Ack` comes. A slow caller slows the command down, and its mailbox doesn't fill up. **Acknowledge every `Output`**, or the command stalls once the window is full.
- **Terminals.** With `TTY` the command runs in a pseudo-terminal of `Rows` x `Cols` with `TERM` set. Programs like `top`, `vim` and shells behave as they do over SSH. stdout and stderr then arrive together as stdout. A named command allows a terminal only with `Command.TTY`.
- **Process groups.** Each command leads its own process group, or its own session with a terminal. Signals, the timeout and the cleanup reach what the command started too.
- **The session belongs to its caller.** If the calling process goes away (it exits, or its node disconnects), the command gets SIGTERM, then SIGKILL after `KillGrace`. When a session ends, what's left of its process group is killed. Only the caller, and processes on the node itself, may write to or signal a session.
- **Lines.** With `Cmd.Lines`, each `Output` ends at a line break, so a line never comes in two messages. That's handy for following logs. Only a line longer than 32 KiB is split, and whatever is left when the command ends comes as it is.
- **Tags.** `Cmd.Tag` comes back in every `Output` and `Exited` of the session, and in `SessionInfo`. A process with several sessions can tell them apart without keeping a PID map.
- **Leftovers.** If the command exits but something it started still holds its output open, the session waits 2 seconds for more output, then closes the streams and ends.

`ListOn` shows the sessions on a node: all of them to a node in `Anything` or on the node itself, and only their own to the others. Each `SessionInfo` has the caller, the command, where it runs (`Image`, `Container`), the OS process ID (0 in a container) and the start time.

## Containers

With `Options.Containers`, commands run in containers too, through the [cri](../cri) application, which must run on the node, listed before exec. exec then depends on it; without `Containers` it doesn't, and nodes with no container runtime don't need cri.

```go
Applications: []gen.ApplicationBehavior{
    cri.CreateApp(cri.Options{Pods: []cri.Pod{{Name: "db", Containers: []cri.Container{{Name: "postgres", Image: "postgres:17"}}}}}),
    exec.CreateApp(exec.Options{
        Containers: true,
        Images:     []string{"^docker.io/library/"}, // the images other nodes may name
        Anything:   &exec.Access{Run: []string{"^ops@"}},
        Commands: map[string]exec.Command{
            "psql": {Container: "db/postgres", Argv: []string{"psql", "-U", "app"}, TTY: true,
                Access: &exec.Access{Run: []string{"^dba@"}}},
            "dig":  {Image: "docker.io/library/busybox:1.36", Argv: []string{"nslookup"}, Args: `[a-z0-9.-]+`, MaxArgs: 1},
        },
    }),
},
```

```go
// A command in a new pod from an image, removed afterwards, as `docker run --rm` does.
r, err := exec.RunOn(process, "exec@host-a", exec.Cmd{Image: "docker.io/library/alpine:3.20", Argv: []string{"cat", "/etc/os-release"}})

// A shell in a running container, as `docker exec -it` does: "pod/container", or "pod" for its only container.
session, err := exec.StartOn(process, "exec@host-a", exec.Cmd{Shell: true, Container: "db", Rows: 40, Cols: 120})
```

- **`Image`** makes a pod of its own for the command, with a unique name, from the image (pulled first if the runtime doesn't have it), and removes it with its logs once the session or the run ends. `Argv` replaces the image's entrypoint; `Script` and `Shell` run `/bin/sh`. `Env` and `Dir` set the container's environment and working directory, and `Mounts` (host paths) and `Privileged` apply to it. The command's time limit starts once the pod runs; `RunOn` and `StartOn` wait `DefaultImageWait` (10 minutes) more for the pull.
- **`Container`** runs the command in a running container that cri manages. Its environment and working directory are its own: `Env` and `Dir` are refused.
- **Shells.** `Shell` in a container runs `/bin/sh`, always in a terminal; for another shell, give `Argv` and `TTY`.
- **Who may.** `Image` and `Container` with your own command need `Anything`, as `Argv` does. `Options.Images` (regexps on image references) limits the images other nodes may name; nil means any. A named command's `Image` and `Container` are its own, and its `Access` says who may run it. Processes on the node itself may run anything.
- **Signals.** The CRI has no call to signal a command run in a container. In a terminal, `Signal` writes `INT` and `QUIT` as `^C` and `^\`, which the terminal turns into the signals, as you typing them would. A pod from an image is stopped for `TERM` (SIGTERM, then SIGKILL after `KillGrace`) and killed at once for `KILL`. Other signals, and any signal to a command in a running container without a terminal, are refused, with a warning in the node's log.
- **Time limits and callers that go away** close the stream of a command in a running container: it may go on running in the container, as with `kubectl exec`, though a shell in a terminal gets hung up. A pod from an image is stopped (SIGKILL after `KillGrace`) and removed.
- **Output.** Flow control, `Lines` and `Tag` work as on the node. A pod from an image without a terminal is followed through its log file, from its start, with stdout and stderr apart. With a terminal, the session attaches to the container once it runs: what it writes before that, such as a shell's first prompt, may be missed.
- **Input.** A pod from an image without a terminal takes its input through an attach to its container, made with `StdinOnce`: `CloseStdin`, or the end of a `Run`'s `Stdin`, closes the container's input, and the command reads end of file. In a terminal, `CloseStdin` sends Ctrl-D.

The node running the commands needs what cri needs: the runtime's socket, and its log directory at the same path (see cri's README).

## Who may run what

The node that runs the commands decides:

- A **named command** runs for the nodes in its `Access.Run` (regexps on node names, such as `"^deploy@"`). With no `Access`, every node that can reach this one may run it. Callers can't change its program, working directory or environment. They can only add arguments, and only when `Args` is set: each added argument must match `Args` in full, and there may be at most `MaxArgs` of them. Arguments go straight to the program with no shell in between, so `;` and `$(...)` have no special meaning. The pattern only decides which values are allowed. A `Cmd.Timeout` can lower the command's `Timeout` but never raise it.
- **Any command, script or shell** needs `Options.Anything`. **It's nil by default: then no other node may.** Anything here is root-equivalent for the user the node runs as, so keep the list short and the network closed (Ergo's cookie, and TLS).
- **Processes on the node itself** may always run anything.

**The environment.** A node's environment often holds credentials (`VAULT_TOKEN`, `AWS_SECRET_ACCESS_KEY`...). By default commands don't see them. They get only the variables in `exec.BaseEnv` (`PATH`, `HOME`, `USER`, `LOGNAME`, `SHELL`, `LANG`, `LC_ALL`, `LC_CTYPE`, `TZ`, `TMPDIR`), then `Options.Env`, then the command's `Env` (or, for any command, the `Cmd`'s). `InheritEnv` passes the whole environment.

Each start and run is logged at info level with the caller and the command line. Refusals are logged as warnings. Ergo's Observer shows each session's command, caller, OS process ID and bytes in and out, and the manager's counts.

## Health and metrics

With `Radar: true`, exec reports to [radar](https://docs.ergo.services/extra-library/applications/radar), which serves them on `/metrics` with a `node` label. radar must run on the same node and be listed before exec:

```go
Applications: []gen.ApplicationBehavior{
    radar.CreateApp(radar.Options{Port: 9090}),
    exec.CreateApp(exec.Options{Radar: true, ...}),
},
```

| Metric | Type | Labels |
|---|---|---|
| `exec_commands_total` | counter | `command`: its name, or `*` for a command line, script or shell. `result`: `ok`, `failed` (non-zero exit), `signaled`, `timed_out`, `denied`, `busy` (`MaxSessions` reached) or `error` (it didn't start) |
| `exec_running` | gauge | `kind`: `session` or `run` |

## Processes

| Process | Kind | What it does |
|---|---|---|
| `exec_sup` | supervisor, one-for-one | Restarts the manager |
| `exec_manager` | actor | Checks requests against the options, runs `Run` commands beside itself, and spawns a session for each `Start`, and for each `Run` in a container |
| (unnamed) | actor, linked to the manager | A session: one started command, with its output, input and terminal |
| (unnamed) | actor | Stops or removes a session's pod for it, then ends |

## Options

| Option | Default | Meaning |
|---|---|---|
| `Commands` | | Named commands: `Argv`, `Args` (pattern), `MaxArgs`, `Dir`, `Env`, `Access`, `Timeout`, `TTY`, and `Image` or `Container` (with `Mounts`, `Privileged`) |
| `Anything` | nil (nobody) | The nodes that may run any command line, script or shell |
| `Shell` | `$SHELL`, else `/bin/sh` | The interactive shell, which also runs `Script` with `-c` |
| `Env` | | Added to every command's environment |
| `InheritEnv` | false | Give commands the node's whole environment, not only `BaseEnv` |
| `Window` | 1 MiB | Output a session sends before it waits for `Ack` |
| `MaxSessions` | 64 | Sessions and runs at once |
| `MaxOutput` | 1 MiB | What `Run` keeps of each stream; the rest is dropped and `Truncated` set |
| `RunTimeout` | 1m | A `Run`'s time limit when neither the command nor the `Cmd` gives one. Sessions have no default limit |
| `KillGrace` | 5s | Time between SIGTERM and SIGKILL |
| `Containers` | false | Run commands in containers too (`Cmd.Image`, `Cmd.Container`), through the cri application |
| `Images` | nil (any) | The images other nodes may name in `Cmd.Image` (regexps). Empty: none |
| `Radar` | false | Report metrics to the radar application |

Commands run on Unix nodes (Linux, macOS, BSD). On other systems the application starts, but refuses to run commands.

## Tests

```bash
go test ./...                                             # real processes (sh, cat, sleep) and terminals, over real Ergo connections; a fake CRI runtime for containers
docker compose -f test/docker-compose.yml run --rm test  # containerd for real, in a privileged container
```

The fake runtime is cri's: it serves the CRI over gRPC and streams through the CRI streaming server. The integration test runs busybox commands in pods from the image, with output, exit codes, input (ended by `CloseStdin` too), a timeout and an immediate `KILL`, and opens shells in a running pod and in a pod from the image, with terminal sizes and `^C`.

## Examples

They live in [`examples/`](examples), one Go module that uses this one.

- [`examples/ops`](examples/ops): two hosts, a monitor and a command-line tool, in Docker Compose. Both hosts define `uptime` and `disk` for every node and `top` for `ops@`, and let `ops@` run anything. host-a runs containerd too, with a pod `box`, and a named command `date` in a pod from busybox. The `monitor` runs `uptime` on both hosts every 10 seconds. Its one attempt at a shell line is refused. `ops` is the CLI: it attaches your terminal to a shell on a host or in a container, with Ctrl-C and window resizes passed through, runs command lines (also in containers and images) and named commands, and lists sessions.

  ```bash
  cd examples/ops && docker compose up --build -d
  docker compose logs -f monitor
  docker compose run --rm ops shell -node exec@host-a        # an interactive shell on host-a
  docker compose run --rm ops run -node exec@host-b -- uname -a
  docker compose run --rm ops cmd -node exec@host-b disk /
  docker compose run --rm ops cmd -node exec@host-a -t top    # a named command in a terminal
  docker compose run --rm ops shell -node exec@host-a -container box                                    # a shell in a running container
  docker compose run --rm ops run -node exec@host-a -image docker.io/library/alpine:3.20 -- cat /etc/os-release  # in a new pod
  docker compose down
  ```

## License

MIT, see [LICENSE](../LICENSE).
