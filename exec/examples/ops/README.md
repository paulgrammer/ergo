# Ops

Commands and shells on Ergo nodes, with a command-line tool that attaches your terminal to a shell on another node.

| Service | What it is |
|---|---|
| `host-a`, `host-b` | Run the exec application. `uptime` and `disk` (`df -h`, with a path) are for every node, `top` is for `ops@`, and only `ops@` may run anything else |
| | host-a also runs containerd in its (privileged) container, and the cri application with a busybox pod `box`. Commands run in it with `-container box`, and in new pods with `-image`; its named command `date` runs in a pod from busybox |
| `monitor` | Runs `uptime` on both hosts every 10 seconds. Its one attempt at a shell line is refused |
| `ops` | The CLI (you): `shell`, `run`, `cmd` and `list` |

```bash
docker compose up --build -d
docker compose logs -f monitor
docker compose run --rm ops shell -node exec@host-a          # an interactive shell: Ctrl-C, resizes, exit code
docker compose run --rm ops run -node exec@host-b -- uname -a
docker compose run --rm ops cmd -node exec@host-b disk /
docker compose run --rm ops cmd -node exec@host-a disk '/;id'  # refused: the argument doesn't match
docker compose run --rm ops cmd -node exec@host-a -t top     # a named command in a terminal
docker compose run --rm ops list -node exec@host-a
docker compose run --rm ops shell -node exec@host-a -container box   # a shell in the pod box
docker compose run --rm ops shell -node exec@host-a -image docker.io/library/alpine:3.20   # in a new pod, removed after
docker compose run --rm ops run -node exec@host-a -container box -- ps
docker compose run --rm ops cmd -node exec@host-a date
docker compose down -v
```
