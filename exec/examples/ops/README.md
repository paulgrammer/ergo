# Ops

Commands and shells on Ergo nodes, with a command-line tool that attaches your terminal to a shell on another node.

| Service | What it is |
|---|---|
| `host-a`, `host-b` | Run the exec application. `uptime` and `disk` (`df -h`, with a path) are for every node, `top` is for `ops@`, and only `ops@` may run anything else |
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
docker compose down
```
