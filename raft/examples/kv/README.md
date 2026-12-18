# KV

A replicated key-value store on three nodes: the raft application's built-in store, in one group `kv`. Each node keeps its log in a volume and serves a small HTTP API. Any node answers for the whole store: writes go through the leader, and reads see every write that completed before them.

| Service | What it is |
|---|---|
| `kv1`, `kv2`, `kv3` | The group's three voters, with the HTTP API on ports 9081, 9082 and 9083 |

| Request | What it does |
|---|---|
| `GET /kv/{key}` | The value (its revision in `X-Revision`), or 404 |
| `PUT /kv/{key}` | Writes the request body; returns the revision |
| `DELETE /kv/{key}` | Removes the key |
| `GET /keys?prefix=p` | The keys under `p`, as JSON |
| `GET /watch?prefix=p` | A line per write under `p`, as it is applied |
| `GET /status` | The group as this node sees it: leader, term, indexes, members |

```bash
docker compose up --build -d
curl -X PUT --data hello localhost:9081/kv/greeting
curl localhost:9083/kv/greeting                 # hello, from another node
curl -N 'localhost:9083/watch?prefix=app/' &    # follow the writes under app/
curl -X PUT --data one localhost:9082/kv/app/a
```

## Stopping the leader

```bash
curl -s localhost:9081/status | grep Leader     # say "kv@kv1"
docker compose stop kv1
curl -s localhost:9082/status | grep Leader     # another node leads, within a couple of seconds
curl localhost:9082/kv/greeting                 # hello: nothing committed is lost
curl -X PUT --data two localhost:9083/kv/app/b  # writes go on with two nodes of three
docker compose start kv1
curl localhost:9081/kv/app/b                    # two: the old leader caught up
```

Stop two nodes and the last one refuses writes (`503`, no leader): a majority is needed. Start one again and the store carries on.

```bash
docker compose down -v
```
