# Vault

Secrets from OpenBao (or Vault) served to nodes that hold no credentials, including short-lived Postgres credentials.

| Service | What it is |
|---|---|
| `openbao`, `postgres` | The secret store, and a database for its dynamic credentials |
| `setup` | Configures OpenBao once with the root token: a KV secret, the database engine (30s leases, 90s at most) and an AppRole that only `owner` gets |
| `owner` | The only node with OpenBao credentials. It serves `app` (an API key) and `db` (Postgres credentials) to `api@` |
| `api` | No credentials. It watches both secrets and connects to Postgres with what `db` holds now, renewed and then replaced before it expires |
| `web` | Not in the secrets' `Access`: refused |

```bash
docker compose up --build -d
docker compose logs -f api web
docker compose exec openbao bao kv put -address=http://localhost:8200 secret/app api_key=second-key   # api logs the new key
docker compose down -v
```
