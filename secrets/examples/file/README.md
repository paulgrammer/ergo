# File

Secrets from an age-encrypted file, with no secret service. One process runs two nodes:

| Node | What it does |
|---|---|
| `keeper@localhost` | Holds a post-quantum age identity and the encrypted file, and serves the secret `db` to `app@` only |
| `app@localhost` | Has neither. It watches `db` on the keeper |

Every few seconds the example rewrites the file with a new password, as an operator would, and `app` logs each new version.

```bash
go run ./file   # from secrets/examples
```
