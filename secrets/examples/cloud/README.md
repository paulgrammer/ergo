# Cloud

Secrets from AWS Secrets Manager, Google Secret Manager and Azure Key Vault, running on emulators, served to a node without cloud credentials.

| Service | What it is |
|---|---|
| `moto`, `gcp`, `lowkey-vault` | The emulators: AWS, Google, Azure |
| `seed` | Plays the operator: creates a `db` secret in each manager, then puts a new password into one of them every 8 seconds |
| `owner` | The only node that talks to the managers, built with `-tags secrets_cloud`. It serves `aws-db`, `gcp-db` and `azure-db` to `app@` |
| `app` | No credentials. It logs each new version as the owner picks it up |

```bash
docker compose up --build
docker compose down
```

Against the real services, drop the emulator endpoints and the `Emulator` options, and the SDKs' usual credentials apply.
