# secrets Application

Gives Ergo nodes secrets that only one node has the credentials for. That node, the **owner**, holds the credentials for HashiCorp Vault, OpenBao, a cloud secret manager, or an age-encrypted file. It reads the secrets and hands them to the nodes each secret's `Access` allows. The other nodes ask for a secret by name. They never see a token, a path or a cloud key, and they learn about each new version.

It's the credential model of Ergo's [owning resources](https://docs.ergo.services/basics/application#owning-resources), applied to secrets. The owner also takes care of leases: Vault's dynamic secrets, such as database credentials, are renewed while they can be and replaced when they can't.

## Installation

```bash
go get github.com/paulgrammer/ergo/secrets
```

## Starting

Load and start the secrets application on the **owner**. Here it serves an API key from Vault's KV store, and short-lived Postgres credentials from Vault's database engine, to the `api@` nodes only:

```go
import (
    "ergo.services/ergo"
    "ergo.services/ergo/gen"
    "github.com/paulgrammer/ergo/secrets"
)

func main() {
    vault, err := secrets.NewVault(secrets.VaultOptions{
        Address: "https://vault:8200",
        AppRole: &secrets.VaultAppRole{RoleID: roleID, SecretID: secretID}, // or Token / TokenFile
    })
    if err != nil {
        panic(err)
    }
    onlyAPI := &secrets.Access{Read: []string{"^api@"}}

    options := gen.NodeOptions{
        Applications: []gen.ApplicationBehavior{
            secrets.CreateApp(secrets.Options{
                Backends: map[string]secrets.Backend{"vault": vault},
                Secrets: []secrets.Secret{
                    {Name: "app", Backend: "vault", Path: "secret/data/app", Access: onlyAPI},
                    {Name: "db", Backend: "vault", Path: "database/creds/app", Access: onlyAPI},
                },
            }),
        },
    }
    node, err := ergo.StartNode("owner@localhost", options)
    if err != nil {
        panic(err)
    }
    node.Wait()
}
```

The other nodes start the application with empty `Options`, so it registers the types the owner answers with. They hold no backends and no credentials:

```go
secrets.CreateApp(secrets.Options{})
```

## Using from actors

```go
// From the owner, over Ergo. The first call waits for the secret's first fetch.
v, err := secrets.GetFrom(process, "owner@localhost", "db")
user, password := v.Get("username"), v.Get("password")

// The same, and subscribe the process to the owner's Changed events.
v, err = secrets.WatchGet(process, "owner@localhost", "db")

// What the owner serves to this node (only the secrets it may read), with
// version, fetch time, expiry and the last error.
infos, err := secrets.List(process, "owner@localhost")

// On the owner itself.
v, err = secrets.Get(process, "db")
```

A `Value` has the secret's `Name`, `Version` and `Data` (its fields), plus `FetchedAt` and `ExpiresAt` (zero when there's no lease).

Errors to check with `errors.Is`:

- `secrets.ErrNotFound`: the owner has no secret by that name, or the backend has nothing at the path.
- `secrets.ErrAccessDenied`: the secret's `Access` doesn't include this node. Asking again won't help.
- `secrets.ErrNotRunning`: the application doesn't run on the node asked.

### Watching

`Watch` and `WatchGet` subscribe to the owner's `secrets` event. A `secrets.Changed` arrives in `HandleEvent` each time a secret gets a new version. It also arrives when a refresh fails, with `Error` set, and when the secret recovers:

```go
func (a *API) HandleEvent(message gen.MessageEvent) error {
    ch, ok := message.Message.(secrets.Changed)
    if ok == false || ch.Error != "" {
        return nil // a failed refresh: the value we have still stands
    }
    v, err := secrets.GetFrom(a, "owner@localhost", ch.Name)
    // ... use the new value
    return nil
}
```

`Changed` carries the name and version, **never the value**. Ergo can't limit who subscribes to an event, so values only travel in answers to `Get`, after `Access` has been checked. A watcher fetches the value again. A node that may not read the secret only learns that its version changed. With several owners, `Event(node)` gives each owner's event to tell them apart.

## Who may read what

The owner decides, per secret:

- `Secret.Access.Read` lists node names as regular expressions (`"^api@"`, `"^worker-[0-9]+@"`). Those nodes may read the secret, and `List` shows it to them.
- With no `Access`, every node that can reach the owner may read it.
- Processes on the owner itself always may.

Consumers name a secret and never its `Backend` or `Path`. Moving a secret to another backend or path changes only the owner's configuration.

## Refreshing and leases

The owner holds each secret in memory and keeps it current:

- **Secrets without a lease** (KV, cloud managers, files) are read again every `RefreshInterval`. A new version, or new data, publishes `Changed`. For a Vault KV v2 secret, `Version` is its KV version. For AWS it's the `VersionId`. For GCP and Azure it's the version name. Otherwise it's a hash of the data.
- **Leased secrets** (Vault dynamic secrets, such as `database/creds/...`) are renewed at two thirds of their lease. Once Vault grants less than a third of the original lease, because the lease nears its `max_ttl`, the owner fetches new credentials ahead of the old ones expiring. `ExpiresAt` tells the consumer how long the value lasts.
- **A failed fetch** keeps the last good value and is retried every `RetryInterval`. Consumers get `Changed` with `Error` set.
- **Revoking:** with `RevokeOnStop`, leases are revoked when the application stops. It's off by default, because other nodes may still be using the credentials.

Fetches and renewals run beside the keeper actor, so a slow backend doesn't hold up `Get`.

## Backends

| Backend | Constructor | Path | Build tag |
|---|---|---|---|
| HashiCorp Vault, OpenBao | `NewVault(VaultOptions)` | `secret/data/app` (KV v2, the latest version), `kv/app` (KV v1), `database/creds/role`, and any other read path | none |
| age-encrypted file | `NewFile(FileOptions)` | a key in the file | none |
| AWS Secrets Manager | `NewAWS(AWSOptions)` | the secret's name or ARN (the current version) | `secrets_aws` |
| Google Secret Manager | `NewGCP(GCPOptions)` | the secret's name, `name@5` for a version (default `latest`) | `secrets_gcp` |
| Azure Key Vault | `NewAzure(AzureOptions)` | the secret's name, `name@version` | `secrets_azure` |

Build with `-tags secrets_cloud` for all three cloud backends. Without their tags the cloud SDKs aren't compiled in, and their constructors return an error that names the missing tag.

A secret's fields come from the backend. Vault returns them as they are. For the cloud managers and files, a JSON object of strings becomes the fields, and any other value becomes the single field `value`.

**Vault and OpenBao:** authenticate with a `Token`, a `TokenFile` (read at start, e.g. one Vault Agent writes), or an `AppRole`. An AppRole token is fetched when it's first needed and again when Vault answers 403. `Namespace`, `CACert` and `InsecureSkipVerify` are also there. The token's policy needs `read` on the paths, and `update` on `sys/leases/renew` (and `sys/leases/revoke` with `RevokeOnStop`).

**Cloud managers:** credentials come from the SDK's usual chain (environment, instance or workload identity) unless the options give them. `Endpoint` points AWS or GCP at an emulator. For the GCP and Azure emulators, also set `Emulator`: GCP then uses plain gRPC without credentials, and Azure accepts the emulator's self-signed certificate and sends it a placeholder token. It's for tests only.

**Encrypted file:** one JSON object, `{"name": {"field": "value"}}`, encrypted with [age](https://age-encryption.org). Use a post-quantum key (`age-keygen -pq`, a recipient starting with `age1pq1`). The identity is given inline or as a file, and the file is decrypted again when it changes on disk. `WriteFile` writes one:

```go
err := secrets.WriteFile("secrets.json.age", map[string]map[string]string{
    "db": {"username": "app", "password": "..."},
}, "age1pq1...")

file, err := secrets.NewFile(secrets.FileOptions{
    Path:         "secrets.json.age",
    IdentityFile: "/run/keys/owner.age", // AGE-SECRET-KEY-PQ-1...
})
```

Or use the age CLI: `age -r age1pq1... -o secrets.json.age secrets.json`.

Any type that implements `Backend` (`Fetch`) works as a backend. Implement `Leaser` (`Renew`, `Revoke`) as well for leases.

## Processes

| Process | Kind | What it does |
|---|---|---|
| `secrets_sup` | supervisor, one-for-one | Restarts the keeper |
| `secrets_keeper` | actor | Holds the secrets. Answers `Get` and `List`, refreshes and renews, and publishes the `secrets` event |

## Options

| Option | Default | Meaning |
|---|---|---|
| `Backends` | | Backends by name. Their credentials stay on this node |
| `Secrets` | | The secrets this node serves: `Name`, `Backend`, `Path`, `Access`, and an optional per-secret `RefreshInterval` |
| `RefreshInterval` | 5m | How often a secret without a lease is read again |
| `RetryInterval` | 5s | How long a failed fetch waits before it's tried again |
| `FetchTimeout` | 30s | Limit for one fetch or renewal |
| `RevokeOnStop` | false | Revoke the leases when the application stops |

## Tests

```bash
go test ./...                                              # anywhere: fake backends, real Ergo nodes
docker compose -f test/docker-compose.yml run --rm test    # every backend against a server or an emulator
```

The integration tests run Vault and OpenBao (KV, AppRole, dynamic Postgres credentials), and the cloud managers on emulators: [moto](https://github.com/getmoto/moto) for AWS, [gcp-secret-manager-emulator](https://github.com/blackwell-systems/gcp-secret-manager-emulator) for Google and [Lowkey Vault](https://github.com/nagyesta/lowkey-vault) for Azure.

## Examples

They live in [`examples/`](examples), one Go module that uses this one.

- [`examples/file`](examples/file): no secret service. One process runs two nodes. `keeper@` holds a post-quantum age identity and an encrypted file, and serves `db` to `app@` only. The example rewrites the file with a new password every few seconds, and `app` logs each new version.

  ```bash
  cd examples && go run ./file
  ```

- [`examples/vault`](examples/vault): OpenBao and Postgres in Docker Compose. `setup` configures OpenBao with the root token: a KV secret, the database engine with a 30-second lease and a 90-second maximum, and an AppRole that only the `owner` gets. `api` has no credentials. It watches `app` and `db` on the owner and connects to Postgres with whatever `db` holds now. Its credentials are renewed, then replaced before they expire. `web` isn't in the secrets' `Access`, and is refused.

  ```bash
  cd examples/vault && docker compose up --build -d
  docker compose logs -f api web
  docker compose exec openbao bao kv put -address=http://localhost:8200 secret/app api_key=second-key   # api logs the new key
  docker compose down -v
  ```

- [`examples/cloud`](examples/cloud): AWS Secrets Manager, Google Secret Manager and Azure Key Vault, run on their emulators (moto, gcp-secret-manager-emulator, Lowkey Vault). The `owner`, built with `-tags secrets_cloud`, is the only node that talks to them. It serves `aws-db`, `gcp-db` and `azure-db` to `app@`. `seed` acts as the operator: it creates the secrets, then puts a new password into one manager every 8 seconds. `app` has no credentials, and logs each new version as the owner picks it up.

  ```bash
  cd examples/cloud && docker compose up --build
  ```

## License

MIT, see [LICENSE](../LICENSE).
