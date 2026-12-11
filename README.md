# KUI

A fast web UI for browsing, searching and producing Kafka messages. One small container (Go backend plus a React UI), optional single sign-on through any OpenID Connect provider, and a Helm chart.

- **Topics** across any number of clusters, with partitions and approximate message counts.
- **Messages** read from the end, the beginning, an offset or a point in time, without a consumer group and without committing offsets.
- **Search** with a query language: `header.source=billing value.data.amount>100 -key:*`. It supports JSON paths, regular expressions, time ranges and AND/OR/NOT. Search from the end walks newest to oldest and stops once it has enough matches.
- **Produce** messages with a key, headers and a text value (or a null tombstone). Set `readOnly: true` on a cluster to turn it off; every produced message is logged with the user's email.
- **Viewers** for JSON (as a tree, including JSON nested inside strings), XML, JWT and binary data (as a hex dump).
- **Safety:** `token` and `authorization` headers are masked. A JWT keeps its claims but loses its signature.
- **Connectivity:** TLS, mTLS and SASL (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512).
- **SSO** through OIDC: Keycloak, Okta, Auth0, Google, Entra ID, Dex and others. Access can be limited by email, email domain or group.

## Quick start

```sh
docker compose up --build        # Kafka + KUI, open http://localhost:8080
```

Or point the image at an existing cluster:

```sh
docker run -p 8080:8080 -e KUI_BROKERS=broker1:9092,broker2:9092 docker.io/notnu11/kui
```

## Kubernetes (Helm)

```sh
helm install kui oci://ghcr.io/victornguen/charts/kui --version <version> \
  --set 'clusters[0].name=main' --set 'clusters[0].brokers[0]=kafka:9092'
```

From a checkout: `helm install kui ./charts/kui -f my-values.yaml`. Every option is documented in [`charts/kui/values.yaml`](charts/kui/values.yaml). A typical setup with SSO, SASL and ingress:

```yaml
clusters:
  - name: main
    brokers: [kafka-0.kafka:9093]
    tls: { enabled: true }
    sasl: { mechanism: SCRAM-SHA-512, username: kui, password: "${KAFKA_PASSWORD}" }

env:
  - name: KAFKA_PASSWORD
    valueFrom: { secretKeyRef: { name: kafka-kui-user, key: password } }

sso:
  enabled: true
  issuerURL: https://keycloak.example.com/realms/main
  clientID: kui
  clientSecret: change-me # or existingSecret
  redirectURL: https://kui.example.com/auth/callback
  allowedGroups: [kafka-users]

ingress:
  enabled: true
  className: nginx
  hosts: [{ host: kui.example.com, paths: [{ path: /, pathType: Prefix }] }]
  tls: [{ secretName: kui-tls, hosts: [kui.example.com] }]
```

The chart stores the config in a Secret and generates a session secret that stays the same across upgrades. Mount TLS certificates with `extraVolumes` and `extraVolumeMounts`.

## Configuration

KUI reads a YAML file, passed as `-config path` or `KUI_CONFIG=path`. See [`config.example.yaml`](config.example.yaml). `${VAR}` in any value is replaced from the environment, which keeps passwords out of the file.

| Environment variable | Meaning |
| --- | --- |
| `KUI_BROKERS` | Comma-separated brokers. Adds a cluster without a config file |
| `KUI_CLUSTER_NAME` | Name of that cluster (default `default`) |
| `KUI_LISTEN` | Listen address (default `:8080`) |
| `KUI_STATIC_DIR` | Built UI directory (`/ui` in the image) |

## Single sign-on

1. Register a confidential OIDC client at your identity provider:
   - redirect URI: `https://<kui-host>/auth/callback`
   - scopes: `openid email profile`
   - for group checks, add a `groups` claim to the ID token (in Keycloak, a "Group Membership" mapper)
2. Fill in `auth.oidc` in the config, or `sso` in the Helm values. Set `sessionSecret` to a random string of 32 or more characters, the same on every replica.
3. Optionally restrict access with `allowedEmails`, `allowedEmailDomains` or `allowedGroups`.
   - With no list set, every account the provider can authenticate gets in. With a public provider such as Google that means any Google account, so always set a list there.
   - A user who matches any list gets in.
   - Email rules require `email_verified=true`. Entra ID does not send that claim, so set `insecureSkipEmailVerified: true` there.

The login uses the authorization code flow with PKCE, `state` and `nonce`. The session is an HMAC-signed, HttpOnly, SameSite=Lax cookie, and it is `Secure` when the redirect URL is HTTPS. `/auth/logout` clears it and calls the provider's `end_session_endpoint` if it has one. KUI discovers the provider at startup, so it will not start while the issuer URL is unreachable.

Without SSO, anyone who can reach KUI can read every topic. In that case keep it on a private network or behind an authenticating proxy.

## Search syntax

| Example | Meaning |
| --- | --- |
| `error` / `"two words"` | text in key, value or any header (case-insensitive, JWT claims included) |
| `header.source=billing` | exact header value (`header:x` searches any header) |
| `value.data.items.0.id:42` | JSON path contains |
| `value.amount>=100` | numeric comparison on a JSON field |
| `key~"^order-\d+$"` | regular expression |
| `timestamp>=2026-01-01T00:00:00Z` | time range (RFC3339, `YYYY-MM-DD` or unix ms) |
| `partition=2 offset<1000` | partition and offset |
| `value.trace:*` / `-key:*` | field present / absent |
| `a OR (b -c)` | AND by default; OR, NOT or `-`, parentheses |

## Development

```sh
docker compose up -d kafka
KUI_BROKERS=localhost:29092 go run .     # API on :8080
cd ui && pnpm install && pnpm dev        # UI on :5173, proxies /api and /auth to :8080

go test ./...                            # backend
cd ui && pnpm lint && pnpm test          # frontend
```

## Releases

GitHub Actions run tests, lint and the chart lint on every pull request. A push to `main` publishes a multi-arch image tagged `main` and `sha-…`. A `vX.Y.Z` tag publishes the image tags `X.Y.Z`, `X.Y` and `latest`, and pushes the Helm chart `X.Y.Z` to `oci://ghcr.io/<owner>/charts/kui`.

Repository settings (Settings → Secrets and variables → Actions):

| Name | Kind | Value |
| --- | --- | --- |
| `REGISTRY_USERNAME` | secret | registry user |
| `REGISTRY_PASSWORD` | secret | registry password or access token |
| `REGISTRY` | variable | optional, default `docker.io` (e.g. `ghcr.io`, `registry.example.com`) |
| `IMAGE_NAME` | variable | optional, default `notnu11/kui` |

## License

[MIT](LICENSE)
