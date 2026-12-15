# KUI

A fast web UI for Kafka: browse, search, tail and produce messages in JSON, Avro, Protobuf and more; watch throughput and consumer lag; manage topics, replicas, offsets, schemas, connectors, ksqlDB, ACLs, quotas and users. One small container (Go backend plus a React UI), login through OpenID Connect, LDAP or a login proxy, roles with an audit log, and a Helm chart.

- **Topics** across any number of clusters, with partitions and approximate message counts.
- **Messages** read from the end, the beginning, an offset or a point in time, without a consumer group and without committing offsets.
- **Live tail:** new messages stream in as they arrive, filtered by the same search.
- **Search** with a query language: `header.source=billing value.data.amount>100 -key:*`. It supports JSON paths, regular expressions, time ranges and AND/OR/NOT. Search from the end walks newest to oldest and stops once it has enough matches.
- **Produce** messages in a VS Code-like editor (JSON, XML, text) to any partition, encoded with a Schema Registry subject or the topic's format; edit and resend a message, copy one to another topic byte for byte, or export results as JSON.
- **Formats** without a registry, per topic: Protobuf from `.proto` files or descriptor sets, Avro from schema files, MessagePack, CBOR, numbers, UUIDs, hex and base64, decoded for reading and search and encoded for producing. Any other format through a decoder plugin: a small HTTP service in any language ([Message formats](docs/wiki/Message-formats.md)).
- **Metrics** without JMX: messages per second per topic, lag per group over time, busiest topics and leader skew, plus an optional Prometheus endpoint.
- **Consumer groups:** members, lag per partition, offset reset (earliest, latest, a time, an offset, or shift by N) and delete.
- **Topics:** create with settings, edit settings, add partitions, move replicas between brokers or change the replication factor (and cancel a move), purge messages, delete; partitions with leaders, replicas and in-sync replicas, sizes, and the groups consuming each topic.
- **Brokers:** controller, racks, disk use, partition leadership and every broker setting; under-replicated and offline partitions at a glance.
- **Schema Registry:** Avro, Protobuf and JSON Schema messages are decoded to JSON for viewing, searching and masking, and encoded when producing; browse subjects and versions, set compatibility, register and delete schemas.
- **Kafka Connect:** connectors across Connect clusters with state and failed tasks, error traces, settings (secrets masked), create, pause, resume, restart and delete.
- **ksqlDB:** streams, tables and persistent queries; an SQL editor for statements and pull or push queries (admins, after an operator opts in).
- **Addons:** your own pages in the cluster menu, such as a request and reply client for a service behind a topic. They use KUI's API, login and roles, and can send the user's own OIDC token in a header ([Addons](docs/wiki/Addons.md)).
- **Security:** ACLs (list, create, delete), SCRAM users (create, change password, delete) and client quotas (byte rates, request time, connection rates).
- **Roles and audit:** none, viewer, producer and admin per cluster from login groups or emails, or from an access plugin of yours; every change is logged with the user.
- **Viewers** for JSON (as a tree, including JSON nested inside strings), XML, JWT and binary data (as a hex dump).
- **Masking:** headers and JSON fields you choose are hidden everywhere: list, search, export. A JWT keeps its claims but loses its signature.
- **Connectivity:** TLS, mTLS and SASL (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, AWS MSK IAM, OAUTHBEARER).
- **Login:** OIDC (Keycloak, Okta, Auth0, Google, Entra ID, Dex and others), LDAP or Active Directory, or headers from a login proxy (oauth2-proxy, Authelia, Pomerium). Access can be limited by email, email domain or group.
- **Bounded memory:** capped fetches and concurrent scans, and a Go memory limit derived from the container's, so deep searches on large topics do not take KUI down.

Screenshots and guides for every page: [docs/wiki](docs/wiki/Home.md) (also on the [project wiki](https://github.com/victornguen/KUI/wiki)).

## Quick start

```sh
docker compose up --build        # Kafka, Schema Registry, Connect, ksqlDB and KUI: http://localhost:8080
./compose/seed.sh                # optional demo data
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

The chart stores the config in a Secret and generates a session secret that stays the same across upgrades. Mount TLS certificates with `extraVolumes` and `extraVolumeMounts`. `initContainers` and `extraContainers` add containers to the pod (for example one that copies addon files, or a decoder plugin as a sidecar), and `extraObjects` adds objects such as an Istio VirtualService.

## Configuration

KUI reads a YAML file, passed as `-config path` or `KUI_CONFIG=path`. See [`config.example.yaml`](config.example.yaml). `${VAR}` in any value is replaced from the environment, which keeps passwords out of the file.

| Environment variable | Meaning |
| --- | --- |
| `KUI_BROKERS` | Comma-separated brokers. Adds a cluster without a config file |
| `KUI_CLUSTER_NAME` | Name of that cluster (default `default`) |
| `KUI_LISTEN` | Listen address (default `:8080`) |
| `KUI_STATIC_DIR` | Built UI directory (`/ui` in the image) |
| `KUI_SCHEMA_REGISTRY_URL` | Schema Registry of that cluster |
| `KUI_CONNECT_URL` | Kafka Connect of that cluster |
| `KUI_KSQLDB_URL` | ksqlDB of that cluster; `KUI_KSQLDB_BYPASS_MASKING=true` lets admins run SQL |
| `KUI_METRICS_LISTEN` | Prometheus `/metrics` address, e.g. `:9308` |
| `KUI_DEFAULT_ROLE` | `none` (needs a login), `viewer`, `producer` (default) or `admin`: see Roles |

Unknown keys in the config are errors, so a misspelt setting stops KUI at start instead of being ignored. AWS MSK IAM, OAUTHBEARER, message formats (`serdes`), `metrics` and resource limits: see the [Configuration](docs/wiki/Configuration.md), [Message formats](docs/wiki/Message-formats.md) and [Metrics](docs/wiki/Metrics.md) pages.

## Login

KUI has three login modes; set one. Without any, the UI is open.

### Single sign-on (OIDC)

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

### LDAP and login proxies

`auth.ldap` shows a login form and checks the password against a directory: KUI searches the user as a service account, reads the groups, and binds as the user, over LDAPS or StartTLS, with failed logins throttled. `auth.proxy` trusts a user (and optional groups) header from a login proxy such as oauth2-proxy or Authelia, only on connections from `trustedProxies`. Details: [LDAP and proxy login](docs/wiki/LDAP-and-proxy-login.md).

Without a login, anyone who can reach KUI can read every topic and gets `access.defaultRole`. In that case keep it on a private network.

## Roles and audit log

| Role | May |
| --- | --- |
| `viewer` | browse topics, messages, groups and brokers |
| `producer` | also produce, resend and copy messages |
| `admin` | also create, change, purge and delete topics; reset offsets and delete groups; manage schemas, connectors, ACLs and SCRAM users |

`access.defaultRole` (default `producer`) applies to everyone without a login and to users matching no rule, so admin actions stay off until you opt in. Rules give a role to signed-in users by email, email domain or group, on clusters matching glob patterns; a user gets the highest matching role. Roles are resolved at login, so a changed rule applies at the next login. `defaultRole: none` keeps out everyone no rule names. When roles live in a system of your own, `access.plugin` asks a service of yours for them at login and every minute, with the user's OIDC access token: see the wiki page [Roles, audit and masking](https://github.com/victornguen/KUI/wiki/Roles,-audit-and-masking#access-plugin). `readOnly: true` on a cluster makes everyone a viewer there, and internal topics (hidden from the list by default) can never be changed: `__…` and `_…` names (`_schemas`, `_confluent-*`, ksqlDB's `_confluent-ksql-*`), Kafka Connect storage topics (`connect-configs`, `connect-offsets`, `connect-status` and similar), and any `protectedTopics` glob set on the cluster. Writing them would bypass the admin role, since a record there is a schema or a connector. Secret-looking JSON fields in those topics are masked when read.

```yaml
access:
  defaultRole: viewer
  rules:
    - { role: admin, groups: [kafka-admins] }
    - { role: producer, clusters: ["dev-*", "staging"], emailDomains: [example.com] }
```

Every change attempt, allowed or not, is logged as JSON: `{"msg":"audit","user":"alice@example.com","method":"DELETE","path":"/api/v1/clusters/dev/topics/orders","status":204}`.

## Masking

```yaml
masking:
  headers: [token, authorization, "x-api-.*"] # header names, regular expressions
  fields: [password, "card.*"]                # JSON field names at any depth
```

Masking happens on the server before anything leaves it, and search sees masked data too, so it cannot be used to probe a hidden value. JSON inside string fields is masked as well. Without a `masking` block, `token` and `authorization` headers are masked. "Copy to topic" copies the original bytes on the server, so it works with masked messages without revealing them.

## Schema Registry and Kafka Connect

```yaml
clusters:
  - name: production
    brokers: [kafka-1:9093]
    schemaRegistry:
      url: https://schema-registry:8081   # several: comma-separated
      username: kui                       # optional basic auth
      password: ${SCHEMA_REGISTRY_PASSWORD}
      tls: { caFile: /etc/kui/certs/ca.crt }
    connect:
      - name: main
        url: https://connect:8083
        username: kui
        password: ${CONNECT_PASSWORD}
```

Messages in the Confluent wire format (a zero byte and a 4-byte schema ID) are decoded with the schema they name; other formats can be set per topic with `serdes`. The decoded JSON is what search and masking see. Producing can encode with a subject (Avro, Protobuf, JSON Schema with validation), and "edit and resend" reuses the subject the message was decoded with; a message with masked fields cannot be resent. "Copy to topic" sends the original bytes.

Connector settings whose names look secret (`password`, `secret`, `token`, `key`, `jaas`, `auth`, …) and passwords inside URLs are shown as `******`, also in error traces. Saving settings that still contain `******` keeps the stored secret, unless a URL, host or other endpoint setting changed: then the secret must be typed again, so it cannot be sent to another server. Deleting schemas is a soft delete.

## ksqlDB

```yaml
clusters:
  - name: production
    ksqldb:
      url: https://ksqldb:8088
      bypassMasking: false   # true: admins may run SQL
```

The ksqlDB page lists streams, tables and persistent queries. ksqlDB reads topics with its own credentials, so KUI's masking cannot hold inside it (a renamed column shows a hidden field); running SQL therefore needs `bypassMasking: true` on the cluster and the admin role. Push queries stop after 10 seconds, 100 rows or 8 MiB and are closed in ksqlDB. See [ksqlDB](docs/wiki/ksqlDB.md).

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
