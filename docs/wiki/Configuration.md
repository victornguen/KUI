# Configuration

KUI reads a YAML file given with `-config path` or `KUI_CONFIG=path`. `${VAR}` in any value is replaced from the environment, so secrets can stay out of the file.

```yaml
listen: ":8080"

clusters:
  - name: production
    brokers: [kafka-1.example.com:9093, kafka-2.example.com:9093]  # an item may hold several, comma separated: ["${KAFKA_BROKERS}"]
    readOnly: false            # true: no changes at all, everyone is a viewer here
    protectedTopics: ["schemas-*"]     # more topics nobody may change (see Topics and brokers)
    tls:
      enabled: true
      caFile: /etc/kui/certs/ca.crt     # optional: system roots otherwise
      certFile: /etc/kui/certs/tls.crt  # optional: client certificate for mTLS
      keyFile: /etc/kui/certs/tls.key
    sasl:
      mechanism: SCRAM-SHA-512          # PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512 | AWS_MSK_IAM | OAUTHBEARER
      username: kui
      password: ${KAFKA_PASSWORD}
    schemaRegistry:                     # optional
      url: https://schema-registry:8081 # several: comma-separated
      username: kui
      password: ${SCHEMA_REGISTRY_PASSWORD}
      tls: { caFile: /etc/kui/certs/ca.crt }
    connect:                            # optional, any number
      - name: main
        url: https://connect:8083
        username: kui
        password: ${CONNECT_PASSWORD}
    ksqldb:                             # optional, see ksqlDB
      url: https://ksqldb:8088
    serdes: []                          # optional, see Message formats

access:     # see Roles, audit and masking
  defaultRole: producer
masking:
  fields: [password, "card.*"]
auth:       # see Single sign-on, LDAP and proxy login
  oidc: { issuerURL: … }
serdes: []  # formats for every cluster, see Message formats
metrics:    # see Metrics
  interval: 30s
```

Unknown keys are errors, so a misspelt setting such as `readonly` stops KUI at start instead of being ignored. [`config.example.yaml`](https://github.com/victornguen/KUI/blob/main/config.example.yaml) shows every option.

## AWS MSK IAM and OAuth

> New in v0.4.0.

```yaml
    tls: {enabled: true}
    sasl:
      mechanism: AWS_MSK_IAM     # port 9098
```

`AWS_MSK_IAM` takes credentials from the AWS default chain: `AWS_*` variables, a profile, IRSA on EKS or the instance role, refreshed before they expire. In Helm, `serviceAccount.create=true` with the `eks.amazonaws.com/role-arn` annotation sets up IRSA.

```yaml
    sasl:
      mechanism: OAUTHBEARER
      oauth:
        tokenURL: https://idp.example.com/oauth2/token
        clientID: kui
        clientSecret: ${KAFKA_OAUTH_CLIENT_SECRET}
        scopes: [kafka]
        extensions: {logicalCluster: lkc-xxxxx, identityPoolId: pool-xxxx}   # Confluent Cloud
```

`OAUTHBEARER` gets tokens with the client credentials grant and renews them before they expire; a token request gives up after 10 seconds.

## Environment variables

| Variable | Meaning |
| --- | --- |
| `KUI_CONFIG` | Path of the config file |
| `KUI_BROKERS` | Comma-separated brokers: adds a cluster without a config file |
| `KUI_CLUSTER_NAME` | Name of that cluster (default `default`) |
| `KUI_SCHEMA_REGISTRY_URL` | Schema Registry of that cluster |
| `KUI_CONNECT_URL` | Kafka Connect of that cluster |
| `KUI_DEFAULT_ROLE` | `viewer`, `producer` (default) or `admin` |
| `KUI_KSQLDB_URL` | ksqlDB of that cluster; `KUI_KSQLDB_BYPASS_MASKING=true` lets admins run SQL |
| `KUI_LISTEN` | Listen address (default `:8080`) |
| `KUI_METRICS_LISTEN` | Prometheus `/metrics` address, e.g. `:9308` |
| `GOMEMLIMIT` | Go memory limit; by default 70% of the container's memory limit |

KUI logs JSON to stdout and serves `/healthz` for probes.

## Limits

KUI keeps its memory bounded on large topics and under many users:

- Reads fetch at most 4 MiB at a time (512 KiB per partition), without a consumer group.
- At most 16 reads run at once. Searches, which can scan far, share 4 of those slots; a search that waits more than 5 seconds for one gets "busy, try again" (503). Plain browsing never waits behind searches.
- In a container, the Go memory limit is 70% of the container's limit unless `GOMEMLIMIT` is set. With the chart's 512 Mi, eight parallel deep searches over a 2-million-message topic plus six page loads peaked at 422 MiB (measured natively with that limit, not in a cluster).
- Live tails, ksqlDB push queries and login attempts have their own caps, described on their pages.
