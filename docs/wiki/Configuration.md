# Configuration

KUI reads a YAML file given with `-config path` or `KUI_CONFIG=path`. `${VAR}` in any value is replaced from the environment, so secrets can stay out of the file.

```yaml
listen: ":8080"

clusters:
  - name: production
    brokers: [kafka-1.example.com:9093, kafka-2.example.com:9093]
    readOnly: false            # true: no changes at all, everyone is a viewer here
    tls:
      enabled: true
      caFile: /etc/kui/certs/ca.crt     # optional: system roots otherwise
      certFile: /etc/kui/certs/tls.crt  # optional: client certificate for mTLS
      keyFile: /etc/kui/certs/tls.key
    sasl:
      mechanism: SCRAM-SHA-512          # PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512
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

access:     # see Roles, audit and masking
  defaultRole: producer
masking:
  fields: [password, "card.*"]
auth:       # see Single sign-on
  oidc: { issuerURL: … }
```

## Environment variables

| Variable | Meaning |
| --- | --- |
| `KUI_CONFIG` | Path of the config file |
| `KUI_BROKERS` | Comma-separated brokers: adds a cluster without a config file |
| `KUI_CLUSTER_NAME` | Name of that cluster (default `default`) |
| `KUI_SCHEMA_REGISTRY_URL` | Schema Registry of that cluster |
| `KUI_CONNECT_URL` | Kafka Connect of that cluster |
| `KUI_DEFAULT_ROLE` | `viewer`, `producer` (default) or `admin` |
| `KUI_LISTEN` | Listen address (default `:8080`) |

KUI logs JSON to stdout and serves `/healthz` for probes.
