# KUI

A fast web UI for Apache Kafka in one small container: browse, search, tail and produce messages in JSON, Avro, Protobuf and other formats; watch throughput and consumer lag and reset offsets; manage topics, schemas, connectors, ksqlDB, ACLs and SCRAM users. Sign in with OpenID Connect, LDAP or a login proxy, with roles per cluster, masking of sensitive data and an audit log of every change.

![Messages](../images/messages-headers.png)

## Pages

| | |
| --- | --- |
| [[Getting started]] | Docker Compose with demo data, Docker, Helm |
| [[Configuration]] | Clusters, TLS, SASL (SCRAM, AWS MSK IAM, OAuth), environment variables, limits |
| [[Messages]] | Browse, search, live tail, produce, resend, copy, export |
| [[Message formats]] | Protobuf, Avro, MessagePack, CBOR, numbers and more without a Schema Registry |
| [[Topics and brokers]] | Create, settings, partitions, purge, delete; brokers and their settings |
| [[Consumer groups]] | Lag, members, offset reset |
| [[Metrics]] | Messages per second and lag charts, Prometheus endpoint |
| [[Schema Registry]] | Avro, Protobuf and JSON Schema decoding and encoding; the schema browser |
| [[Kafka Connect]] | Connectors, tasks, settings |
| [[ksqlDB]] | Streams, tables, queries and an SQL editor |
| [[Security]] | ACLs and SCRAM users |
| [[Roles, audit and masking]] | Who may change what, the audit log, hiding sensitive data |
| [[Single sign-on]] | OIDC setup for Keycloak, Okta, Entra ID, Google and others |
| [[LDAP and proxy login]] | A directory login form, or a trusted login proxy |

Pages marked "new after v0.3.2" describe features of the next release; until it is out, build from the `features` branch.

Source, issues and releases: [github.com/victornguen/KUI](https://github.com/victornguen/KUI). Image: `docker.io/notnu11/kui`. Chart: `oci://ghcr.io/victornguen/charts/kui`.
