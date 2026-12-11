# KUI

A fast web UI for Apache Kafka in one small container: browse, search, tail and produce messages; watch consumer lag and reset offsets; manage topics, schemas, connectors, ACLs and SCRAM users. Optional single sign-on through any OpenID Connect provider, roles per cluster and an audit log of every change.

![Messages](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/messages-headers.png)

## Pages

| | |
| --- | --- |
| [[Getting started]] | Docker Compose with demo data, Docker, Helm |
| [[Configuration]] | Clusters, TLS, SASL, Schema Registry, Kafka Connect, environment variables |
| [[Messages]] | Browse, search, live tail, produce, resend, copy, export |
| [[Topics and brokers]] | Create, settings, partitions, purge, delete; brokers and their settings |
| [[Consumer groups]] | Lag, members, offset reset |
| [[Schema Registry]] | Avro, Protobuf and JSON Schema decoding; the schema browser |
| [[Kafka Connect]] | Connectors, tasks, settings |
| [[Security]] | ACLs and SCRAM users |
| [[Roles, audit and masking]] | Who may change what, the audit log, hiding sensitive data |
| [[Single sign-on]] | OIDC setup for Keycloak, Okta, Entra ID, Google and others |

Source, issues and releases: [github.com/victornguen/KUI](https://github.com/victornguen/KUI). Image: `docker.io/notnu11/kui`. Chart: `oci://ghcr.io/victornguen/charts/kui`.
