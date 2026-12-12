# Getting started

## Try it locally with demo data

```sh
git clone https://github.com/victornguen/KUI.git && cd KUI
docker compose up -d --build     # Kafka, Schema Registry, Kafka Connect, ksqlDB and KUI
./compose/seed.sh                # topics, JSON/Avro/Protobuf/MessagePack messages, groups, a connector, users, ACLs, ksqlDB streams
open http://localhost:8080
```

The compose setup makes everyone an admin, lets admins run ksqlDB SQL, turns on field masking for `password` and `card`, samples metrics every 10 seconds and serves Prometheus metrics on http://localhost:9308/metrics. It is meant for a try-out only; JVM heaps are capped, and with demo traffic the stack used about 1.2 GB of Docker memory. The seed script is safe to run again; `docker compose down` starts over.

## Docker against your cluster

```sh
docker run --rm -p 8080:8080 \
  -e KUI_BROKERS=kafka-1:9092,kafka-2:9092 \
  -e KUI_CLUSTER_NAME=dev \
  docker.io/notnu11/kui:latest
```

Add `-e KUI_SCHEMA_REGISTRY_URL=…`, `-e KUI_CONNECT_URL=…` and (after v0.3.2) `-e KUI_KSQLDB_URL=…` for those features. For TLS, SASL, several clusters, a login or roles, mount a config file: see [[Configuration]].

## Kubernetes

```sh
helm install kui oci://ghcr.io/victornguen/charts/kui \
  --set 'clusters[0].name=prod' \
  --set 'clusters[0].brokers[0]=kafka.kafka.svc:9092'
```

`values.yaml` documents every option: `clusters` (passed through as the config file), the login (`sso`, `ldap` or `proxyAuth`), `access`, `masking`, `serdes`, `metrics` (with a Prometheus port), `serviceAccount` for cloud identity, `env` for secrets via `secretKeyRef`, ingress, resources and probes.

Without a login, anyone who reaches KUI can read every topic and gets `access.defaultRole` (producer by default). Keep it on a private network or turn on [[Single sign-on]] or [[LDAP and proxy login]].
