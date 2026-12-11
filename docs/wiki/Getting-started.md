# Getting started

## Try it locally with demo data

```sh
git clone https://github.com/victornguen/KUI.git && cd KUI
docker compose up -d --build     # Kafka, Schema Registry, Kafka Connect and KUI
./compose/seed.sh                # topics, JSON/Avro/Protobuf messages, groups, a connector, users, ACLs
open http://localhost:8080
```

The compose setup makes everyone an admin and turns on field masking for `password` and `card`. It is meant for a try-out only. The seed script is safe to run again; `docker compose down` starts over.

## Docker against your cluster

```sh
docker run --rm -p 8080:8080 \
  -e KUI_BROKERS=kafka-1:9092,kafka-2:9092 \
  -e KUI_CLUSTER_NAME=dev \
  docker.io/notnu11/kui:latest
```

Add `-e KUI_SCHEMA_REGISTRY_URL=…` and `-e KUI_CONNECT_URL=…` for those features. For TLS, SASL, several clusters, SSO or roles, mount a config file: see [[Configuration]].

## Kubernetes

```sh
helm install kui oci://ghcr.io/victornguen/charts/kui \
  --set 'clusters[0].name=prod' \
  --set 'clusters[0].brokers[0]=kafka.kafka.svc:9092'
```

`values.yaml` documents every option: `clusters` (passed through as the config file), `sso`, `access`, `masking`, `env` for secrets via `secretKeyRef`, ingress, resources and probes.

Without SSO, anyone who reaches KUI can read every topic and gets `access.defaultRole` (producer by default). Keep it on a private network or turn on [[Single sign-on]].
