#!/usr/bin/env bash
# Demo data for the local try-out: topics, JSON, Avro and Protobuf messages,
# a lagging consumer group, a connector, SCRAM users and ACLs, ksqlDB streams.
# Run after `docker compose up -d --build`, from any directory. Running it
# again does nothing once the demo topics exist.
set -euo pipefail
# curl -f: stop on the first failed API call rather than seed half the data.
curl() { command curl -f "$@"; }
cd "$(dirname "$0")/.."
KUI=${KUI:-http://localhost:8080}
API="$KUI/api/v1/clusters/local"
JSON='Content-Type: application/json'
kafka() { docker compose exec -T kafka /opt/kafka/bin/"$@"; }

# wait_for URL NAME: up to 3 minutes, as Kafka and Connect start slowly.
wait_for() {
  for _ in $(seq 1 90); do
    curl -s "$1" >/dev/null 2>&1 && return 0
    sleep 2
  done
  echo "$2 did not come up: check docker compose logs" >&2
  exit 1
}
wait_for "$API/topics" "KUI or Kafka"
# empty TOPIC: true when the topic holds no messages yet, so a rerun skips it.
# A new topic can take a moment to show up in the metadata, hence the wait.
empty() {
  wait_for "$API/topics/$1" "topic $1"
  command curl -s "$API/topics/$1" | python3 -c 'import json, sys; sys.exit(sum(p["high"] for p in json.load(sys.stdin)["topic"]["partitions"]) > 0)'
}

topic() { # 409: it exists already
  command curl -s -o /dev/null -X POST -H "$JSON" "$API/topics" -d "{\"name\":\"$1\",\"partitions\":$2,\"replicationFactor\":-1}"
}
topic orders 3
topic payments 2
topic customers-avro 2
topic shipments-proto 1
topic orders-dlq 1
topic telemetry 2
topic sensor-stats 1
topic ping 1 # the example addon writes here

if empty orders; then
echo "producing JSON messages..."
# An unsigned demo JWT: the masking keeps its claims and hides the rest.
TOKEN='eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJjaGVja291dC1zZXJ2aWNlIiwic2NvcGUiOiJvcmRlcnMud3JpdGUifQ.c2lnbmF0dXJl'
statuses=(new paid shipped delivered cancelled)
for i in $(seq 1 60); do
  status=${statuses[$((i % 5))]}
  amount=$(( (i * 37) % 500 + 10 )).$(( i % 100 ))
  body=$(printf '{"key":"order-%d","value":"{\\"id\\":%d,\\"customer\\":\\"customer-%d\\",\\"status\\":\\"%s\\",\\"amount\\":%s,\\"items\\":[{\\"sku\\":\\"SKU-%d\\",\\"qty\\":%d}]}","headers":[{"key":"source","value":"checkout"},{"key":"authorization","value":"Bearer %s"},{"key":"trace-id","value":"trace-%04d"}]}' \
    "$i" "$((1000 + i))" "$((i % 9))" "$status" "$amount" "$((i % 12))" "$((i % 3 + 1))" "$TOKEN" "$i")
  curl -s -o /dev/null -X POST -H "$JSON" "$API/topics/orders/messages" -d "$body"
done
for i in $(seq 1 30); do
  curl -s -o /dev/null -X POST -H "$JSON" "$API/topics/payments/messages" \
    -d "{\"key\":\"payment-$i\",\"value\":\"{\\\"order\\\":$((1000 + i)),\\\"method\\\":\\\"card\\\",\\\"card\\\":{\\\"number\\\":\\\"4111 1111 1111 $(printf %04d "$i")\\\",\\\"holder\\\":\\\"Demo User\\\"}}\",\"headers\":[{\"key\":\"source\",\"value\":\"payments-gateway\"}]}"
done

fi

if empty telemetry; then
echo "producing Protobuf (from a .proto file) and MessagePack messages..."
# KUI encodes them with the formats set in compose/kui.yaml (serdes).
devices=(boiler-1 boiler-2 chiller-1 pump-7)
for i in $(seq 1 24); do
  device=${devices[$((i % 4))]}
  curl -s -o /dev/null -X POST -H "$JSON" "$API/topics/telemetry/messages" -d "$(printf \
    '{"key":"%08d-0000-4000-8000-%012d","keySerde":true,"valueSerde":true,"value":"{\\"device\\":\\"%s\\",\\"temperature_c\\":%d.%d,\\"battery_pct\\":%d,\\"at\\":\\"2026-06-01T10:%02d:00Z\\",\\"labels\\":{\\"site\\":\\"plant-%d\\"}}"}' \
    "$i" "$i" "$device" "$((40 + i % 30))" "$((i % 10))" "$((100 - i * 3))" "$i" "$((i % 2 + 1))")"
done
for i in $(seq 1 12); do
  curl -s -o /dev/null -X POST -H "$JSON" "$API/topics/sensor-stats/messages" -d "$(printf \
    '{"key":"%d","keySerde":true,"valueSerde":true,"value":"{\\"sensor\\":%d,\\"min\\":%d,\\"max\\":%d,\\"ok\\":true}"}' \
    "$i" "$i" "$((i * 2))" "$((i * 5))")"
done
fi

wait_for http://localhost:28081/subjects "Schema Registry"
if empty customers-avro; then
echo "producing Avro and Protobuf messages..."
python3 - <<'PY' > /tmp/kui-customers.jsonl
import json
names = ["Alice", "Bob", "Carol", "Dave", "Erin", "Frank", "Grace", "Heidi"]
for i in range(24):
    n = names[i % 8]
    print(json.dumps({"id": 1000 + i, "name": n, "email": n.lower() + "@example.com",
                      "tier": ["FREE", "PRO", "ENTERPRISE"][i % 3], "password": "demo-%d" % i,
                      "signup": {"string": "2026-0%d-1%dT10:00:00Z" % (1 + i % 9, i % 10)} if i % 3 else None}))
PY
docker compose exec -T schema-registry kafka-avro-console-producer --bootstrap-server kafka:9092 --topic customers-avro \
  --property schema.registry.url=http://localhost:8081 \
  --property value.schema='{"type":"record","name":"Customer","namespace":"demo","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"},{"name":"email","type":"string"},{"name":"tier","type":{"type":"enum","name":"Tier","symbols":["FREE","PRO","ENTERPRISE"]}},{"name":"password","type":"string"},{"name":"signup","type":["null","string"],"default":null}]}' \
  < /tmp/kui-customers.jsonl >/dev/null 2>&1
python3 - <<'PY' > /tmp/kui-shipments.jsonl
import json
for i in range(12):
    print(json.dumps({"id": "SHP-%03d" % i, "order_id": 2000 + i, "carrier": ["DHL", "UPS", "FedEx"][i % 3],
                      "weight_kg": 1.5 + i, "items": [{"sku": "SKU-%d" % (i * 3 + k), "qty": k + 1} for k in range(1 + i % 3)]}))
PY
docker compose exec -T schema-registry kafka-protobuf-console-producer --bootstrap-server kafka:9092 --topic shipments-proto \
  --property schema.registry.url=http://localhost:8081 \
  --property value.schema='syntax = "proto3"; package demo; message Shipment { string id = 1; int64 order_id = 2; string carrier = 3; double weight_kg = 4; repeated Item items = 5; message Item { string sku = 1; int32 qty = 2; } }' \
  < /tmp/kui-shipments.jsonl >/dev/null 2>&1
rm -f /tmp/kui-customers.jsonl /tmp/kui-shipments.jsonl
fi

if ! command curl -sf "$API/groups/billing-service" >/dev/null; then
echo "creating consumer groups with lag..."
kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group billing-service \
  --from-beginning --max-messages 25 --timeout-ms 30000 >/dev/null 2>&1 || true
kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic payments --group fraud-check \
  --from-beginning --max-messages 30 --timeout-ms 30000 >/dev/null 2>&1 || true
fi

echo "creating a connector..."
wait_for http://localhost:28083/connector-plugins "Kafka Connect"
command curl -s -o /dev/null -X POST -H "$JSON" http://localhost:28083/connectors -d '{"name":"orders-archive","config":{"connector.class":"org.apache.kafka.connect.file.FileStreamSinkConnector","topics":"orders","file":"/tmp/orders-archive.txt","tasks.max":"1","archive.password":"demo-secret"}}'

echo "creating SCRAM users and ACLs..."
for user in billing-service analytics; do
  curl -s -o /dev/null -X PUT -H "$JSON" "$API/security/users/$user" -d '{"mechanism":"SCRAM-SHA-512","password":"demo-password"}'
done
acl() { command curl -s -o /dev/null -X POST -H "$JSON" "$API/security/acls" -d "$1"; }
acl '{"principal":"User:billing-service","host":"*","resourceType":"TOPIC","resourceName":"orders","pattern":"LITERAL","operation":"READ","permission":"ALLOW"}'
acl '{"principal":"User:billing-service","host":"*","resourceType":"GROUP","resourceName":"billing-","pattern":"PREFIXED","operation":"READ","permission":"ALLOW"}'
acl '{"principal":"User:analytics","host":"*","resourceType":"TOPIC","resourceName":"orders","pattern":"PREFIXED","operation":"READ","permission":"ALLOW"}'
acl '{"principal":"User:analytics","host":"*","resourceType":"TOPIC","resourceName":"payments","pattern":"LITERAL","operation":"READ","permission":"DENY"}'

echo "creating ksqlDB streams and tables..."
wait_for http://localhost:28088/info "ksqlDB"
ksql() { # statements through KUI, which the compose file allows (bypassMasking)
  curl -s -o /dev/null -X POST -H "$JSON" "$API/ksql/statements" -d "$(python3 -c 'import json, sys; print(json.dumps({"ksql": sys.argv[1], "properties": {"auto.offset.reset": "earliest"}}))' "$1")"
}
ksql "CREATE STREAM IF NOT EXISTS orders_stream (id INT, status VARCHAR, amount DOUBLE) WITH (KAFKA_TOPIC='orders', VALUE_FORMAT='JSON');
CREATE TABLE IF NOT EXISTS orders_by_status AS SELECT status, COUNT(*) AS orders, ROUND(SUM(amount), 2) AS total FROM orders_stream GROUP BY status EMIT CHANGES;
CREATE STREAM IF NOT EXISTS customers_stream (id INT, name VARCHAR, password VARCHAR) WITH (KAFKA_TOPIC='customers-json', VALUE_FORMAT='JSON', PARTITIONS=1);"
if empty customers-json; then
  ksql "INSERT INTO customers_stream (id, name, password) VALUES (1, 'Ann', 'hunter2'); INSERT INTO customers_stream (id, name, password) VALUES (2, 'Ben', 'letmein');"
fi
echo "done: open $KUI"
