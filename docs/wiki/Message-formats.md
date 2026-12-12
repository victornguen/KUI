# Message formats

> New after v0.3.2: in the next release, or build from the `features` branch.

Messages in the Confluent wire format are decoded with the [[Schema Registry]]. For everything else, set the key and value formats per topic with `serdes`. Messages in these formats are decoded for browsing, search, masking and export, and encoded when producing or resending.

```yaml
serdes:                                # top level: every cluster; or per cluster, which comes first
  - topics: ["telemetry*"]             # glob patterns
    key: {type: uuid}
    value:
      type: protobuf
      files: [proto/telemetry.proto]   # relative to the config file
      importPaths: [proto]
      message: demo.Reading
  - topics: [shipments]
    value: {type: protobuf, descriptorSet: shipments.pb, message: demo.Shipment}  # protoc -o / buf build -o
  - topics: [payments-avro]
    value: {type: avro, schemaFile: avro/payment.avsc}   # or schema: '{"type":"record",…}'
  - topics: [sensor-stats]
    key: {type: int64}
    value: {type: msgpack}
```

| Type | Notes |
| --- | --- |
| `string` | the default |
| `int32`, `int64`, `uint32`, `uint64`, `double` | big-endian, as Kafka's own serializers write them |
| `uuid`, `hex`, `base64` | 16-byte UUIDs; any bytes as text |
| `msgpack`, `cbor` | shown as JSON |
| `protobuf` | from `.proto` files or a binary descriptor set |
| `protobuf-raw` | any Protobuf without a schema, fields by number; decode only |
| `avro` | single Avro datum with the given schema |

A tag on each message names the format used, for example `Value: protobuf demo.Reading`. In Helm, set `serdes` in values and mount the schema files with `extraVolumes`.

![Protobuf from a .proto file](../images/serde-protobuf.png)
