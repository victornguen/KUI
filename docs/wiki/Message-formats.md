# Message formats

> New in v0.4.0.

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
| `http` | your own format, decoded by a plugin you run (below); new in v0.5.0 |

A tag on each message names the format used, for example `Value: protobuf demo.Reading`. In Helm, set `serdes` in values and mount the schema files with `extraVolumes`.

![Protobuf from a .proto file](../images/serde-protobuf.png)

## Your own format: decoder plugins

> New in v0.5.0.

For a format KUI does not know, such as an in-house binary layout or a payload that needs a company library to read, run a small HTTP service next to KUI and point a topic at it:

```yaml
serdes:
  - topics: ["legacy.*"]
    value: {type: http, url: "http://localhost:9090/legacy", encode: true}
```

KUI calls the service for each key or value:

| Request | Body | Answer |
| --- | --- | --- |
| `POST {url}/decode` | the raw bytes (`application/octet-stream`) | `200` with text or JSON to show, search and mask |
| `POST {url}/encode` | the text from the Produce editor; only with `encode: true` | `200` with the bytes to write |

Any other status is an error: KUI shows the raw value with the plugin's answer as the reason, as it does for any value that does not decode. Write the plugin in any language; the URL path is yours, so one service can serve several formats (`/legacy`, `/orders`). A minimal one in Python:

```python
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json

class Plugin(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"                      # keep-alive: one connection for many messages
    def do_POST(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/legacy/decode":              # b"ann|5" -> {"name": "ann", "amount": 5}
            name, amount = data.decode().split("|")
            body = json.dumps({"name": name, "amount": int(amount)}).encode()
        else:                                          # /legacy/encode: the reverse
            record = json.loads(data)
            body = f"{record['name']}|{record['amount']}".encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

ThreadingHTTPServer(("127.0.0.1", 9090), Plugin).serve_forever()
```

- **Speed:** one request per message. A search that decoded 20,000 messages took about 2 seconds with the plugin above on the same host. Keep the plugin close: in Helm, run it as a sidecar with `extraContainers` and use `http://localhost:<port>`.
- **A plugin that is down or slow:** when it does not answer within 5 seconds, KUI shows the raw value with the error and stops calling it for 10 seconds, so a search does not wait for every message.
- **Privacy:** the plugin receives every key or value unmasked, since masking applies to what it returns. Run only plugins you trust, and do not send data to a service outside your network.
- **Size:** KUI reads at most 16 MiB of each answer.
