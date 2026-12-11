# Schema Registry

With `schemaRegistry` set on a cluster, messages in the Confluent wire format (a zero byte and a 4-byte schema ID) are decoded with the schema they name: **Avro**, **Protobuf** (nested messages and imports) and **JSON Schema**. Search and masking work on the decoded JSON. A tag on the message says which subject decoded it.

![Decoded Avro](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/avro-decoded.png)

When masking fields are configured and a message cannot be decoded, its data is withheld rather than shown undecoded, so that masked fields cannot slip through.

Producing does not encode with a schema, and "Edit and resend" is off for decoded messages. "Copy to topic" sends the original bytes.

## Schema browser

The **Schemas** page lists subjects with type, latest version and ID. A subject shows any version, its references and its compatibility level.

![Schemas](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/schemas.png)
![Protobuf schema](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/schema-protobuf.png)

Admins can register a new version (the registry refuses incompatible ones and says why), register a new subject, change compatibility, and delete a version or a subject. Deletes are soft: messages already written keep decoding.
