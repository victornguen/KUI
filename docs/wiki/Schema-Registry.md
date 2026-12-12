# Schema Registry

With `schemaRegistry` set on a cluster, messages in the Confluent wire format (a zero byte and a 4-byte schema ID) are decoded with the schema they name: **Avro**, **Protobuf** (nested messages and imports) and **JSON Schema**. Search and masking work on the decoded JSON. A tag on the message says which subject decoded it.

![Decoded Avro](../images/avro-decoded.png)

When masking fields are configured and a message cannot be decoded, its data is withheld rather than shown undecoded, so that masked fields cannot slip through.

Producing can encode the key and the value with a subject: pick it in the produce dialog (the topic's own `<topic>-value` subject is preselected), type JSON, and KUI writes Avro, Protobuf (choose the message type) or JSON Schema, validated against the schema. "Edit and resend" reuses the subject the message was decoded with. "Copy to topic" sends the original bytes. Avro is shown in schema field order, with readable dates, times and decimals.

For Protobuf or Avro without a registry, see [[Message formats]].

## Schema browser

The **Schemas** page lists subjects with type, latest version and ID. A subject shows any version, its references and its compatibility level.

![Schemas](../images/schemas.png)
![Protobuf schema](../images/schema-protobuf.png)

Admins can register a new version (the registry refuses incompatible ones and says why), register a new subject, change compatibility, and delete a version or a subject. Deletes are soft: messages already written keep decoding.
