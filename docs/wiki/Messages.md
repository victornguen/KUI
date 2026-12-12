# Messages

Open a topic to read its messages. KUI reads without a consumer group and commits nothing, so looking never moves anyone's offsets.

- **Start:** from the end (newest first), from the beginning, from an offset or from a point in time; one partition or all.
- **Formats:** JSON and text as they are; Avro, Protobuf and JSON Schema through the [[Schema Registry]]; Protobuf, Avro, MessagePack, CBOR, numbers and UUIDs set per topic in [[Message formats]]. A tag on the message names the format.
- **Details:** expand a row for the value as a JSON tree (JSON inside strings too), XML, a decoded JWT or a hex dump of binary data; the key; and the headers. A header value can become a search filter with one click.

![Message headers](../images/messages-headers.png)

## Search

Text mode finds a word anywhere in the key, value or headers. Query mode takes conditions:

| Example | Meaning |
| --- | --- |
| `error` / `"two words"` | text in key, value or any header |
| `header.source=billing` | exact header value |
| `value.data.items.0.id:42` | JSON path contains |
| `value.amount>=100` | number comparison on a JSON field |
| `key~"^order-\d+$"` | regular expression |
| `timestamp>=2026-01-01T00:00:00Z` | time range |
| `value.trace:*` / `-key:*` | field present / absent |
| `a OR (b -c)` | AND by default; OR, NOT or `-`, parentheses |

Search from the end walks newest to oldest and stops at "Find at most" matches; "Depth" bounds how many messages per partition it reads.

![Search](../images/search.gif)

## Live tail

**Live** shows new messages as they arrive, filtered by the search and partition above. Batches arrive twice a second; on a very busy topic the counter says how many were skipped. Each user can hold a few tails open, and a tail ends after 30 minutes (it reconnects by itself).

![Live tail](../images/live-tail.gif)

## Produce, resend, copy, export

Producers and admins can:

- **Produce** with a key, headers and a JSON, XML or text value in a VS Code-like editor (syntax checks, folding, search), to a chosen partition or by key. A tombstone (null value) is one checkbox. Key and value can be encoded with a Schema Registry subject or the topic's format: type JSON, KUI writes Avro, Protobuf or the topic's format.
- **Edit and resend** a message: the dialog opens filled in, with the format it was decoded with. Masked headers are left out, and a message with masked fields cannot be resent, so a mask never overwrites real data.
- **Copy to topic:** the server copies the original bytes, so masked or binary messages are copied exactly without being revealed.
- **Export** the shown messages as JSON.

![Produce](../images/produce.gif)

Producing Avro with the topic's subject; the password is masked when read back:

![Produce with a schema](../images/produce-schema.gif)
