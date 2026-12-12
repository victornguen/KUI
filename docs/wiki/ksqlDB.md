# ksqlDB

> New after v0.3.2: in the next release, or build from the `features` branch.

With `ksqldb` set on a cluster, the **ksqlDB** page lists streams, tables and persistent queries, each stream with its topic and formats.

```yaml
clusters:
  - name: prod
    ksqldb:
      url: https://ksqldb.example.com:8088
      username: kui                 # optional basic auth; tls: as for brokers
      password: ${KSQLDB_PASSWORD}
      bypassMasking: false          # see below
```

Without a config file, `KUI_KSQLDB_URL` adds it to the cluster from `KUI_BROKERS` (and `KUI_KSQLDB_BYPASS_MASKING=true` the setting below).

![ksqlDB](../images/ksql.gif)

## Running statements and queries

ksqlDB reads and writes topics with its own credentials, so KUI's masking, protected topics and per-cluster roles do not hold inside it: `SELECT password AS p …` returns the plain value, and `CREATE STREAM … AS SELECT` can copy a hidden field into a topic anyone may read. That is why running SQL, and terminating queries, is off until an operator sets `bypassMasking: true` on the cluster, and even then only admins get the editor and the Terminate buttons.

- `SELECT …` runs as a query. A pull query returns what the table holds; a push query (`EMIT CHANGES`) streams until 10 seconds, 100 rows or 8 MiB, whichever comes first, then KUI closes it in ksqlDB. The result says what stopped it. **Read from the beginning** sets `auto.offset.reset=earliest`.
- Everything else (`CREATE`, `INSERT`, `DROP`, `SHOW`, `DESCRIBE`, `TERMINATE` …) runs as statements, several at once separated by `;`. ksqlDB's own errors are shown as they are.
- As a courtesy, result columns named like masked fields (`masking.fields`) are hidden and the result is tagged **Masked**. Renamed or computed columns are not: do not rely on it.

![Masked columns](../images/ksql.png)
