# Metrics

> New after v0.3.2: in the next release, or build from the `features` branch.

KUI samples the cluster itself, with no JMX and no agent on the brokers: every `metrics.interval` (30 s by default) it reads end offsets and committed group offsets, and keeps the last `metrics.history` samples (120: one hour) in memory. From them it draws:

- **Brokers page:** messages produced per second in the cluster, the busiest topics and the groups with the largest lag, each with a sparkline. Leader skew (how unevenly partition leadership is spread) sits next to the cluster ID.
- **Topics list:** a Msg/s column.
- **Topic page:** an **Activity** tab with the topic's messages per second.
- **Group page:** lag over time.

![Brokers page with activity](../images/overview.png)
![Lag over time](../images/group.png)

The history starts when KUI starts and lives in memory: a restart begins a new hour. For long-term history, scrape the Prometheus endpoint.

## Prometheus

```yaml
metrics:
  interval: 30s              # at least 5s
  history: 120
  prometheusListen: ":9308"  # or env KUI_METRICS_LISTEN
```

`/metrics` on that address has no login, so it runs on its own port: keep it inside your network. The same samples, per cluster:

| Metric | Meaning |
| --- | --- |
| `kui_cluster_up` | 1 when the last sample of the cluster succeeded |
| `kafka_brokers`, `kafka_topics`, `kafka_partitions` | cluster size |
| `kafka_partitions_under_replicated`, `kafka_partitions_offline` | replication health |
| `kafka_broker_leader_partitions`, `kafka_broker_log_size_bytes` | per broker |
| `kafka_topic_end_offsets` | per topic; `rate()` is messages per second |
| `kafka_consumergroup_lag` | per group and topic |

In Helm, `metrics.prometheus.enabled=true` adds a `metrics` port to the pod and the Service for a ServiceMonitor or a scrape config. `metrics.disabled: true` turns sampling off: no charts, no endpoint.
