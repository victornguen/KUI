# Topics and brokers

The topic list shows partitions, replicas (with a warning when some are out of sync), approximate message counts, messages per second and size on disk. Internal topics (see below) are hidden unless asked for.

![Topics](../images/topics.png)

A topic has tabs for **Messages**, **Activity** (messages per second, see [[Metrics]]), **Partitions** (offsets, leader, replicas, in-sync replicas, size), **Consumers** (groups reading it, with lag) and **Settings**.

![Activity](../images/topic-activity.png)
![Partitions](../images/topic-partitions.png)

Admins can:

- **Create** a topic with partitions, replication factor and any settings.
- **Edit settings:** set or reset any value; the list shows where each value comes from.
- **Add partitions:** Kafka cannot remove them.
- **Purge messages:** deletes everything up to now; the topic stays.
- **Delete** a topic.

Internal topics can never be changed: `__…` and `_…` names (`_schemas`, `_confluent-*`, ksqlDB's `_confluent-ksql-*`), Kafka Connect storage topics (`connect-configs`, `connect-offsets`, `connect-status` and similar), and any `protectedTopics` glob set on the cluster. A record written there would be a schema or a connector, which only admins may change through their own pages. Secret-looking fields in those topics are masked when read.

![Create topic](../images/create-topic.png)
![Settings](../images/topic-settings.png)

## Brokers

The **Brokers** page shows the controller, racks, partition leadership and leader skew, disk use, and under-replicated and offline partitions, then the cluster's messages per second, the busiest topics and the largest consumer lag ([[Metrics]]). **Settings** opens every setting of a broker.

![Brokers](../images/overview.png)
