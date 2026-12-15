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
- **Move replicas** (new in v0.5.0): see below.
- **Purge messages:** deletes everything up to now; the topic stays.
- **Delete** a topic.

Internal topics can never be changed: `__…` and `_…` names (`_schemas`, `_confluent-*`, ksqlDB's `_confluent-ksql-*`), Kafka Connect storage topics (`connect-configs`, `connect-offsets`, `connect-status` and similar), and any `protectedTopics` glob set on the cluster. A record written there would be a schema or a connector, which only admins may change through their own pages. Secret-looking fields in those topics are masked when read.

![Create topic](../images/create-topic.png)
![Settings](../images/topic-settings.png)

## Moving replicas

> New in v0.5.0.

**Move replicas** on a topic places each partition's replicas on the brokers you choose; the first broker of a partition is its preferred leader. Use it to change the replication factor, to empty a broker before you remove it, or to spread a topic onto new brokers. **Spread over all brokers** fills in a round-robin plan for a replication factor you give.

Kafka copies the data to the new replicas in the background, and the **Partitions** tab marks each moving partition with the replicas being added and removed until the move ends. While it runs, **Cancel moves** stops it, and the partitions keep the replicas they had before.

The copy runs at full speed. On a large topic, limit it first with the brokers' `leader.replication.throttled.rate` and `follower.replication.throttled.rate` and the topic's `leader.replication.throttled.replicas` and `follower.replication.throttled.replicas` settings, and remove them when the move is done.

![Move replicas](../images/move-replicas.png)

## Brokers

The **Brokers** page shows the controller, racks, partition leadership and leader skew, disk use, and under-replicated and offline partitions, then the cluster's messages per second, the busiest topics and the largest consumer lag ([[Metrics]]). **Settings** opens every setting of a broker.

![Brokers](../images/overview.png)
