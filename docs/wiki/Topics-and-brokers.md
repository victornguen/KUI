# Topics and brokers

The topic list shows partitions, replicas (with a warning when some are out of sync), approximate message counts, messages per second and size on disk. Internal topics (see below) are hidden unless asked for.

![Topics](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/topics.png)

A topic has tabs for **Messages**, **Partitions** (offsets, leader, replicas, in-sync replicas, size), **Consumers** (groups reading it, with lag) and **Settings**.

![Partitions](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/topic-partitions.png)

Admins can:

- **Create** a topic with partitions, replication factor and any settings.
- **Edit settings:** set or reset any value; the list shows where each value comes from.
- **Add partitions:** Kafka cannot remove them.
- **Purge messages:** deletes everything up to now; the topic stays.
- **Delete** a topic.

Internal topics can never be changed: `__…` and `_…` names (`_schemas`, `_confluent-*`), Kafka Connect storage topics (`connect-configs`, `connect-offsets`, `connect-status` and similar), and any `protectedTopics` glob set on the cluster. A record written there would be a schema or a connector, which only admins may change through their own pages. Secret-looking fields in those topics are masked when read.

![Create topic](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/create-topic.png)
![Settings](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/topic-settings.png)

## Brokers

The **Brokers** page shows the controller, racks, partition leadership, disk use, and under-replicated and offline partitions. **Settings** opens every setting of a broker.

![Brokers](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/brokers.png)
