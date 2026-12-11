# Consumer groups

The list shows each group's state, members, topics and total lag, refreshed every 10 seconds.

![Groups](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/groups.png)

A group page shows committed offsets, end offsets and lag per partition, and the members with their assignments.

![Group](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/group.png)

## Reset offsets

Admins can move a group's offsets for a topic, on all or chosen partitions, to:

- the earliest or the latest offset,
- the first message at or after a date and time,
- an exact offset,
- or a shift by N (negative goes back).

Kafka allows this only while the group has no members, so stop its consumers first. Offsets are clamped to what the partition holds.

![Reset offsets](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/reset-offsets.gif)

Deleting a group removes its committed offsets.
