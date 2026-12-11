package kafka

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// Group is a consumer group with its lag. Lag is -1 when unknown.
type Group struct {
	Name         string
	State        string
	ProtocolType string
	Protocol     string
	Coordinator  int32
	Members      []GroupMember
	// TopicLag is the total lag per consumed topic.
	TopicLag map[string]int64
	Lag      int64
	// Offsets is filled by Group, not by Groups.
	Offsets []GroupOffset
	Error   string
}

// GroupMember is a consumer of a group.
type GroupMember struct {
	ID         string
	InstanceID string
	ClientID   string
	Host       string
	Assigned   map[string][]int32
}

// GroupOffset is the committed offset of a partition and how far it is behind.
type GroupOffset struct {
	Topic     string
	Partition int32
	Committed int64 // -1: nothing committed
	Start     int64
	End       int64
	Lag       int64 // -1: unknown
	Member    string
	Error     string
}

// Groups lists every consumer group with its lag, sorted by name.
func (c *Clusters) Groups(ctx context.Context, name string) ([]Group, error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	lags, err := cluster.admin.Lag(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]Group, 0, len(lags))
	for _, lag := range lags.Sorted() {
		result = append(result, toGroup(lag, false))
	}
	return result, nil
}

// Group describes one group with per-partition offsets.
func (c *Clusters) Group(ctx context.Context, name, group string) (Group, error) {
	cluster, err := c.get(name)
	if err != nil {
		return Group{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	lags, err := cluster.admin.Lag(ctx, group)
	if err != nil {
		return Group{}, err
	}
	lag, ok := lags[group]
	if !ok || lag.State == "Dead" {
		return Group{}, ErrNotFound
	}
	return toGroup(lag, true), nil
}

func toGroup(lag kadm.DescribedGroupLag, withOffsets bool) Group {
	result := Group{
		Name: lag.Group, State: lag.State, ProtocolType: lag.ProtocolType, Protocol: lag.Protocol,
		Coordinator: lag.Coordinator.NodeID, TopicLag: map[string]int64{}, Lag: -1, Members: []GroupMember{},
	}
	if err := lag.Error(); err != nil {
		result.Error = err.Error()
	}
	for _, member := range lag.Members {
		next := GroupMember{ID: member.MemberID, ClientID: member.ClientID, Host: member.ClientHost, Assigned: map[string][]int32{}}
		if member.InstanceID != nil {
			next.InstanceID = *member.InstanceID
		}
		if assigned, ok := member.Assigned.AsConsumer(); ok {
			for _, topic := range assigned.Topics {
				next.Assigned[topic.Topic] = slices.Sorted(slices.Values(topic.Partitions))
			}
		}
		result.Members = append(result.Members, next)
	}
	if lag.Lag.IsEmpty() && result.Error != "" {
		return result
	}
	result.Lag = 0
	for _, partition := range lag.Lag.Sorted() {
		if partition.Lag < 0 {
			result.Lag = -1
		} else if result.Lag >= 0 {
			result.Lag += partition.Lag
		}
		if partition.Lag >= 0 {
			result.TopicLag[partition.Topic] += partition.Lag
		} else if _, seen := result.TopicLag[partition.Topic]; !seen {
			result.TopicLag[partition.Topic] = 0
		}
		if !withOffsets {
			continue
		}
		offset := GroupOffset{
			Topic: partition.Topic, Partition: partition.Partition, Committed: partition.Commit.At,
			Start: partition.Start.Offset, End: partition.End.Offset, Lag: partition.Lag,
		}
		if partition.Member != nil {
			offset.Member = partition.Member.ClientID
		}
		if partition.Err != nil {
			offset.Error = partition.Err.Error()
		}
		result.Offsets = append(result.Offsets, offset)
	}
	return result
}

// ResetTo is where ResetOffsets moves a group.
type ResetTo string

const (
	ResetEarliest  ResetTo = "earliest"
	ResetLatest    ResetTo = "latest"
	ResetTimestamp ResetTo = "timestamp"
	ResetOffset    ResetTo = "offset"
	// ResetShift moves the committed offset by Offset (negative goes back).
	ResetShift ResetTo = "shift"
)

// OffsetReset moves a group's committed offsets on one topic.
type OffsetReset struct {
	Topic string
	// Partitions to move; all partitions of the topic when empty.
	Partitions []int32
	To         ResetTo
	Offset     int64
	Timestamp  time.Time
}

// ResetOffsets commits new offsets for a group. Kafka accepts this only from
// outside the group, so the group must have no members. Offsets are clamped
// to the partition's [start, end].
func (c *Clusters) ResetOffsets(ctx context.Context, name, group string, reset OffsetReset) error {
	cluster, err := c.get(name)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	described, err := cluster.admin.DescribeGroups(ctx, group)
	if err != nil {
		return err
	}
	if info, ok := described[group]; ok && len(info.Members) > 0 {
		return ErrGroupActive
	}
	starts, ends, err := cluster.bounds(ctx, reset.Topic)
	if err != nil {
		return err
	}
	if partitions, ok := ends[reset.Topic]; !ok || partitions[-1].Err != nil {
		return ErrNotFound
	}
	var committed kadm.OffsetResponses
	if reset.To == ResetShift {
		if committed, err = cluster.admin.FetchOffsets(ctx, group); err != nil {
			return err
		}
	}
	var after kadm.ListedOffsets
	if reset.To == ResetTimestamp {
		if after, err = cluster.admin.ListOffsetsAfterMilli(ctx, reset.Timestamp.UnixMilli(), reset.Topic); err != nil {
			return err
		}
	}

	offsets := kadm.Offsets{}
	for partition, end := range ends[reset.Topic] {
		if len(reset.Partitions) > 0 && !slices.Contains(reset.Partitions, partition) {
			continue
		}
		if end.Err != nil {
			return end.Err
		}
		start, _ := starts.Lookup(reset.Topic, partition)
		var target int64
		switch reset.To {
		case ResetEarliest:
			target = start.Offset
		case ResetLatest:
			target = end.Offset
		case ResetOffset:
			target = reset.Offset
		case ResetTimestamp:
			target = end.Offset
			if listed, ok := after.Lookup(reset.Topic, partition); ok && listed.Err == nil && listed.Offset >= 0 {
				target = listed.Offset
			}
		case ResetShift:
			current, ok := committed.Lookup(reset.Topic, partition)
			if !ok || current.Err != nil || current.At < 0 {
				return fmt.Errorf("partition %d has no committed offset to shift", partition)
			}
			target = current.At + reset.Offset
		default:
			return fmt.Errorf("unknown reset %q", reset.To)
		}
		target = min(max(target, start.Offset), end.Offset)
		offsets.Add(kadm.Offset{Topic: reset.Topic, Partition: partition, At: target, LeaderEpoch: -1})
	}
	if len(offsets) == 0 {
		return ErrNotFound
	}
	responses, err := cluster.admin.CommitOffsets(ctx, group, offsets)
	if err != nil {
		return err
	}
	return responses.Error()
}

// DeleteGroup deletes a group without members and its committed offsets.
func (c *Clusters) DeleteGroup(ctx context.Context, name, group string) error {
	cluster, err := c.get(name)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	responses, err := cluster.admin.DeleteGroups(ctx, group)
	if err != nil {
		return err
	}
	response, ok := responses[group]
	if !ok {
		return ErrNotFound
	}
	return response.Err
}
