package kafka

import (
	"cmp"
	"context"
	"slices"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
)

// Move is a partition reassignment in progress.
type Move struct {
	Adding   []int32 `json:"adding"`
	Removing []int32 `json:"removing"`
}

// moves lists the reassignments in progress for a topic, by partition. Brokers
// before Kafka 2.4 or without DESCRIBE on the cluster give an error.
func (c *cluster) moves(ctx context.Context, topic string, partitions []Partition) (map[int32]Move, error) {
	set := kadm.TopicsSet{}
	for _, partition := range partitions {
		set.Add(topic, partition.ID)
	}
	listed, err := c.admin.ListPartitionReassignments(ctx, set)
	if err != nil {
		return nil, err
	}
	moves := map[int32]Move{}
	listed.Each(func(item kadm.ListPartitionReassignmentsResponse) {
		if len(item.AddingReplicas)+len(item.RemovingReplicas) > 0 {
			moves[item.Partition] = Move{Adding: nonNilIDs(item.AddingReplicas), Removing: nonNilIDs(item.RemovingReplicas)}
		}
	})
	return moves, nil
}

func nonNilIDs(ids []int32) []int32 {
	if ids == nil {
		return []int32{}
	}
	return ids
}

// MoveReplicas places the replicas of the given partitions on the given
// brokers; the first broker of each list is the preferred leader. Kafka copies
// the data in the background, without a throttle.
func (c *Clusters) MoveReplicas(ctx context.Context, name, topic string, replicas map[int32][]int32) error {
	cluster, err := c.get(name)
	if err != nil {
		return err
	}
	if cluster.protected(topic) {
		return ErrProtected
	}
	if len(replicas) == 0 {
		return invalidf("replicas: name at least one partition")
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	metadata, err := cluster.admin.Metadata(ctx, topic)
	if err != nil {
		return err
	}
	described, ok := metadata.Topics[topic]
	if !ok || described.Err != nil {
		return ErrNotFound
	}
	brokers := map[int32]bool{}
	for _, broker := range metadata.Brokers {
		brokers[broker.NodeID] = true
	}
	request := kadm.AlterPartitionAssignmentsReq{}
	for partition, ids := range replicas {
		if _, ok := described.Partitions[partition]; !ok {
			return invalidf("partition %d: the topic has no such partition", partition)
		}
		// An empty list would cancel a move in Kafka's protocol; cancelling is
		// its own call here.
		if len(ids) == 0 {
			return invalidf("partition %d: name at least one broker", partition)
		}
		seen := map[int32]bool{}
		for _, id := range ids {
			if !brokers[id] {
				return invalidf("partition %d: there is no broker %d", partition, id)
			}
			if seen[id] {
				return invalidf("partition %d: broker %d is named twice", partition, id)
			}
			seen[id] = true
		}
		request.Assign(topic, partition, ids)
	}
	responses, err := cluster.admin.AlterPartitionAssignments(ctx, request)
	if err != nil {
		return err
	}
	return firstMoveError(responses)
}

// CancelMoves stops the reassignments in progress for a topic; partitions
// keep the replicas they had before the move.
func (c *Clusters) CancelMoves(ctx context.Context, name, topic string) error {
	cluster, err := c.get(name)
	if err != nil {
		return err
	}
	if cluster.protected(topic) {
		return ErrProtected
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	topics, err := c.topics(ctx, name, topic)
	if err != nil {
		return err
	}
	if len(topics) == 0 {
		return ErrNotFound
	}
	moves, err := cluster.moves(ctx, topic, topics[0].Partitions)
	if err != nil {
		return err
	}
	request := kadm.AlterPartitionAssignmentsReq{}
	for partition := range moves {
		request.CancelAssign(topic, partition)
	}
	if len(request) == 0 {
		return nil
	}
	responses, err := cluster.admin.AlterPartitionAssignments(ctx, request)
	if err != nil {
		return err
	}
	return firstMoveError(responses)
}

func firstMoveError(responses kadm.AlterPartitionAssignmentsResponses) error {
	for _, response := range responses.Sorted() {
		if response.Err != nil {
			return withMessage(response.Err, response.ErrMessage)
		}
	}
	return nil
}

// QuotaEntity is one part of a quota's entity: user, client-id or ip, with a
// name, or Default for the default of that type.
type QuotaEntity struct {
	Type    string `json:"type"`
	Name    string `json:"name,omitempty"`
	Default bool   `json:"default,omitempty"`
}

// Quota is the limits set for one entity, e.g. user=alice + client-id=app.
type Quota struct {
	Entity []QuotaEntity      `json:"entity"`
	Values map[string]float64 `json:"values"`
}

var quotaTypes = []string{"user", "client-id", "ip"}

// Quotas lists every client quota.
func (c *Clusters) Quotas(ctx context.Context, name string) ([]Quota, error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	// No filter and not strict: every entity.
	described, err := cluster.admin.DescribeClientQuotas(ctx, false, nil)
	if err != nil {
		return nil, err
	}
	quotas := []Quota{}
	for _, item := range described {
		quota := Quota{Values: map[string]float64{}}
		for _, part := range item.Entity {
			entity := QuotaEntity{Type: part.Type, Default: part.Name == nil}
			if part.Name != nil {
				entity.Name = *part.Name
			}
			quota.Entity = append(quota.Entity, entity)
		}
		sortEntity(quota.Entity)
		for _, value := range item.Values {
			quota.Values[value.Key] = value.Value
		}
		quotas = append(quotas, quota)
	}
	slices.SortFunc(quotas, func(a, b Quota) int { return strings.Compare(entityString(a.Entity), entityString(b.Entity)) })
	return quotas, nil
}

// SetQuota sets the given limits of an entity; a nil value removes that limit.
func (c *Clusters) SetQuota(ctx context.Context, name string, entity []QuotaEntity, values map[string]*float64) error {
	cluster, err := c.get(name)
	if err != nil {
		return err
	}
	if len(entity) == 0 {
		return invalidf("entity: name a user, a client-id or an ip")
	}
	if len(values) == 0 {
		return invalidf("values: set or remove at least one limit")
	}
	seen := map[string]bool{}
	var parts kadm.ClientQuotaEntity
	for _, item := range entity {
		if !slices.Contains(quotaTypes, item.Type) {
			return invalidf("entity type %q: expected user, client-id or ip", item.Type)
		}
		if seen[item.Type] {
			return invalidf("entity type %q is named twice", item.Type)
		}
		seen[item.Type] = true
		if item.Default == (item.Name != "") {
			return invalidf("entity %s: give a name or default, not both or neither", item.Type)
		}
		part := kadm.ClientQuotaEntityComponent{Type: item.Type}
		if !item.Default {
			part.Name = &item.Name
		}
		parts = append(parts, part)
	}
	if seen["ip"] && len(entity) > 1 {
		return invalidf("entity: an ip quota cannot be combined with user or client-id")
	}
	var ops []kadm.AlterClientQuotaOp
	for key, value := range values {
		if value == nil {
			ops = append(ops, kadm.AlterClientQuotaOp{Key: key, Remove: true})
			continue
		}
		if *value < 0 {
			return invalidf("%s: expected 0 or more", key)
		}
		ops = append(ops, kadm.AlterClientQuotaOp{Key: key, Value: *value})
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	altered, err := cluster.admin.AlterClientQuotas(ctx, []kadm.AlterClientQuotaEntry{{Entity: parts, Ops: ops}})
	if err != nil {
		return err
	}
	for _, result := range altered {
		if result.Err != nil {
			return withMessage(result.Err, result.ErrMessage)
		}
	}
	return nil
}

func sortEntity(entity []QuotaEntity) {
	slices.SortFunc(entity, func(a, b QuotaEntity) int {
		return cmp.Compare(slices.Index(quotaTypes, a.Type), slices.Index(quotaTypes, b.Type))
	})
}

func entityString(entity []QuotaEntity) string {
	parts := make([]string, 0, len(entity))
	for _, item := range entity {
		name := item.Name
		if item.Default {
			name = "\x00" // defaults first
		}
		parts = append(parts, item.Type+"="+name)
	}
	return strings.Join(parts, ",")
}
