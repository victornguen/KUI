package kafka

import (
	"context"
	"slices"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Broker is a cluster node. Size is the bytes of its log dirs, -1 if unknown.
type Broker struct {
	ID         int32
	Host       string
	Port       int32
	Rack       string
	Controller bool
	Size       int64
	Leaders    int
	Replicas   int
}

// ClusterInfo is the cluster overview.
type ClusterInfo struct {
	ID         string
	Controller int32
	Brokers    []Broker
	Topics     int
	Partitions int
	// UnderReplicated counts partitions with fewer in-sync replicas than replicas.
	UnderReplicated int
	Offline         int
}

// ConfigEntry is one setting of a topic or broker.
type ConfigEntry struct {
	Name      string
	Value     string
	Source    string
	IsDefault bool
	Sensitive bool
}

// Cluster describes the brokers and partition health.
func (c *Clusters) Cluster(ctx context.Context, name string) (ClusterInfo, error) {
	cluster, err := c.get(name)
	if err != nil {
		return ClusterInfo{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	metadata, err := cluster.admin.Metadata(ctx)
	if err != nil {
		return ClusterInfo{}, err
	}
	sizes := cluster.logDirSizes(ctx)
	result := ClusterInfo{ID: metadata.Cluster, Controller: metadata.Controller, Topics: len(metadata.Topics)}
	brokers := map[int32]*Broker{}
	for _, detail := range metadata.Brokers {
		broker := Broker{ID: detail.NodeID, Host: detail.Host, Port: detail.Port, Controller: detail.NodeID == metadata.Controller, Size: -1}
		if detail.Rack != nil {
			broker.Rack = *detail.Rack
		}
		if size, ok := sizes.brokers[detail.NodeID]; ok {
			broker.Size = size
		}
		result.Brokers = append(result.Brokers, broker)
	}
	for index := range result.Brokers {
		brokers[result.Brokers[index].ID] = &result.Brokers[index]
	}
	for _, topic := range metadata.Topics {
		for _, partition := range topic.Partitions {
			result.Partitions++
			if len(partition.ISR) < len(partition.Replicas) {
				result.UnderReplicated++
			}
			if partition.Leader < 0 {
				result.Offline++
			} else if broker, ok := brokers[partition.Leader]; ok {
				broker.Leaders++
			}
			for _, replica := range partition.Replicas {
				if broker, ok := brokers[replica]; ok {
					broker.Replicas++
				}
			}
		}
	}
	return result, nil
}

type logDirSizes struct {
	brokers    map[int32]int64
	partitions map[string]map[int32]int64 // largest replica per partition
}

// logDirSizes is best effort: without DESCRIBE on the cluster sizes stay unknown.
func (c *cluster) logDirSizes(ctx context.Context) logDirSizes {
	result := logDirSizes{brokers: map[int32]int64{}, partitions: map[string]map[int32]int64{}}
	dirs, err := c.admin.DescribeAllLogDirs(ctx, nil)
	if err != nil {
		return result
	}
	dirs.Each(func(dir kadm.DescribedLogDir) {
		if dir.Err != nil {
			return
		}
		result.brokers[dir.Broker] += dir.Size()
		for topic, partitions := range dir.Topics {
			if result.partitions[topic] == nil {
				result.partitions[topic] = map[int32]int64{}
			}
			for id, partition := range partitions {
				result.partitions[topic][id] = max(result.partitions[topic][id], partition.Size)
			}
		}
	})
	return result
}

// BrokerConfig is the configuration of one broker.
func (c *Clusters) BrokerConfig(ctx context.Context, name string, broker int32) ([]ConfigEntry, error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	configs, err := cluster.admin.DescribeBrokerConfigs(ctx, broker)
	if err != nil {
		return nil, err
	}
	return configEntries(configs)
}

func configEntries(configs kadm.ResourceConfigs) ([]ConfigEntry, error) {
	result := []ConfigEntry{}
	for _, resource := range configs {
		if resource.Err != nil {
			return nil, resource.Err
		}
		for _, config := range resource.Configs {
			result = append(result, ConfigEntry{
				Name: config.Key, Value: config.MaybeValue(), Source: config.Source.String(), Sensitive: config.Sensitive,
				// Not set on this resource: Kafka's default or a broker-wide value.
				IsDefault: config.Source == kmsg.ConfigSourceDefaultConfig || config.Source == kmsg.ConfigSourceStaticBrokerConfig ||
					config.Source == kmsg.ConfigSourceDynamicDefaultBrokerConfig,
			})
		}
	}
	slices.SortFunc(result, func(a, b ConfigEntry) int { return cmpString(a.Name, b.Name) })
	return result, nil
}

func cmpString(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// TopicDetail is a topic with replica placement, sizes and settings.
type TopicDetail struct {
	Topic
	Configs []ConfigEntry
	// Moves are the reassignments in progress, by partition.
	Moves map[int32]Move
}

// TopicDetail describes one topic.
func (c *Clusters) TopicDetail(ctx context.Context, name, topic string) (TopicDetail, error) {
	topics, err := c.topics(ctx, name, topic)
	if err != nil {
		return TopicDetail{}, err
	}
	if len(topics) == 0 {
		return TopicDetail{}, ErrNotFound
	}
	cluster, _ := c.get(name)
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	configs, err := cluster.admin.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		return TopicDetail{}, err
	}
	entries, err := configEntries(configs)
	if err != nil {
		return TopicDetail{}, err
	}
	// Best effort: without the listing, the page only misses the moving marks.
	moves, _ := cluster.moves(ctx, topic, topics[0].Partitions)
	return TopicDetail{Topic: topics[0], Configs: entries, Moves: moves}, nil
}

// NewTopic is a topic to create. ReplicationFactor -1 uses the broker default.
type NewTopic struct {
	Name              string
	Partitions        int32
	ReplicationFactor int16
	Configs           map[string]string
}

// CreateTopic creates a topic.
func (c *Clusters) CreateTopic(ctx context.Context, name string, topic NewTopic) error {
	cluster, err := c.get(name)
	if err != nil {
		return err
	}
	if cluster.protected(topic.Name) {
		return ErrProtected
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	configs := make(map[string]*string, len(topic.Configs))
	for key, value := range topic.Configs {
		configs[key] = kadm.StringPtr(value)
	}
	response, err := cluster.admin.CreateTopic(ctx, topic.Partitions, topic.ReplicationFactor, configs, topic.Name)
	if err != nil {
		return err
	}
	return withMessage(response.Err, response.ErrMessage)
}

// DeleteTopic deletes a topic and its data.
func (c *Clusters) DeleteTopic(ctx context.Context, name, topic string) error {
	cluster, err := c.get(name)
	if err != nil {
		return err
	}
	if cluster.protected(topic) {
		return ErrProtected
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	responses, err := cluster.admin.DeleteTopics(ctx, topic)
	if err != nil {
		return err
	}
	response, ok := responses[topic]
	if !ok {
		return ErrNotFound
	}
	return withMessage(response.Err, response.ErrMessage)
}

// AlterTopicConfig sets and resets (to the default) topic settings.
func (c *Clusters) AlterTopicConfig(ctx context.Context, name, topic string, set map[string]string, reset []string) error {
	cluster, err := c.get(name)
	if err != nil {
		return err
	}
	if cluster.protected(topic) {
		return ErrProtected
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	alters := make([]kadm.AlterConfig, 0, len(set)+len(reset))
	for key, value := range set {
		alters = append(alters, kadm.AlterConfig{Op: kadm.SetConfig, Name: key, Value: kadm.StringPtr(value)})
	}
	for _, key := range reset {
		alters = append(alters, kadm.AlterConfig{Op: kadm.DeleteConfig, Name: key})
	}
	responses, err := cluster.admin.AlterTopicConfigs(ctx, alters, topic)
	if err != nil {
		return err
	}
	for _, response := range responses {
		if response.Err != nil {
			return withMessage(response.Err, response.ErrMessage)
		}
	}
	return nil
}

// SetPartitions raises the partition count of a topic; Kafka cannot lower it.
func (c *Clusters) SetPartitions(ctx context.Context, name, topic string, count int) error {
	cluster, err := c.get(name)
	if err != nil {
		return err
	}
	if cluster.protected(topic) {
		return ErrProtected
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	responses, err := cluster.admin.UpdatePartitions(ctx, count, topic)
	if err != nil {
		return err
	}
	response, ok := responses[topic]
	if !ok {
		return ErrNotFound
	}
	return withMessage(response.Err, response.ErrMessage)
}

// Purge deletes every record of the topic, or of the given partitions,
// up to the current end. The topic and its settings stay.
func (c *Clusters) Purge(ctx context.Context, name, topic string, partitions []int32) error {
	cluster, err := c.get(name)
	if err != nil {
		return err
	}
	if cluster.protected(topic) {
		return ErrProtected
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	ends, err := cluster.admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	offsets := kadm.Offsets{}
	ends.Each(func(end kadm.ListedOffset) {
		if end.Err == nil && (len(partitions) == 0 || slices.Contains(partitions, end.Partition)) {
			offsets.Add(kadm.Offset{Topic: topic, Partition: end.Partition, At: end.Offset, LeaderEpoch: -1})
		}
	})
	if len(offsets) == 0 {
		return ErrNotFound
	}
	responses, err := cluster.admin.DeleteRecords(ctx, offsets)
	if err != nil {
		return err
	}
	return responses.Error()
}

// withMessage adds the broker's explanation to an error code.
func withMessage(err error, message string) error {
	if err == nil || message == "" {
		return err
	}
	return &messageError{err: err, message: message}
}

type messageError struct {
	err     error
	message string
}

func (e *messageError) Error() string { return e.err.Error() + ": " + e.message }
func (e *messageError) Unwrap() error { return e.err }
