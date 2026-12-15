package main

import (
	"errors"
	"net/http"
	"slices"
	"strconv"

	"github.com/victornguen/KUI/internal/kafka"
)

func (a *api) registerAdmin(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/overview", a.overview)
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/metrics", a.clusterMetrics)
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/brokers/{broker}/config", a.brokerConfig)
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/topics/{topic}", a.topicDetail)
	mux.HandleFunc("POST /api/v1/clusters/{cluster}/topics", a.write(RoleAdmin, a.createTopic))
	mux.HandleFunc("DELETE /api/v1/clusters/{cluster}/topics/{topic}", a.write(RoleAdmin, a.deleteTopic))
	mux.HandleFunc("PATCH /api/v1/clusters/{cluster}/topics/{topic}/config", a.write(RoleAdmin, a.alterTopicConfig))
	mux.HandleFunc("PUT /api/v1/clusters/{cluster}/topics/{topic}/partitions", a.write(RoleAdmin, a.setPartitions))
	mux.HandleFunc("POST /api/v1/clusters/{cluster}/topics/{topic}/purge", a.write(RoleAdmin, a.purgeTopic))
	mux.HandleFunc("PUT /api/v1/clusters/{cluster}/topics/{topic}/replicas", a.write(RoleAdmin, a.moveReplicas))
	mux.HandleFunc("POST /api/v1/clusters/{cluster}/topics/{topic}/replicas/cancel", a.write(RoleAdmin, a.cancelMoves))
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/groups", a.listGroups)
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/groups/{group}", a.groupDetail)
	mux.HandleFunc("POST /api/v1/clusters/{cluster}/groups/{group}/reset", a.write(RoleAdmin, a.resetOffsets))
	mux.HandleFunc("DELETE /api/v1/clusters/{cluster}/groups/{group}", a.write(RoleAdmin, a.deleteGroup))
}

type brokerItem struct {
	ID         int32  `json:"id"`
	Host       string `json:"host"`
	Port       int32  `json:"port"`
	Rack       string `json:"rack,omitempty"`
	Controller bool   `json:"controller"`
	Size       int64  `json:"size"`
	Leaders    int    `json:"leaders"`
	Replicas   int    `json:"replicas"`
}

func (a *api) overview(w http.ResponseWriter, r *http.Request) {
	info, err := a.clusters.Cluster(r.Context(), r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	brokers := make([]brokerItem, 0, len(info.Brokers))
	for _, broker := range info.Brokers {
		brokers = append(brokers, brokerItem(broker))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"id": info.ID, "controller": info.Controller, "brokers": brokers, "topics": info.Topics,
		"partitions": info.Partitions, "underReplicated": info.UnderReplicated, "offline": info.Offline,
	})
}

type configItem struct {
	Name      string `json:"name"`
	Value     string `json:"value"`
	Source    string `json:"source"`
	IsDefault bool   `json:"isDefault"`
	Sensitive bool   `json:"sensitive"`
}

func configItems(entries []kafka.ConfigEntry) []configItem {
	result := make([]configItem, 0, len(entries))
	for _, entry := range entries {
		result = append(result, configItem(entry))
	}
	return result
}

func (a *api) brokerConfig(w http.ResponseWriter, r *http.Request) {
	broker, err := strconv.ParseInt(r.PathValue("broker"), 10, 32)
	if err != nil {
		writeError(w, http.StatusBadRequest, "broker: expected a node ID")
		return
	}
	entries, err := a.clusters.BrokerConfig(r.Context(), r.PathValue("cluster"), int32(broker))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": configItems(entries)})
}

type partitionItem struct {
	ID       int32   `json:"id"`
	Low      int64   `json:"low"`
	High     int64   `json:"high"`
	Leader   int32   `json:"leader"`
	Replicas []int32 `json:"replicas"`
	ISR      []int32 `json:"isr"`
	Size     int64   `json:"size"`
	// Moving is set while a reassignment of the partition is in progress.
	Moving *kafka.Move `json:"moving,omitempty"`
}

type topicItem struct {
	Name              string          `json:"name"`
	Internal          bool            `json:"internal"`
	Partitions        []partitionItem `json:"partitions"`
	ReplicationFactor int             `json:"replicationFactor"`
	UnderReplicated   int             `json:"underReplicated"`
	Size              int64           `json:"size"`
	// KeyFormat and ValueFormat are the configured serdes of the topic.
	KeyFormat   *kafka.TopicFormat `json:"keyFormat,omitempty"`
	ValueFormat *kafka.TopicFormat `json:"valueFormat,omitempty"`
}

func toTopicItem(topic kafka.Topic) topicItem {
	result := topicItem{
		Name: topic.Name, Internal: topic.Internal, Partitions: make([]partitionItem, 0, len(topic.Partitions)), Size: topic.Size,
		KeyFormat: topic.KeyFormat, ValueFormat: topic.ValueFormat,
	}
	for _, partition := range topic.Partitions {
		result.Partitions = append(result.Partitions, partitionItem{
			ID: partition.ID, Low: partition.Low, High: partition.High, Leader: partition.Leader,
			Replicas: nonNil(partition.Replicas), ISR: nonNil(partition.ISR), Size: partition.Size,
		})
		result.ReplicationFactor = max(result.ReplicationFactor, len(partition.Replicas))
		if len(partition.ISR) < len(partition.Replicas) {
			result.UnderReplicated++
		}
	}
	return result
}

func nonNil[T any](items []T) []T {
	if items == nil {
		return []T{}
	}
	return items
}

func (a *api) listTopics(w http.ResponseWriter, r *http.Request) {
	topics, err := a.clusters.Topics(r.Context(), r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	items := make([]topicItem, 0, len(topics))
	for _, topic := range topics {
		items = append(items, toTopicItem(topic))
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

type consumerItem struct {
	Group string `json:"group"`
	State string `json:"state"`
	Lag   int64  `json:"lag"`
}

func (a *api) topicDetail(w http.ResponseWriter, r *http.Request) {
	cluster, topic := r.PathValue("cluster"), r.PathValue("topic")
	detail, err := a.clusters.TopicDetail(r.Context(), cluster, topic)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	// Consumers are best effort: without DESCRIBE on groups the list is empty.
	consumers := []consumerItem{}
	if groups, err := a.clusters.Groups(r.Context(), cluster); err == nil {
		for _, group := range groups {
			if lag, ok := group.TopicLag[topic]; ok {
				consumers = append(consumers, consumerItem{Group: group.Name, State: group.State, Lag: lag})
			}
		}
	}
	item := toTopicItem(detail.Topic)
	for index, partition := range item.Partitions {
		if move, ok := detail.Moves[partition.ID]; ok {
			item.Partitions[index].Moving = &move
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"topic": item, "configs": configItems(detail.Configs), "consumers": consumers})
}

func (a *api) createTopic(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name              string            `json:"name"`
		Partitions        int32             `json:"partitions"`
		ReplicationFactor int16             `json:"replicationFactor"`
		Configs           map[string]string `json:"configs"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.Name == "" || body.Partitions < 1 || body.ReplicationFactor == 0 || body.ReplicationFactor < -1 {
		writeError(w, http.StatusBadRequest, "expected a name, partitions >= 1 and replicationFactor >= 1 (or -1 for the broker default)")
		return
	}
	err := a.clusters.CreateTopic(r.Context(), r.PathValue("cluster"), kafka.NewTopic{
		Name: body.Name, Partitions: body.Partitions, ReplicationFactor: body.ReplicationFactor, Configs: body.Configs,
	})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"name": body.Name})
}

func (a *api) deleteTopic(w http.ResponseWriter, r *http.Request) {
	if err := a.clusters.DeleteTopic(r.Context(), r.PathValue("cluster"), r.PathValue("topic")); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) alterTopicConfig(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Set   map[string]string `json:"set"`
		Reset []string          `json:"reset"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(body.Set) == 0 && len(body.Reset) == 0 {
		writeError(w, http.StatusBadRequest, "nothing to change: expected set or reset")
		return
	}
	if err := a.clusters.AlterTopicConfig(r.Context(), r.PathValue("cluster"), r.PathValue("topic"), body.Set, body.Reset); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) setPartitions(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Count int `json:"count"`
	}
	if err := decodeJSON(w, r, &body); err != nil || body.Count < 1 {
		writeError(w, http.StatusBadRequest, "expected {\"count\": N} with N >= 1")
		return
	}
	if err := a.clusters.SetPartitions(r.Context(), r.PathValue("cluster"), r.PathValue("topic"), body.Count); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) purgeTopic(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Partitions []int32 `json:"partitions"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := a.clusters.Purge(r.Context(), r.PathValue("cluster"), r.PathValue("topic"), body.Partitions); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type memberItem struct {
	ID         string             `json:"id"`
	InstanceID string             `json:"instanceId,omitempty"`
	ClientID   string             `json:"clientId"`
	Host       string             `json:"host"`
	Assigned   map[string][]int32 `json:"assigned"`
}

type groupOffsetItem struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Committed int64  `json:"committed"`
	Start     int64  `json:"start"`
	End       int64  `json:"end"`
	Lag       int64  `json:"lag"`
	Member    string `json:"member,omitempty"`
	Error     string `json:"error,omitempty"`
}

type groupItem struct {
	Name         string            `json:"name"`
	State        string            `json:"state"`
	ProtocolType string            `json:"protocolType"`
	Protocol     string            `json:"protocol"`
	Coordinator  int32             `json:"coordinator"`
	Members      []memberItem      `json:"members"`
	TopicLag     map[string]int64  `json:"topicLag"`
	Lag          int64             `json:"lag"`
	Offsets      []groupOffsetItem `json:"offsets,omitempty"`
	Error        string            `json:"error,omitempty"`
}

func toGroupItem(group kafka.Group) groupItem {
	result := groupItem{
		Name: group.Name, State: group.State, ProtocolType: group.ProtocolType, Protocol: group.Protocol,
		Coordinator: group.Coordinator, Members: []memberItem{}, TopicLag: group.TopicLag, Lag: group.Lag, Error: group.Error,
	}
	for _, member := range group.Members {
		result.Members = append(result.Members, memberItem(member))
	}
	for _, offset := range group.Offsets {
		result.Offsets = append(result.Offsets, groupOffsetItem(offset))
	}
	return result
}

func (a *api) listGroups(w http.ResponseWriter, r *http.Request) {
	groups, err := a.clusters.Groups(r.Context(), r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	items := make([]groupItem, 0, len(groups))
	for _, group := range groups {
		items = append(items, toGroupItem(group))
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (a *api) groupDetail(w http.ResponseWriter, r *http.Request) {
	group, err := a.clusters.Group(r.Context(), r.PathValue("cluster"), r.PathValue("group"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	item := toGroupItem(group)
	item.Offsets = nonNil(item.Offsets)
	writeJSON(w, http.StatusOK, item)
}

func parseReset(w http.ResponseWriter, r *http.Request) (kafka.OffsetReset, error) {
	var body struct {
		Topic      string  `json:"topic"`
		Partitions []int32 `json:"partitions"`
		To         string  `json:"to"`
		Offset     int64   `json:"offset"`
		Timestamp  string  `json:"timestamp"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		return kafka.OffsetReset{}, err
	}
	reset := kafka.OffsetReset{Topic: body.Topic, Partitions: body.Partitions, To: kafka.ResetTo(body.To), Offset: body.Offset}
	if reset.Topic == "" {
		return reset, errors.New("topic is required")
	}
	if !slices.Contains([]kafka.ResetTo{kafka.ResetEarliest, kafka.ResetLatest, kafka.ResetOffset, kafka.ResetShift, kafka.ResetTimestamp}, reset.To) {
		return reset, errors.New("to: expected earliest, latest, offset, shift or timestamp")
	}
	if reset.To == kafka.ResetTimestamp {
		parsed, err := kafka.ParseTime(body.Timestamp)
		if err != nil {
			return reset, errors.New("timestamp: expected RFC3339 or unix milliseconds")
		}
		reset.Timestamp = parsed
	}
	return reset, nil
}

func (a *api) resetOffsets(w http.ResponseWriter, r *http.Request) {
	reset, err := parseReset(w, r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := a.clusters.ResetOffsets(r.Context(), r.PathValue("cluster"), r.PathValue("group"), reset); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) deleteGroup(w http.ResponseWriter, r *http.Request) {
	if err := a.clusters.DeleteGroup(r.Context(), r.PathValue("cluster"), r.PathValue("group")); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// moveReplicas takes {"replicas": {"0": [1, 2], "1": [2, 3]}}: partition to
// brokers, the first broker being the preferred leader.
func (a *api) moveReplicas(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Replicas map[int32][]int32 `json:"replicas"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := a.clusters.MoveReplicas(r.Context(), r.PathValue("cluster"), r.PathValue("topic"), body.Replicas); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func (a *api) cancelMoves(w http.ResponseWriter, r *http.Request) {
	if err := a.clusters.CancelMoves(r.Context(), r.PathValue("cluster"), r.PathValue("topic")); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
