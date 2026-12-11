package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net/http"
	"strconv"

	"github.com/victornguen/KUI/internal/kafka"
)

const timestampLayout = "2006-01-02T15:04:05.000Z07:00"

type api struct {
	clusters *kafka.Clusters
	auth     *auth
	logger   *slog.Logger
}

func (a *api) register(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/me", a.me)
	mux.HandleFunc("GET /api/v1/clusters", a.listClusters)
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/topics", a.listTopics)
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/topics/{topic}/messages", a.listMessages)
	mux.HandleFunc("POST /api/v1/clusters/{cluster}/topics/{topic}/messages", a.produceMessage)
	mux.HandleFunc("GET /api/v1/query/check", a.checkQuery)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func (a *api) kafkaError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, kafka.ErrNotFound) {
		writeError(w, http.StatusNotFound, "cluster, topic or partition not found")
		return
	}
	if errors.Is(err, kafka.ErrReadOnly) {
		writeError(w, http.StatusForbidden, "the cluster is read-only")
		return
	}
	a.logger.WarnContext(r.Context(), "kafka request failed", slog.Any("error", err))
	writeError(w, http.StatusServiceUnavailable, "Kafka is unavailable: "+err.Error())
}

func (a *api) me(w http.ResponseWriter, r *http.Request) {
	user, _ := a.auth.session(r)
	writeJSON(w, http.StatusOK, struct {
		AuthEnabled bool   `json:"authEnabled"`
		Email       string `json:"email,omitempty"`
		Name        string `json:"name,omitempty"`
	}{a.auth.enabled(), user.Email, user.Name})
}

type item struct {
	Name     string `json:"name"`
	ReadOnly bool   `json:"readOnly"`
}

func (a *api) listClusters(w http.ResponseWriter, _ *http.Request) {
	items := []item{}
	for _, name := range a.clusters.Names() {
		items = append(items, item{Name: name, ReadOnly: a.clusters.ReadOnly(name)})
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

type partitionItem struct {
	ID   int32 `json:"id"`
	Low  int64 `json:"low"`
	High int64 `json:"high"`
}

type topicItem struct {
	Name       string          `json:"name"`
	Internal   bool            `json:"internal"`
	Partitions []partitionItem `json:"partitions"`
}

func (a *api) listTopics(w http.ResponseWriter, r *http.Request) {
	topics, err := a.clusters.Topics(r.Context(), r.PathValue("cluster"))
	if err != nil {
		a.kafkaError(w, r, err)
		return
	}
	items := make([]topicItem, 0, len(topics))
	for _, topic := range topics {
		next := topicItem{Name: topic.Name, Internal: topic.Internal, Partitions: make([]partitionItem, 0, len(topic.Partitions))}
		for _, partition := range topic.Partitions {
			next.Partitions = append(next.Partitions, partitionItem(partition))
		}
		items = append(items, next)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

type headerItem struct {
	Key   string        `json:"key"`
	Value kafka.Payload `json:"value"`
}

type messageItem struct {
	Partition int32          `json:"partition"`
	Offset    int64          `json:"offset"`
	Timestamp string         `json:"timestamp"`
	Key       *kafka.Payload `json:"key"`
	Value     *kafka.Payload `json:"value"`
	Headers   []headerItem   `json:"headers"`
}

// parseMessagesQuery validates the query string of the messages endpoint.
func parseMessagesQuery(r *http.Request) (kafka.Query, error) {
	values := r.URL.Query()
	integer := func(name string, fallback, low, high int64) (int64, error) {
		raw := values.Get(name)
		if raw == "" {
			return fallback, nil
		}
		number, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || number < low || number > high {
			return 0, fmt.Errorf("%s: expected an integer in [%d, %d]", name, low, high)
		}
		return number, nil
	}
	query := kafka.Query{Topic: r.PathValue("topic"), From: kafka.From(values.Get("from"))}
	partition, err := integer("partition", -1, -1, 1<<31-1)
	if err != nil {
		return query, err
	}
	query.Partition = int32(partition)
	if query.Offset, err = integer("offset", 0, 0, 1<<62); err != nil {
		return query, err
	}
	if query.Limit, err = integer("limit", 50, 1, 500); err != nil {
		return query, err
	}
	scan, err := integer("scan", 1000, 1, 100000)
	if err != nil {
		return query, err
	}
	switch query.From {
	case "":
		query.From = kafka.FromEnd
	case kafka.FromEnd, kafka.FromBeginning:
	case kafka.FromOffset:
		if query.Partition == kafka.AllPartitions {
			return query, errors.New("partition: required for from=offset")
		}
	case kafka.FromTimestamp:
		if query.Timestamp, err = kafka.ParseTime(values.Get("timestamp")); err != nil {
			return query, errors.New("timestamp: expected RFC3339 or unix milliseconds")
		}
	default:
		return query, errors.New("from: expected end, beginning, offset or timestamp")
	}
	q := values.Get("q")
	if len(q) > 2000 {
		return query, errors.New("q: too long")
	}
	filter, err := kafka.ParseFilter(q)
	if err != nil {
		return query, fmt.Errorf("q: %w", err)
	}
	if filter != nil {
		query.Scan = scan
		// The filter sees headers already redacted, the way the user sees them.
		query.Match = func(record kafka.Record) bool {
			record.Headers = kafka.RedactHeaders(record.Headers)
			return filter.Match(record)
		}
	}
	return query, nil
}

func (a *api) listMessages(w http.ResponseWriter, r *http.Request) {
	query, err := parseMessagesQuery(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	result, err := a.clusters.Read(r.Context(), r.PathValue("cluster"), query)
	if err != nil {
		a.kafkaError(w, r, err)
		return
	}
	items := make([]messageItem, 0, len(result.Records))
	for _, record := range result.Records {
		message := messageItem{
			Partition: record.Partition,
			Offset:    record.Offset,
			Timestamp: record.Timestamp.UTC().Format(timestampLayout),
			Key:       kafka.EncodePayload(record.Key),
			Value:     kafka.EncodePayload(record.Value),
			Headers:   []headerItem{},
		}
		for _, header := range kafka.RedactHeaders(record.Headers) {
			value := kafka.Payload{}
			if encoded := kafka.EncodePayload(header.Value); encoded != nil {
				value = *encoded
			}
			message.Headers = append(message.Headers, headerItem{Key: header.Key, Value: value})
		}
		items = append(items, message)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items": items, "scanned": result.Scanned, "complete": result.Complete, "limit_reached": result.LimitReached,
	})
}

// maxProduceBody matches the default Kafka message.max.bytes (1 MiB) plus JSON overhead.
const maxProduceBody = 2 << 20

type produceRequest struct {
	Key     *string `json:"key"`
	Value   *string `json:"value"`
	Headers []struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	} `json:"headers"`
}

// parseProduceRequest reads the JSON body of the produce endpoint. Key, value
// and headers are UTF-8 text; a null key or value is sent as null (a null
// value is a tombstone on compacted topics).
func parseProduceRequest(w http.ResponseWriter, r *http.Request) (key, value []byte, headers []kafka.Header, err error) {
	// Browsers cannot send application/json cross-site without a CORS
	// preflight, which this server never allows: this blocks CSRF.
	if mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); mediaType != "application/json" {
		return nil, nil, nil, errors.New("expected Content-Type: application/json")
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxProduceBody))
	decoder.DisallowUnknownFields()
	var body produceRequest
	if err := decoder.Decode(&body); err != nil {
		return nil, nil, nil, fmt.Errorf("invalid body: %w", err)
	}
	if body.Key != nil {
		key = []byte(*body.Key)
	}
	if body.Value != nil {
		value = []byte(*body.Value)
	}
	for _, header := range body.Headers {
		if header.Key == "" {
			return nil, nil, nil, errors.New("header key is required")
		}
		headers = append(headers, kafka.Header{Key: header.Key, Value: []byte(header.Value)})
	}
	return key, value, headers, nil
}

func (a *api) produceMessage(w http.ResponseWriter, r *http.Request) {
	key, value, headers, err := parseProduceRequest(w, r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	cluster, topic := r.PathValue("cluster"), r.PathValue("topic")
	record, err := a.clusters.Produce(r.Context(), cluster, topic, key, value, headers)
	if err != nil {
		a.kafkaError(w, r, err)
		return
	}
	user, _ := a.auth.session(r)
	a.logger.InfoContext(r.Context(), "message produced", slog.String("cluster", cluster), slog.String("topic", topic),
		slog.Int("partition", int(record.Partition)), slog.Int64("offset", record.Offset), slog.String("user", user.Email))
	writeJSON(w, http.StatusCreated, map[string]any{
		"partition": record.Partition, "offset": record.Offset, "timestamp": record.Timestamp.UTC().Format(timestampLayout),
	})
}

func (a *api) checkQuery(w http.ResponseWriter, r *http.Request) {
	var queryError *kafka.QueryError
	if _, err := kafka.ParseFilter(r.URL.Query().Get("q")); errors.As(err, &queryError) {
		writeJSON(w, http.StatusOK, map[string]any{"error": map[string]any{"position": queryError.Position, "message": queryError.Message}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"error": nil})
}
