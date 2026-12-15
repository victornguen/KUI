package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/victornguen/KUI/internal/kafka"
	"github.com/victornguen/KUI/internal/schema"
)

const timestampLayout = "2006-01-02T15:04:05.000Z07:00"

type api struct {
	clusters *kafka.Clusters
	auth     *auth
	logger   *slog.Logger
	// tails bounds concurrent live tails: each is its own Kafka consumer.
	tails     chan struct{}
	tailSlots tailSlots
	addons    []AddonConfig
}

func (a *api) register(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/me", a.me)
	mux.HandleFunc("GET /api/v1/clusters", a.listClusters)
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/topics", a.listTopics)
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/topics/{topic}/messages", a.listMessages)
	mux.HandleFunc("POST /api/v1/clusters/{cluster}/topics/{topic}/messages", a.write(RoleProducer, a.produceMessage))
	mux.HandleFunc("POST /api/v1/clusters/{cluster}/topics/{topic}/messages/{partition}/{offset}/copy", a.write(RoleProducer, a.copyMessage))
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/topics/{topic}/tail", a.tail)
	mux.HandleFunc("GET /api/v1/query/check", a.checkQuery)
	mux.HandleFunc("GET /api/v1/addons", a.listAddons)
	a.registerAdmin(mux)
	a.registerSchemas(mux)
	a.registerConnect(mux)
	a.registerKsql(mux)
	a.registerSecurity(mux)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

// statusError is an error of an HTTP upstream (Schema Registry, Kafka Connect)
// or of request validation, carrying the status to answer with.
type statusError interface{ HTTPStatus() int }

// fail answers with the status that fits err: Kafka error codes are mapped
// so the UI can tell "not allowed" or "already exists" from an outage.
func (a *api) fail(w http.ResponseWriter, r *http.Request, err error) {
	var upstream statusError
	status := http.StatusServiceUnavailable
	switch {
	case errors.As(err, &upstream):
		status = upstream.HTTPStatus()
	case errors.Is(err, kafka.ErrNotFound), errors.Is(err, kafka.ErrNoRegistry), errors.Is(err, kafka.ErrNoKsql), errors.Is(err, kerr.UnknownTopicOrPartition), errors.Is(err, kerr.GroupIDNotFound),
		errors.Is(err, kerr.ResourceNotFound):
		status = http.StatusNotFound
	case errors.Is(err, kafka.ErrProtected), errors.Is(err, kerr.TopicAuthorizationFailed), errors.Is(err, kerr.GroupAuthorizationFailed),
		errors.Is(err, kerr.ClusterAuthorizationFailed), errors.Is(err, kerr.SecurityDisabled):
		status = http.StatusForbidden
	case errors.Is(err, kafka.ErrGroupActive), errors.Is(err, kerr.TopicAlreadyExists), errors.Is(err, kerr.NonEmptyGroup),
		errors.Is(err, kerr.UnknownMemberID), errors.Is(err, kerr.RebalanceInProgress), errors.Is(err, kerr.DuplicateResource), errors.Is(err, kerr.ReassignmentInProgress):
		status = http.StatusConflict
	case errors.Is(err, kerr.InvalidConfig), errors.Is(err, kerr.InvalidPartitions), errors.Is(err, kerr.InvalidReplicationFactor),
		errors.Is(err, kerr.InvalidTopicException), errors.Is(err, kerr.PolicyViolation), errors.Is(err, kerr.InvalidRequest),
		errors.Is(err, kerr.InvalidReplicaAssignment), errors.Is(err, kerr.InvalidRecord), errors.Is(err, kerr.MessageTooLarge),
		errors.Is(err, kerr.RecordListTooLarge), errors.Is(err, kerr.InvalidPrincipalType), errors.Is(err, kerr.UnsupportedSaslMechanism):
		status = http.StatusBadRequest
	}
	if status == http.StatusNotFound && errors.Is(err, kafka.ErrNotFound) {
		// "kafka: ... not found: no such ACL" reads better as "no such ACL".
		message, wrapped := strings.CutPrefix(err.Error(), kafka.ErrNotFound.Error()+": ")
		if !wrapped {
			message = "cluster, topic or partition not found"
		}
		writeError(w, status, message)
		return
	}
	if status >= http.StatusInternalServerError {
		a.logger.WarnContext(r.Context(), "request failed", slog.String("path", r.URL.Path), slog.Any("error", err))
		writeError(w, status, "Kafka is unavailable: "+err.Error())
		return
	}
	writeError(w, status, err.Error())
}

// maxBody bounds request bodies; Kafka's default message.max.bytes is 1 MiB.
const maxBody = 2 << 20

// decodeJSON reads a JSON body, refusing unknown fields.
func decodeJSON(w http.ResponseWriter, r *http.Request, target any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("invalid body: %w", err)
	}
	return nil
}

// role is the user's effective role on a cluster: readOnly caps it at viewer.
func (a *api) role(r *http.Request, cluster string) Role {
	role := a.auth.role(r, cluster)
	if a.clusters.ReadOnly(cluster) {
		role = min(role, RoleViewer)
	}
	return role
}

// write guards a handler that changes something. It refuses cross-site
// requests (browsers cannot send application/json cross-site without a CORS
// preflight, which this server never allows), checks the role on the
// {cluster} of the path and writes an audit log line for every attempt.
func (a *api) write(need Role, handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cluster := r.PathValue("cluster")
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		if mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); mediaType != "application/json" {
			writeError(recorder, http.StatusUnsupportedMediaType, "expected Content-Type: application/json")
		} else if have := a.role(r, cluster); have < need {
			writeError(recorder, http.StatusForbidden, fmt.Sprintf("this needs the %s role on cluster %q, you have %s", need, cluster, cmpOr(have.String(), "none")))
		} else {
			handler(recorder, r)
		}
		user, _ := a.auth.session(r)
		a.logger.InfoContext(r.Context(), "audit", slog.String("user", user.Email), slog.String("method", r.Method),
			slog.String("path", r.URL.Path), slog.Int("status", recorder.status))
	}
}

func (a *api) me(w http.ResponseWriter, r *http.Request) {
	user, _ := a.auth.session(r)
	_, loginToken := a.auth.loadTokens(r)
	writeJSON(w, http.StatusOK, struct {
		AuthEnabled bool   `json:"authEnabled"`
		Email       string `json:"email,omitempty"`
		Name        string `json:"name,omitempty"`
		// LoginToken tells whether produce requests can use fromLogin headers.
		LoginToken bool `json:"loginToken"`
	}{a.auth.enabled(), user.Email, user.Name, loginToken})
}

type item struct {
	Name string `json:"name"`
	// Role is what the user may do here: viewer, producer or admin.
	Role string `json:"role"`
	// SchemaRegistry tells whether the schema browser is available.
	SchemaRegistry bool `json:"schemaRegistry"`
	// Connect tells whether Kafka Connect clusters are configured.
	Connect bool `json:"connect"`
	// KsqlDB tells whether the ksqlDB page is available; KsqlStatements
	// whether admins may run statements and queries there.
	KsqlDB         bool `json:"ksqldb"`
	KsqlStatements bool `json:"ksqlStatements"`
}

func (a *api) listClusters(w http.ResponseWriter, r *http.Request) {
	items := []item{}
	for _, name := range a.clusters.Names() {
		if a.role(r, name) == RoleNone {
			continue
		}
		_, registryErr := a.clusters.Registry(name)
		connects, _ := a.clusters.Connects(name)
		ksqlClient, ksqlErr := a.clusters.Ksql(name)
		items = append(items, item{
			Name: name, Role: a.role(r, name).String(), SchemaRegistry: registryErr == nil, Connect: len(connects) > 0,
			KsqlDB: ksqlErr == nil, KsqlStatements: ksqlErr == nil && ksqlClient.BypassMasking(),
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

type headerItem struct {
	Key    string        `json:"key"`
	Value  kafka.Payload `json:"value"`
	Masked bool          `json:"masked,omitempty"`
}

type messageItem struct {
	Partition int32          `json:"partition"`
	Offset    int64          `json:"offset"`
	Timestamp string         `json:"timestamp"`
	Key       *kafka.Payload `json:"key"`
	Value     *kafka.Payload `json:"value"`
	Headers   []headerItem   `json:"headers"`
	// KeySchema and ValueSchema tell which schema decoded key or value.
	KeySchema   *schemaRef `json:"keySchema,omitempty"`
	ValueSchema *schemaRef `json:"valueSchema,omitempty"`
	// KeyFormat and ValueFormat tell which configured serde decoded them.
	KeyFormat   *formatRef `json:"keyFormat,omitempty"`
	ValueFormat *formatRef `json:"valueFormat,omitempty"`
	// Masked: masking changed the key or value, or withheld it.
	Masked bool `json:"masked,omitempty"`
}

type formatRef struct {
	Name  string `json:"name"`
	Error string `json:"error,omitempty"`
}

func toFormatRef(format *kafka.Format) *formatRef {
	if format == nil {
		return nil
	}
	return &formatRef{Name: format.Name, Error: format.Error}
}

type schemaRef struct {
	ID      int    `json:"id"`
	Type    string `json:"type,omitempty"`
	Subject string `json:"subject,omitempty"`
	Message string `json:"message,omitempty"`
	Error   string `json:"error,omitempty"`
}

func toSchemaRef(decoded *schema.Decoded) *schemaRef {
	if decoded == nil {
		return nil
	}
	return &schemaRef{ID: decoded.ID, Type: decoded.Type, Subject: decoded.Subject, Message: decoded.Message, Error: decoded.Error}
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
		// The filter sees records already masked, the way the user sees them.
		query.Match = filter.Match
	}
	return query, nil
}

func toMessageItem(record kafka.Record) messageItem {
	message := messageItem{
		Partition:   record.Partition,
		Offset:      record.Offset,
		Timestamp:   record.Timestamp.UTC().Format(timestampLayout),
		Key:         kafka.EncodePayload(record.Key),
		Value:       kafka.EncodePayload(record.Value),
		Headers:     []headerItem{},
		KeySchema:   toSchemaRef(record.KeySchema),
		ValueSchema: toSchemaRef(record.ValueSchema),
		KeyFormat:   toFormatRef(record.KeyFormat),
		ValueFormat: toFormatRef(record.ValueFormat),
		Masked:      record.Masked,
	}
	for _, header := range record.Headers {
		value := kafka.Payload{}
		if encoded := kafka.EncodePayload(header.Value); encoded != nil {
			value = *encoded
		}
		message.Headers = append(message.Headers, headerItem{Key: header.Key, Value: value, Masked: header.Masked})
	}
	return message
}

func (a *api) listMessages(w http.ResponseWriter, r *http.Request) {
	query, err := parseMessagesQuery(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	result, err := a.clusters.Read(r.Context(), r.PathValue("cluster"), query)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	items := make([]messageItem, 0, len(result.Records))
	for _, record := range result.Records {
		items = append(items, toMessageItem(record))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items": items, "scanned": result.Scanned, "complete": result.Complete, "limit_reached": result.LimitReached,
	})
}

type produceRequest struct {
	Partition *int32  `json:"partition"`
	Key       *string `json:"key"`
	Value     *string `json:"value"`
	// KeySchema and ValueSchema encode the JSON key or value with a schema
	// of the Schema Registry.
	KeySchema   *schemaChoice `json:"keySchema"`
	ValueSchema *schemaChoice `json:"valueSchema"`
	// KeySerde and ValueSerde encode with the topic's configured format.
	KeySerde   bool `json:"keySerde"`
	ValueSerde bool `json:"valueSerde"`
	Headers    []struct {
		Key   string `json:"key"`
		Value string `json:"value"`
		// FromLogin fills the value with the user's OIDC access token:
		// "bearer" as "Bearer <token>", "token" as the bare token.
		FromLogin string `json:"fromLogin"`
	} `json:"headers"`
}

type schemaChoice struct {
	Subject string `json:"subject"`
	// Version 0 or absent means the latest.
	Version int `json:"version"`
	// Message is the Protobuf message's full name; empty is the first one.
	Message string `json:"message"`
}

// encodeWith encodes data with the chosen schema; nothing to encode is an error.
func (a *api) encodeWith(r *http.Request, choice *schemaChoice, data []byte, part string) ([]byte, error) {
	if choice == nil {
		return data, nil
	}
	if data == nil {
		return nil, &schema.HTTPError{Status: http.StatusBadRequest, Message: part + ": a null " + part + " cannot be encoded with a schema"}
	}
	if choice.Subject == "" || choice.Version < 0 {
		return nil, &schema.HTTPError{Status: http.StatusBadRequest, Message: part + "Schema: subject is required, version must not be negative"}
	}
	registry, err := a.clusters.Registry(r.PathValue("cluster"))
	if err != nil {
		return nil, err
	}
	version := choice.Version
	if version == 0 {
		version = -1
	}
	encoded, _, err := registry.Encode(r.Context(), choice.Subject, version, choice.Message, data)
	return encoded, err
}

// parseProduceRequest reads the JSON body of the produce endpoint. Key, value
// and headers are UTF-8 text; a null key or value is sent as null (a null
// value is a tombstone on compacted topics).
func parseProduceRequest(w http.ResponseWriter, r *http.Request, body *produceRequest) (kafka.Message, error) {
	if err := decodeJSON(w, r, body); err != nil {
		return kafka.Message{}, err
	}
	message := kafka.Message{Partition: body.Partition}
	if body.Partition != nil && *body.Partition < 0 {
		return kafka.Message{}, errors.New("partition must not be negative")
	}
	if body.Key != nil {
		message.Key = []byte(*body.Key)
	}
	if body.Value != nil {
		message.Value = []byte(*body.Value)
	}
	for _, header := range body.Headers {
		if header.Key == "" {
			return kafka.Message{}, errors.New("header key is required")
		}
		if header.FromLogin != "" && (header.Value != "" || (header.FromLogin != "bearer" && header.FromLogin != "token")) {
			return kafka.Message{}, errors.New(`header fromLogin: expected "bearer" or "token", and no value`)
		}
		message.Headers = append(message.Headers, kafka.Header{Key: header.Key, Value: []byte(header.Value)})
	}
	return message, nil
}

func producedJSON(record kafka.Record) map[string]any {
	return map[string]any{"partition": record.Partition, "offset": record.Offset, "timestamp": record.Timestamp.UTC().Format(timestampLayout)}
}

func (a *api) produceMessage(w http.ResponseWriter, r *http.Request) {
	var body produceRequest
	message, err := parseProduceRequest(w, r, &body)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if (body.KeySerde && body.KeySchema != nil) || (body.ValueSerde && body.ValueSchema != nil) {
		writeError(w, http.StatusBadRequest, "choose a schema or the topic's format, not both")
		return
	}
	if message.Key, err = a.encodeWith(r, body.KeySchema, message.Key, "key"); err == nil {
		message.Value, err = a.encodeWith(r, body.ValueSchema, message.Value, "value")
	}
	for index, header := range body.Headers {
		if err != nil || header.FromLogin == "" {
			continue
		}
		// Only into a masked header: read back unmasked, the token would reach the page.
		if !a.clusters.HidesHeader(header.Key) {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("fromLogin needs a header that masking.headers hides, so the token cannot be read back; %q is not", header.Key))
			return
		}
		var token string
		if token, err = a.auth.loginToken(w, r); err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, errLoginTokenExpired) {
				status = http.StatusUnauthorized
			}
			writeError(w, status, err.Error())
			return
		}
		if header.FromLogin == "bearer" {
			token = "Bearer " + token
		}
		message.Headers[index].Value = []byte(token)
	}
	cluster, topic := r.PathValue("cluster"), r.PathValue("topic")
	if err == nil && body.KeySerde && message.Key != nil {
		message.Key, err = a.clusters.Encode(cluster, topic, true, message.Key)
	}
	if err == nil && body.ValueSerde && message.Value != nil {
		message.Value, err = a.clusters.Encode(cluster, topic, false, message.Value)
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	record, err := a.clusters.Produce(r.Context(), r.PathValue("cluster"), r.PathValue("topic"), message)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, producedJSON(record))
}

// copyMessage produces an existing record to another topic, byte for byte.
func (a *api) copyMessage(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Topic string `json:"topic"`
	}
	partition, partitionErr := strconv.ParseInt(r.PathValue("partition"), 10, 32)
	offset, offsetErr := strconv.ParseInt(r.PathValue("offset"), 10, 64)
	if err := decodeJSON(w, r, &body); err != nil || body.Topic == "" || partitionErr != nil || offsetErr != nil {
		writeError(w, http.StatusBadRequest, "expected a numeric partition and offset and a body {\"topic\": \"target\"}")
		return
	}
	record, err := a.clusters.Copy(r.Context(), r.PathValue("cluster"), r.PathValue("topic"), int32(partition), offset, body.Topic)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, producedJSON(record))
}

func (a *api) checkQuery(w http.ResponseWriter, r *http.Request) {
	var queryError *kafka.QueryError
	if _, err := kafka.ParseFilter(r.URL.Query().Get("q")); errors.As(err, &queryError) {
		writeJSON(w, http.StatusOK, map[string]any{"error": map[string]any{"position": queryError.Position, "message": queryError.Message}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"error": nil})
}
