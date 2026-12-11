// Package schema talks to a Confluent-compatible Schema Registry: it decodes
// messages in the Confluent wire format (Avro, Protobuf, JSON Schema) to JSON
// and lists and manages subjects.
package schema

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bufbuild/protocompile"
	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/sr"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/victornguen/KUI/internal/tlsconfig"
)

// Config is the Schema Registry of a cluster.
type Config struct {
	URL      string            `yaml:"url"`
	Username string            `yaml:"username"`
	Password string            `yaml:"password"`
	TLS      *tlsconfig.Config `yaml:"tls"`
}

const (
	requestTimeout = 10 * time.Second
	// failureTTL is how long a schema that failed to load is not retried.
	failureTTL = time.Minute
	maxCached  = 10_000
)

// Registry is a Schema Registry client with a cache of decoders by schema ID.
type Registry struct {
	client *sr.Client
	mu     sync.Mutex
	cache  map[int]*decoder
}

type decoder struct {
	kind     string
	subject  string
	err      error
	failedAt time.Time
	avro     avro.Schema
	proto    protoreflect.FileDescriptor
}

// New creates the client; it does no network I/O.
func New(config Config) (*Registry, error) {
	if config.URL == "" {
		return nil, errors.New("schemaRegistry.url is required")
	}
	httpClient, err := tlsconfig.HTTPClient(config.TLS)
	if err != nil {
		return nil, fmt.Errorf("schemaRegistry.tls: %w", err)
	}
	options := []sr.ClientOpt{sr.URLs(strings.Split(config.URL, ",")...), sr.HTTPClient(httpClient), sr.UserAgent("kui")}
	if config.Username != "" {
		options = append(options, sr.BasicAuth(config.Username, config.Password))
	}
	client, err := sr.NewClient(options...)
	if err != nil {
		return nil, err
	}
	return &Registry{client: client, cache: map[int]*decoder{}}, nil
}

// Decoded tells how a payload was decoded.
type Decoded struct {
	ID      int
	Type    string // AVRO, PROTOBUF or JSON
	Subject string
	// Error: the payload names a known schema but could not be decoded with it.
	Error string
}

// Decode turns a payload in the Confluent wire format (magic byte 0, a 4-byte
// schema ID, then the encoded data) into JSON. Anything else, or a schema ID
// the registry does not know, comes back unchanged with a nil Decoded.
func (r *Registry) Decode(ctx context.Context, data []byte) ([]byte, *Decoded) {
	if r == nil || len(data) < 5 || data[0] != 0 {
		return data, nil
	}
	var header sr.ConfluentHeader
	id, payload, err := header.DecodeID(data)
	if err != nil {
		return data, nil
	}
	found := r.decoder(ctx, id)
	if found.err != nil {
		var response *sr.ResponseError
		if errors.As(found.err, &response) && response.StatusCode == http.StatusNotFound {
			return data, nil // not wire format after all, just bytes that start with 0
		}
		return data, &Decoded{ID: id, Error: "schema " + strconv.Itoa(id) + ": " + found.err.Error()}
	}
	result := &Decoded{ID: id, Type: found.kind, Subject: found.subject}
	decoded, err := found.decode(header, payload)
	if err != nil {
		result.Error = err.Error()
		return data, result
	}
	return decoded, result
}

func (d *decoder) decode(header sr.ConfluentHeader, payload []byte) ([]byte, error) {
	switch d.kind {
	case "JSON":
		if !json.Valid(payload) {
			return nil, errors.New("not valid JSON")
		}
		return payload, nil
	case "AVRO":
		var value any
		if err := avro.Unmarshal(d.avro, payload, &value); err != nil {
			return nil, fmt.Errorf("avro: %w", err)
		}
		// hamba/avro yields nil without an error when the data ends early.
		if value == nil && d.avro.Type() != avro.Null && d.avro.Type() != avro.Union {
			return nil, errors.New("avro: data is shorter than the schema")
		}
		return json.Marshal(jsonSafe(value))
	case "PROTOBUF":
		indexes, rest, err := header.DecodeIndex(payload, 64)
		if err != nil {
			return nil, fmt.Errorf("protobuf message index: %w", err)
		}
		descriptor, err := messageAt(d.proto, indexes)
		if err != nil {
			return nil, err
		}
		message := dynamicpb.NewMessage(descriptor)
		if err := proto.Unmarshal(rest, message); err != nil {
			return nil, fmt.Errorf("protobuf: %w", err)
		}
		encoded, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(message)
		if err != nil {
			return nil, err
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, encoded); err != nil {
			return nil, err
		}
		return compact.Bytes(), nil
	}
	return nil, fmt.Errorf("unsupported schema type %s", d.kind)
}

// messageAt follows Confluent message indexes: the first picks a top-level
// message of the file, each next one a nested message.
func messageAt(file protoreflect.FileDescriptor, indexes []int) (protoreflect.MessageDescriptor, error) {
	if len(indexes) == 0 {
		indexes = []int{0}
	}
	messages := file.Messages()
	var result protoreflect.MessageDescriptor
	for _, index := range indexes {
		if index < 0 || index >= messages.Len() {
			return nil, fmt.Errorf("protobuf message index %v out of range", indexes)
		}
		result = messages.Get(index)
		messages = result.Messages()
	}
	return result, nil
}

// jsonSafe turns Avro's generic values into ones encoding/json can write:
// maps with non-string keys do not occur in Avro, but fixed is a byte array.
func jsonSafe(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		for key, item := range typed {
			typed[key] = jsonSafe(item)
		}
	case []any:
		for index, item := range typed {
			typed[index] = jsonSafe(item)
		}
	}
	return value
}

func (r *Registry) decoder(ctx context.Context, id int) *decoder {
	r.mu.Lock()
	cached, ok := r.cache[id]
	r.mu.Unlock()
	if ok && (cached.err == nil || time.Since(cached.failedAt) < failureTTL) {
		return cached
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	built := r.build(ctx, id)
	if built.err != nil {
		built.failedAt = time.Now()
	}
	r.mu.Lock()
	if len(r.cache) >= maxCached {
		r.cache = map[int]*decoder{}
	}
	r.cache[id] = built
	r.mu.Unlock()
	return built
}

func (r *Registry) build(ctx context.Context, id int) *decoder {
	schema, err := r.client.SchemaByID(ctx, id)
	if err != nil {
		return &decoder{err: err}
	}
	result := &decoder{kind: typeName(schema.Type)}
	if usages, err := r.client.SchemaUsagesByID(ctx, id); err == nil && len(usages) > 0 {
		result.subject = usages[0].Subject
	}
	switch schema.Type {
	case sr.TypeAvro:
		cache := &avro.SchemaCache{}
		if result.err = r.walkReferences(ctx, schema.References, map[string]bool{}, func(_ string, text string) error {
			_, err := avro.ParseWithCache(text, "", cache)
			return err
		}); result.err == nil {
			result.avro, result.err = avro.ParseWithCache(schema.Schema, "", cache)
		}
	case sr.TypeProtobuf:
		files := map[string]string{}
		if result.err = r.walkReferences(ctx, schema.References, map[string]bool{}, func(name, text string) error {
			files[name] = text
			return nil
		}); result.err == nil {
			result.proto, result.err = compileProto(ctx, schema.Schema, files)
		}
	case sr.TypeJSON:
	}
	return result
}

// walkReferences visits referenced schemas, dependencies first.
func (r *Registry) walkReferences(ctx context.Context, references []sr.SchemaReference, seen map[string]bool, visit func(name, text string) error) error {
	for _, reference := range references {
		key := reference.Subject + "/" + strconv.Itoa(reference.Version)
		if seen[key] {
			continue
		}
		seen[key] = true
		referenced, err := r.client.SchemaByVersion(ctx, reference.Subject, reference.Version)
		if err != nil {
			return fmt.Errorf("reference %s: %w", reference.Name, err)
		}
		if err := r.walkReferences(ctx, referenced.References, seen, visit); err != nil {
			return err
		}
		if err := visit(reference.Name, referenced.Schema.Schema); err != nil {
			return fmt.Errorf("reference %s: %w", reference.Name, err)
		}
	}
	return nil
}

func compileProto(ctx context.Context, text string, imports map[string]string) (protoreflect.FileDescriptor, error) {
	const main = "kui-main.proto"
	files := map[string]string{main: text}
	for name, body := range imports {
		files[name] = body
	}
	compiler := protocompile.Compiler{
		Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{Accessor: protocompile.SourceAccessorFromMap(files)}),
	}
	compiled, err := compiler.Compile(ctx, main)
	if err != nil {
		return nil, fmt.Errorf("protobuf schema: %w", err)
	}
	return compiled[0], nil
}

func typeName(kind sr.SchemaType) string {
	switch kind {
	case sr.TypeProtobuf:
		return "PROTOBUF"
	case sr.TypeJSON:
		return "JSON"
	}
	return "AVRO"
}

// HTTPError is a registry error with the status to answer with.
type HTTPError struct {
	Status  int
	Message string
}

func (e *HTTPError) Error() string   { return e.Message }
func (e *HTTPError) HTTPStatus() int { return e.Status }

// wrap passes the registry's 4xx answers through and turns anything else into 502.
func wrap(err error) error {
	if err == nil {
		return nil
	}
	var response *sr.ResponseError
	if errors.As(err, &response) {
		status := response.StatusCode
		if status < 400 || status >= 500 {
			status = http.StatusBadGateway
		}
		return &HTTPError{Status: status, Message: "schema registry: " + cmpOr(response.Message, response.Error())}
	}
	return &HTTPError{Status: http.StatusBadGateway, Message: "schema registry is unavailable: " + err.Error()}
}

func cmpOr(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}

// Subject is a subject with its latest schema.
type Subject struct {
	Name     string
	Type     string
	Version  int
	ID       int
	Versions []int
	Schema   string
	// References are the schemas this one imports.
	References    []sr.SchemaReference
	Compatibility string
	Error         string
}

// Subjects lists subjects with their latest version, sorted by name.
func (r *Registry) Subjects(ctx context.Context) ([]Subject, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*requestTimeout)
	defer cancel()
	names, err := r.client.Subjects(ctx)
	if err != nil {
		return nil, wrap(err)
	}
	slices.Sort(names)
	result := make([]Subject, len(names))
	var wait sync.WaitGroup
	limit := make(chan struct{}, 8)
	for index, name := range names {
		wait.Go(func() {
			limit <- struct{}{}
			defer func() { <-limit }()
			result[index] = Subject{Name: name}
			latest, err := r.client.SchemaByVersion(ctx, name, -1)
			if err != nil {
				result[index].Error = wrap(err).Error()
				return
			}
			result[index].Type, result[index].Version, result[index].ID = typeName(latest.Type), latest.Version, latest.ID
		})
	}
	wait.Wait()
	return result, nil
}

// Subject returns one version (-1: latest) with the list of versions and the
// compatibility level.
func (r *Registry) Subject(ctx context.Context, name string, version int) (Subject, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	schema, err := r.client.SchemaByVersion(ctx, name, version)
	if err != nil {
		return Subject{}, wrap(err)
	}
	versions, err := r.client.SubjectVersions(ctx, name)
	if err != nil {
		return Subject{}, wrap(err)
	}
	result := Subject{
		Name: name, Type: typeName(schema.Type), Version: schema.Version, ID: schema.ID, Versions: versions,
		Schema: schema.Schema.Schema, References: schema.References,
	}
	for _, compatibility := range r.client.Compatibility(sr.WithParams(ctx, sr.DefaultToGlobal), name) {
		if compatibility.Err == nil {
			result.Compatibility = compatibility.Level.String()
		}
	}
	return result, nil
}

// NewSchema is a schema to register under a subject.
type NewSchema struct {
	Type       string
	Schema     string
	References []sr.SchemaReference
}

// Create registers a new version; the registry refuses an incompatible one.
func (r *Registry) Create(ctx context.Context, subject string, schema NewSchema) (Subject, error) {
	kind := sr.TypeAvro
	switch strings.ToUpper(schema.Type) {
	case "PROTOBUF":
		kind = sr.TypeProtobuf
	case "JSON":
		kind = sr.TypeJSON
	case "AVRO", "":
	default:
		return Subject{}, &HTTPError{Status: http.StatusBadRequest, Message: "type: expected AVRO, PROTOBUF or JSON"}
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	created, err := r.client.CreateSchema(ctx, subject, sr.Schema{Schema: schema.Schema, Type: kind, References: schema.References})
	if err != nil {
		return Subject{}, wrap(err)
	}
	return Subject{Name: subject, Version: created.Version, ID: created.ID, Type: typeName(kind)}, nil
}

// SetCompatibility sets the level of a subject, e.g. BACKWARD or NONE.
func (r *Registry) SetCompatibility(ctx context.Context, subject, level string) error {
	var parsed sr.CompatibilityLevel
	if err := parsed.UnmarshalText([]byte(strings.ToUpper(level))); err != nil {
		return &HTTPError{Status: http.StatusBadRequest, Message: "compatibility: " + err.Error()}
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	for _, result := range r.client.SetCompatibility(ctx, sr.SetCompatibility{Level: parsed}, subject) {
		if result.Err != nil {
			return wrap(result.Err)
		}
	}
	return nil
}

// Delete soft-deletes a subject, or one version of it when version > 0.
// Permanent deletion is left to the registry's own tools on purpose.
func (r *Registry) Delete(ctx context.Context, subject string, version int) error {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if version > 0 {
		return wrap(r.client.DeleteSchema(ctx, subject, version, sr.SoftDelete))
	}
	_, err := r.client.DeleteSubject(ctx, subject, sr.SoftDelete)
	return wrap(err)
}
