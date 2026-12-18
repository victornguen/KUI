// Package kafka reads and produces Kafka cluster records via franz-go.
//
// Reads are always group-less: a separate short-lived client fetches exact
// partition offsets, never joins a consumer group and never commits offsets.
package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	saslaws "github.com/twmb/franz-go/pkg/sasl/aws"
	"github.com/twmb/franz-go/pkg/sasl/oauth"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"

	"github.com/victornguen/KUI/internal/connect"
	"github.com/victornguen/KUI/internal/ksql"
	"github.com/victornguen/KUI/internal/schema"
	"github.com/victornguen/KUI/internal/serde"
	"github.com/victornguen/KUI/internal/tlsconfig"
)

const (
	clientID         = "kui"
	operationTimeout = 10 * time.Second
	readTimeout      = 5 * time.Second
	searchTimeout    = 15 * time.Second
)

// ClusterConfig is the connection to one cluster.
type ClusterConfig struct {
	Name string `yaml:"name"`
	// Brokers: an item may hold several, comma separated, as secret stores
	// often keep them ("${BROKERS}").
	Brokers []string    `yaml:"brokers"`
	TLS     *TLSConfig  `yaml:"tls"`
	SASL    *SASLConfig `yaml:"sasl"`
	// ReadOnly disables every change: producing, topics, offsets, schemas,
	// connectors, ACLs and users.
	ReadOnly bool `yaml:"readOnly"`
	// SchemaRegistry decodes Avro, Protobuf and JSON Schema messages and
	// enables the schema browser.
	SchemaRegistry *schema.Config `yaml:"schemaRegistry"`
	// Connect lists the Kafka Connect clusters that work with this cluster.
	Connect []connect.Config `yaml:"connect"`
	// KsqlDB enables the ksqlDB page: streams, tables, queries and statements.
	KsqlDB *ksql.Config `yaml:"ksqldb"`
	// ProtectedTopics are glob patterns of more topics nobody may change here,
	// e.g. a Schema Registry kafkastore.topic with a custom name.
	ProtectedTopics []string `yaml:"protectedTopics"`
	// Serdes set key and value formats of topics: Protobuf or Avro from
	// files, MessagePack, CBOR, numbers and more. They win over the registry.
	Serdes []serde.Config `yaml:"serdes"`
}

// TLSConfig enables TLS to the brokers.
type TLSConfig = tlsconfig.Config

// SASLConfig is SASL authentication: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512,
// AWS_MSK_IAM (credentials from the AWS default chain: environment, profile,
// IRSA, instance role) or OAUTHBEARER (OAuth client credentials).
type SASLConfig struct {
	Mechanism string       `yaml:"mechanism"`
	Username  string       `yaml:"username"`
	Password  string       `yaml:"password"`
	OAuth     *OAuthConfig `yaml:"oauth"`
}

// OAuthConfig gets OAUTHBEARER tokens with the client credentials grant.
type OAuthConfig struct {
	TokenURL     string   `yaml:"tokenURL"`
	ClientID     string   `yaml:"clientID"`
	ClientSecret string   `yaml:"clientSecret"`
	Scopes       []string `yaml:"scopes"`
	// Extensions are sent with the token, such as logicalCluster and
	// identityPoolId on Confluent Cloud.
	Extensions map[string]string `yaml:"extensions"`
}

type cluster struct {
	readOnly bool
	registry *schema.Registry
	connects []*connect.Client
	ksql     *ksql.Client
	// protectedTopics are glob patterns from the config.
	protectedTopics []string
	serdes          *serde.Set
	// history is set when metrics sampling is on.
	history *history
	options []kgo.Opt
	client  *kgo.Client
	admin   *kadm.Client
}

// Clusters holds long-lived clients of the configured clusters. The
// constructor does no network I/O: franz-go connects on the first request.
type Clusters struct {
	names    []string
	clusters map[string]*cluster
	masker   *Masker
}

// New creates the cluster clients. Every record read goes through masker.
func New(masker *Masker, configs ...ClusterConfig) (*Clusters, error) {
	result := &Clusters{clusters: make(map[string]*cluster, len(configs)), masker: masker}
	for _, config := range configs {
		options, err := clientOptions(config)
		if err == nil && result.clusters[config.Name] != nil {
			err = errors.New("duplicate cluster name")
		}
		for _, pattern := range config.ProtectedTopics {
			if _, matchErr := path.Match(pattern, ""); err == nil && matchErr != nil {
				err = fmt.Errorf("protectedTopics: bad pattern %q", pattern)
			}
		}
		var serdes *serde.Set
		if err == nil {
			serdes, err = serde.New(config.Serdes)
		}
		var registry *schema.Registry
		if err == nil && config.SchemaRegistry != nil {
			registry, err = schema.New(*config.SchemaRegistry)
		}
		var connects []*connect.Client
		for _, connectConfig := range config.Connect {
			var connectClient *connect.Client
			if err == nil {
				connectClient, err = connect.New(connectConfig)
			}
			if err == nil && slices.ContainsFunc(connects, func(other *connect.Client) bool { return other.Name() == connectConfig.Name }) {
				err = fmt.Errorf("duplicate connect name %q", connectConfig.Name)
			}
			connects = append(connects, connectClient)
		}
		var ksqlClient *ksql.Client
		if err == nil && config.KsqlDB != nil {
			ksqlClient, err = ksql.New(*config.KsqlDB)
		}
		var client *kgo.Client
		if err == nil {
			client, err = kgo.NewClient(options...)
		}
		if err != nil {
			result.Close()
			return nil, fmt.Errorf("kafka cluster %q: %w", config.Name, err)
		}
		result.names = append(result.names, config.Name)
		result.clusters[config.Name] = &cluster{readOnly: config.ReadOnly, registry: registry, connects: connects, ksql: ksqlClient, protectedTopics: config.ProtectedTopics, serdes: serdes, options: options, client: client, admin: kadm.NewClient(client)}
	}
	return result, nil
}

// seedBrokers splits items that hold several brokers, comma separated.
func seedBrokers(items []string) []string {
	var brokers []string
	for _, item := range items {
		for broker := range strings.SplitSeq(item, ",") {
			if broker = strings.TrimSpace(broker); broker != "" {
				brokers = append(brokers, broker)
			}
		}
	}
	return brokers
}

func clientOptions(config ClusterConfig) ([]kgo.Opt, error) {
	if config.Name == "" {
		return nil, errors.New("name is required")
	}
	brokers := seedBrokers(config.Brokers)
	if len(brokers) == 0 {
		return nil, errors.New("brokers are required")
	}
	// Produced batches go uncompressed: franz-go defaults to snappy, which consumers without a snappy
	// library (aiokafka without cramjam, for one) cannot read, and a message typed in a UI gains nothing from it.
	options := []kgo.Opt{kgo.SeedBrokers(brokers...), kgo.ClientID(clientID), kgo.ProducerBatchCompression(kgo.NoCompression())}
	if config.TLS != nil && config.TLS.Enabled {
		tlsConfig, err := tlsconfig.Load(*config.TLS)
		if err != nil {
			return nil, err
		}
		options = append(options, kgo.DialTLSConfig(tlsConfig))
	}
	if config.SASL != nil && config.SASL.Mechanism != "" {
		mechanism, err := saslMechanism(*config.SASL)
		if err != nil {
			return nil, err
		}
		options = append(options, kgo.SASL(mechanism))
	}
	return options, nil
}

func saslMechanism(auth SASLConfig) (sasl.Mechanism, error) {
	switch strings.ToUpper(auth.Mechanism) {
	case "PLAIN":
		return plain.Auth{User: auth.Username, Pass: auth.Password}.AsMechanism(), nil
	case "SCRAM-SHA-256":
		return scram.Auth{User: auth.Username, Pass: auth.Password}.AsSha256Mechanism(), nil
	case "SCRAM-SHA-512":
		return scram.Auth{User: auth.Username, Pass: auth.Password}.AsSha512Mechanism(), nil
	case "AWS_MSK_IAM":
		awsConfig, err := awsconfig.LoadDefaultConfig(context.Background())
		if err != nil {
			return nil, fmt.Errorf("AWS credentials: %w", err)
		}
		credentials := aws.NewCredentialsCache(awsConfig.Credentials)
		return saslaws.ManagedStreamingIAM(func(ctx context.Context) (saslaws.Auth, error) {
			value, err := credentials.Retrieve(ctx)
			if err != nil {
				return saslaws.Auth{}, err
			}
			return saslaws.Auth{AccessKey: value.AccessKeyID, SecretKey: value.SecretAccessKey, SessionToken: value.SessionToken}, nil
		}), nil
	case "OAUTHBEARER":
		if auth.OAuth == nil || auth.OAuth.TokenURL == "" || auth.OAuth.ClientID == "" {
			return nil, errors.New("OAUTHBEARER needs sasl.oauth.tokenURL and clientID")
		}
		// The token source caches the token and gets a new one shortly before it
		// expires. It ignores the caller's context, so the client has a timeout:
		// a hung identity provider would block every broker connection.
		tokenContext := context.WithValue(context.Background(), oauth2.HTTPClient, &http.Client{Timeout: 10 * time.Second})
		tokens := (&clientcredentials.Config{
			ClientID: auth.OAuth.ClientID, ClientSecret: auth.OAuth.ClientSecret,
			TokenURL: auth.OAuth.TokenURL, Scopes: auth.OAuth.Scopes,
		}).TokenSource(tokenContext)
		return oauth.Oauth(func(context.Context) (oauth.Auth, error) {
			token, err := tokens.Token()
			if err != nil {
				return oauth.Auth{}, fmt.Errorf("OAuth token: %w", err)
			}
			return oauth.Auth{Token: token.AccessToken, Extensions: auth.OAuth.Extensions}, nil
		}), nil
	default:
		return nil, fmt.Errorf("unsupported SASL mechanism %q", auth.Mechanism)
	}
}

// Names returns the configured clusters in configuration order.
func (c *Clusters) Names() []string { return slices.Clone(c.names) }

// ReadOnly reports whether every change to the cluster is disabled.
func (c *Clusters) ReadOnly(name string) bool {
	cluster, ok := c.clusters[name]
	return ok && cluster.readOnly
}

// Close closes the long-lived clients.
func (c *Clusters) Close() {
	for _, cluster := range c.clusters {
		cluster.client.Close()
	}
}

// Topics returns the cluster topics with partition bounds, replicas and
// sizes, sorted by name.
func (c *Clusters) Topics(ctx context.Context, name string) ([]Topic, error) {
	return c.topics(ctx, name)
}

// topics describes the given topics, or all of them.
func (c *Clusters) topics(ctx context.Context, name string, only ...string) ([]Topic, error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	var details kadm.TopicDetails
	if len(only) == 0 {
		details, err = cluster.admin.ListTopicsWithInternal(ctx)
	} else {
		details, err = cluster.admin.ListTopicsWithInternal(ctx, only...)
	}
	if err != nil {
		return nil, err
	}
	starts, ends, err := cluster.bounds(ctx, details.Names()...)
	if err != nil {
		return nil, err
	}
	sizes := cluster.logDirSizes(ctx)
	topics := make([]Topic, 0, len(details))
	for _, detail := range details.Sorted() {
		if detail.Err != nil {
			continue
		}
		// Internal: Kafka's own, and every topic nobody may change (_schemas, Connect
		// storage, ksqlDB's _confluent-ksql-*, protectedTopics), hidden by default.
		topic := Topic{Name: detail.Topic, Internal: detail.IsInternal || cluster.protected(detail.Topic), Partitions: []Partition{}, Size: -1}
		key, value := cluster.serdes.For(detail.Topic)
		topic.KeyFormat, topic.ValueFormat = topicFormat(key), topicFormat(value)
		if sizes.partitions[detail.Topic] != nil {
			topic.Size = 0
		}
		for _, partition := range detail.Partitions.Sorted() {
			low, _ := starts.Lookup(detail.Topic, partition.Partition)
			high, _ := ends.Lookup(detail.Topic, partition.Partition)
			size, known := sizes.partitions[detail.Topic][partition.Partition]
			if !known {
				size = -1
			} else if topic.Size >= 0 {
				topic.Size += size
			}
			topic.Partitions = append(topic.Partitions, Partition{
				ID: partition.Partition, Low: low.Offset, High: high.Offset,
				Leader: partition.Leader, Replicas: partition.Replicas, ISR: partition.ISR, Size: size,
			})
		}
		topics = append(topics, topic)
	}
	return topics, nil
}

// Read reads records up to the high watermark taken at the start of the
// request and keeps those accepted by query.Match. With Match the search stops
// once query.Limit matches are found; from the end it goes in rounds from newer
// records to older ones. An exhausted budget is not an error: what was found is
// returned with Complete=false.
func (c *Clusters) Read(ctx context.Context, name string, query Query) (ReadResult, error) {
	cluster, err := c.get(name)
	if err != nil {
		return ReadResult{}, err
	}
	windows, err := cluster.plan(ctx, query)
	if err != nil {
		return ReadResult{}, err
	}

	searching := query.Match != nil
	if searching {
		release, err := searchSlot(ctx)
		if err != nil {
			return ReadResult{}, err
		}
		defer release()
	}
	budget := readTimeout
	if searching {
		budget = searchTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	result := ReadResult{Records: []Record{}, Complete: true}
	var found int64
	for _, round := range Rounds(windows, query.From, searching) {
		// A round from the end is read fully: inside it records go oldest to newest.
		stopEarly := searching && query.From != FromEnd
		done, err := cluster.scan(ctx, query.Topic, round, func(record Record) bool {
			record = c.prepare(ctx, cluster, query.Topic, record)
			result.Scanned++
			if searching && !query.Match(record) {
				return true
			}
			found++
			result.Records = Keep(append(result.Records, record), query.From, query.Limit)
			return !stopEarly || found < query.Limit
		})
		if err != nil {
			return ReadResult{}, err
		}
		if searching && found >= query.Limit {
			result.LimitReached = true
			break
		}
		if !done {
			result.Complete = false
			break
		}
	}
	result.Records = Arrange(result.Records, query.From, query.Limit)
	return result, nil
}

// scan reads partition spans with a group-less client. visit=false stops
// reading. done=false: the context expired before the spans were read.
func (c *cluster) scan(ctx context.Context, topic string, spans map[int32]Span, visit func(Record) bool) (bool, error) {
	if len(spans) == 0 {
		return true, nil
	}
	select {
	case readSlots <- struct{}{}:
		defer func() { <-readSlots }()
	case <-ctx.Done():
		return false, nil
	}
	offsets := make(map[int32]kgo.Offset, len(spans))
	stops := make(map[int32]int64, len(spans))
	for id, span := range spans {
		offsets[id] = kgo.NewOffset().At(span.Start)
		stops[id] = span.Stop
	}
	options := append(slices.Clone(c.options), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsets}))
	consumer, err := kgo.NewClient(append(options, readerLimits...)...)
	if err != nil {
		return false, err
	}
	defer consumer.Close()

	stopped := false
	for len(stops) > 0 && !stopped && ctx.Err() == nil {
		fetches := consumer.PollFetches(ctx)
		for _, fetchErr := range fetches.Errors() {
			if ctx.Err() == nil {
				return false, fetchErr.Err
			}
		}
		fetches.EachRecord(func(record *kgo.Record) {
			stop, pending := stops[record.Partition]
			if stopped || !pending || record.Offset >= stop {
				return
			}
			if record.Offset >= stop-1 {
				delete(stops, record.Partition)
			}
			stopped = !visit(toRecord(record))
		})
	}
	return stopped || len(stops) == 0, nil
}

// readerLimits keep the memory of one read or tail small: the defaults let a
// client buffer 50 MiB per fetch, too much for many people searching at once.
var readerLimits = []kgo.Opt{kgo.FetchMaxBytes(4 << 20), kgo.FetchMaxPartitionBytes(512 << 10), kgo.MaxConcurrentFetches(1)}

// Message is a record to produce. A nil Partition lets the key pick it.
type Message struct {
	Partition *int32
	Key       []byte
	Value     []byte
	Headers   []Header
}

// Produce writes one record and returns its partition, offset and timestamp.
func (c *Clusters) Produce(ctx context.Context, name, topic string, message Message) (Record, error) {
	cluster, err := c.get(name)
	if err != nil {
		return Record{}, err
	}
	if cluster.protected(topic) {
		return Record{}, ErrProtected
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	record := &kgo.Record{Topic: topic, Key: message.Key, Value: message.Value}
	for _, header := range message.Headers {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: header.Key, Value: header.Value})
	}
	client := cluster.client
	if message.Partition == nil {
		// Without this check the client waits for the topic until the timeout.
		if err := cluster.topicExists(ctx, topic); err != nil {
			return Record{}, err
		}
	} else {
		// The long-lived client picks partitions by key; a chosen partition
		// needs a manual partitioner, so a short-lived client sends it.
		if err := cluster.partitionExists(ctx, topic, *message.Partition); err != nil {
			return Record{}, err
		}
		record.Partition = *message.Partition
		options := append(slices.Clone(cluster.options), kgo.RecordPartitioner(kgo.ManualPartitioner()))
		if client, err = kgo.NewClient(options...); err != nil {
			return Record{}, err
		}
		defer client.Close()
	}
	produced, err := client.ProduceSync(ctx, record).First()
	if errors.Is(err, kerr.UnknownTopicOrPartition) {
		return Record{}, ErrNotFound
	}
	if err != nil {
		return Record{}, err
	}
	return Record{Partition: produced.Partition, Offset: produced.Offset, Timestamp: produced.Timestamp}, nil
}

// Copy produces the record at partition/offset of topic to target, byte for
// byte with all headers, so masked or binary data survives.
func (c *Clusters) Copy(ctx context.Context, name, topic string, partition int32, offset int64, target string) (Record, error) {
	cluster, err := c.get(name)
	if err != nil {
		return Record{}, err
	}
	// Records of protected topics are masked on read by topic: a copy
	// elsewhere would show their secrets.
	if cluster.protected(topic) {
		return Record{}, ErrProtected
	}
	if err := cluster.partitionExists(ctx, topic, partition); err != nil {
		return Record{}, err
	}
	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	var found *Record
	if _, err := cluster.scan(readCtx, topic, map[int32]Span{partition: {Start: offset, Stop: offset + 1}}, func(record Record) bool {
		found = &record
		return false
	}); err != nil {
		return Record{}, err
	}
	if found == nil || found.Offset != offset {
		return Record{}, ErrNotFound
	}
	return c.Produce(ctx, name, target, Message{Key: found.Key, Value: found.Value, Headers: found.Headers})
}

// backingTopic matches the default storage topics of Kafka Connect
// (connect-configs, connect-offsets, connect-status and named variants).
var backingTopic = regexp.MustCompile(`(?i)connect.*[-_.](configs|offsets|status)$`)

// Protected reports whether a topic belongs to Kafka or to a tool built on it
// and must not be changed through KUI: "__" and "_" names (__consumer_offsets,
// _schemas, _confluent-*, _connect-*) and Kafka Connect storage topics. Writing
// them would bypass the admin role: a record in _schemas is a schema, one in a
// Connect config topic is a connector.
func Protected(topic string) bool {
	return strings.HasPrefix(topic, "_") || backingTopic.MatchString(topic)
}

// Internal tells whether a topic of the cluster is internal: protected by name
// or by the cluster's protectedTopics.
func (c *Clusters) Internal(clusterName, topic string) bool {
	cluster, ok := c.clusters[clusterName]
	if !ok {
		return Protected(topic)
	}
	return cluster.protected(topic)
}

// protected adds the cluster's protectedTopics patterns to Protected.
func (c *cluster) protected(topic string) bool {
	if Protected(topic) {
		return true
	}
	for _, pattern := range c.protectedTopics {
		if matched, _ := path.Match(pattern, topic); matched {
			return true
		}
	}
	return false
}

// secretFields masks secret-looking JSON fields when protected topics are
// read: Connect stores connector settings, passwords included, in plain JSON.
var secretFields = &Masker{fields: []*regexp.Regexp{
	regexp.MustCompile(`(?i)^.*(password|passwd|secret|token|credential|private|api\.?key|jaas|user\.info|auth).*$|^.*\.key$`),
}}

func (c *cluster) topicExists(ctx context.Context, topic string) error {
	ends, err := c.admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	if partitions, ok := ends[topic]; !ok || partitions[-1].Err != nil {
		return ErrNotFound
	}
	return nil
}

func (c *cluster) partitionExists(ctx context.Context, topic string, partition int32) error {
	ends, err := c.admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	if listed, ok := ends.Lookup(topic, partition); !ok || listed.Err != nil {
		return ErrNotFound
	}
	return nil
}

// ErrNoRegistry: the cluster has no schemaRegistry configured.
// ErrBusy: as many searches as the server allows are running.
var ErrBusy = errors.New("kafka: too many searches are running, try again in a moment")

// searchSlots bounds the searches running at once across all clusters: each
// holds up to a fetch of decompressed batches and can read 15 s. Plain reads
// stop at their limit, so they do not wait here.
// ponytail: global, not per user; one person can take all 4 for up to 15 s.
var searchSlots = make(chan struct{}, 4)

// readSlots bounds every group-less read (pages, searches, single messages,
// copies): each holds a fetch buffer of up to 4 MiB plus decompressed batches.
// Searches hold at most 4, so pages keep 12.
var readSlots = make(chan struct{}, 16)

func searchSlot(ctx context.Context) (func(), error) {
	wait := time.NewTimer(5 * time.Second)
	defer wait.Stop()
	select {
	case searchSlots <- struct{}{}:
		return func() { <-searchSlots }, nil
	case <-wait.C:
		return nil, ErrBusy
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

var ErrNoRegistry = errors.New("kafka: this cluster has no schema registry configured")

// Registry returns the cluster's Schema Registry.
func (c *Clusters) Registry(name string) (*schema.Registry, error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, err
	}
	if cluster.registry == nil {
		return nil, ErrNoRegistry
	}
	return cluster.registry, nil
}

// HidesHeader reports whether reads mask the header's value.
func (c *Clusters) HidesHeader(name string) bool { return c.masker.HidesHeader(name) }

// MaskRow masks a ksqlDB result row with the masking rules.
func (c *Clusters) MaskRow(columns []string, row []byte) ([]byte, bool) {
	return c.masker.MaskRow(columns, row)
}

// ErrNoKsql: the cluster has no ksqlDB server configured.
var ErrNoKsql = errors.New("kafka: this cluster has no ksqlDB server configured")

// Ksql returns the cluster's ksqlDB client.
func (c *Clusters) Ksql(name string) (*ksql.Client, error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, err
	}
	if cluster.ksql == nil {
		return nil, ErrNoKsql
	}
	return cluster.ksql, nil
}

// Connects returns the cluster's Kafka Connect clusters.
func (c *Clusters) Connects(name string) ([]*connect.Client, error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, err
	}
	return cluster.connects, nil
}

// Connect returns one Kafka Connect cluster by name.
func (c *Clusters) Connect(name, connectName string) (*connect.Client, error) {
	connects, err := c.Connects(name)
	if err != nil {
		return nil, err
	}
	for _, client := range connects {
		if client.Name() == connectName {
			return client, nil
		}
	}
	return nil, fmt.Errorf("%w: no connect cluster %q", ErrNotFound, connectName)
}

func topicFormat(format serde.Serde) *TopicFormat {
	if format == nil {
		return nil
	}
	_, err := format.Encode(nil)
	return &TopicFormat{Name: format.Name(), Encodable: !errors.Is(err, serde.ErrNotEncodable)}
}

// decode turns a key or value into text or JSON with the topic's configured
// format, else with the Schema Registry when it is in the wire format.
func (c *cluster) decode(ctx context.Context, format serde.Serde, data []byte) ([]byte, *schema.Decoded, *Format) {
	if data == nil {
		return nil, nil, nil
	}
	if format != nil {
		decoded, err := format.Decode(data)
		if err != nil {
			return data, nil, &Format{Name: format.Name(), Error: err.Error()}
		}
		return decoded, nil, &Format{Name: format.Name()}
	}
	if c.registry != nil {
		decoded, info := c.registry.Decode(ctx, data)
		return decoded, info, nil
	}
	return data, nil, nil
}

// prepare decodes keys and values to text or JSON, then masks: masking must
// see the decoded fields.
func (c *Clusters) prepare(ctx context.Context, cluster *cluster, topic string, record Record) Record {
	keyFormat, valueFormat := cluster.serdes.For(topic)
	record.Key, record.KeySchema, record.KeyFormat = cluster.decode(ctx, keyFormat, record.Key)
	record.Value, record.ValueSchema, record.ValueFormat = cluster.decode(ctx, valueFormat, record.Value)
	// Masking works on JSON: undecoded data would show masked fields in
	// clear, so it is withheld while field rules exist.
	if c.masker.HasFields() {
		key, value := withheld(record.Key, record.KeySchema, record.KeyFormat), withheld(record.Value, record.ValueSchema, record.ValueFormat)
		record.Masked = !bytes.Equal(key, record.Key) || !bytes.Equal(value, record.Value)
		record.Key, record.Value = key, value
	}
	if cluster.protected(topic) {
		record = secretFields.Apply(record)
	}
	return c.masker.Apply(record)
}

// Withheld replaces schema data that could not be decoded while masking is on.
const Withheld = "<withheld: not decoded with its schema, so masking cannot apply>"

func withheld(data []byte, decoded *schema.Decoded, format *Format) []byte {
	if (decoded != nil && decoded.Error != "") || (format != nil && format.Error != "") {
		return []byte(Withheld)
	}
	return data
}

// Encode encodes a key or value with the topic's configured format.
func (c *Clusters) Encode(name, topic string, key bool, data []byte) ([]byte, error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, err
	}
	keyFormat, valueFormat := cluster.serdes.For(topic)
	format := valueFormat
	if key {
		format = keyFormat
	}
	if format == nil {
		return nil, &InvalidError{Message: "no format is configured for this topic"}
	}
	encoded, err := format.Encode(data)
	if err != nil {
		return nil, &InvalidError{Message: format.Name() + ": " + err.Error()}
	}
	return encoded, nil
}

func (c *Clusters) get(name string) (*cluster, error) {
	cluster, ok := c.clusters[name]
	if !ok {
		return nil, ErrNotFound
	}
	return cluster, nil
}

func (c *cluster) bounds(ctx context.Context, topics ...string) (starts, ends kadm.ListedOffsets, err error) {
	if starts, err = c.admin.ListStartOffsets(ctx, topics...); err != nil {
		return nil, nil, err
	}
	if ends, err = c.admin.ListEndOffsets(ctx, topics...); err != nil {
		return nil, nil, err
	}
	return starts, ends, nil
}

// plan computes the read windows of non-empty partitions.
func (c *cluster) plan(ctx context.Context, query Query) (map[int32]Span, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	starts, ends, err := c.bounds(ctx, query.Topic)
	if err != nil {
		return nil, err
	}
	partitions, ok := ends[query.Topic]
	if _, unknown := partitions[-1]; !ok || unknown {
		return nil, ErrNotFound
	}
	var after kadm.ListedOffsets
	if query.From == FromTimestamp {
		if after, err = c.admin.ListOffsetsAfterMilli(ctx, query.Timestamp.UnixMilli(), query.Topic); err != nil {
			return nil, err
		}
	}

	windows := map[int32]Span{}
	found := false
	for id, end := range partitions {
		if query.Partition != AllPartitions && id != query.Partition {
			continue
		}
		found = true
		if end.Err != nil {
			return nil, end.Err
		}
		low, _ := starts.Lookup(query.Topic, id)
		requested := query.Offset
		if query.From == FromTimestamp {
			requested = end.Offset
			if listed, ok := after.Lookup(query.Topic, id); ok && listed.Err == nil && listed.Offset >= 0 {
				requested = listed.Offset
			}
		}
		start, stop := Window(Partition{ID: id, Low: low.Offset, High: end.Offset}, query.From, requested, query.Depth())
		if start < stop {
			windows[id] = Span{Start: start, Stop: stop}
		}
	}
	if !found {
		return nil, ErrNotFound
	}
	return windows, nil
}

func toRecord(record *kgo.Record) Record {
	headers := make([]Header, 0, len(record.Headers))
	for _, header := range record.Headers {
		headers = append(headers, Header{Key: header.Key, Value: header.Value})
	}
	return Record{
		Partition: record.Partition,
		Offset:    record.Offset,
		Timestamp: record.Timestamp,
		Key:       record.Key,
		Value:     record.Value,
		Headers:   headers,
	}
}

// Tail streams new records of a topic, or of one partition, from its current
// end until ctx ends. Records are masked. The first error is returned by wait
// after the channel closes; a missing topic fails before streaming starts.
func (c *Clusters) Tail(ctx context.Context, name, topic string, partition int32) (records <-chan Record, wait func() error, err error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, nil, err
	}
	checkCtx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	ends, err := cluster.admin.ListEndOffsets(checkCtx, topic)
	if err != nil {
		return nil, nil, err
	}
	if partitions, ok := ends[topic]; !ok || partitions[-1].Err != nil {
		return nil, nil, ErrNotFound // an unknown topic is listed as partition -1
	}
	options := slices.Clone(cluster.options)
	if partition == AllPartitions {
		options = append(options, kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	} else {
		if listed, ok := ends.Lookup(topic, partition); !ok || listed.Err != nil {
			return nil, nil, ErrNotFound
		}
		options = append(options, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {partition: kgo.NewOffset().AtEnd()}}))
	}
	consumer, err := kgo.NewClient(append(options, readerLimits...)...)
	if err != nil {
		return nil, nil, err
	}
	out := make(chan Record, 256)
	var failure error
	go func() {
		defer close(out)
		defer consumer.Close()
		for ctx.Err() == nil {
			fetches := consumer.PollFetches(ctx)
			for _, fetchErr := range fetches.Errors() {
				if ctx.Err() == nil && failure == nil {
					failure = fetchErr.Err
				}
			}
			if failure != nil {
				return
			}
			fetches.EachRecord(func(record *kgo.Record) {
				select {
				case out <- c.prepare(ctx, cluster, topic, toRecord(record)):
				case <-ctx.Done():
				}
			})
		}
	}()
	return out, func() error { return failure }, nil
}
