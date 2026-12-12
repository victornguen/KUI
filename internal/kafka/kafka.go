// Package kafka reads Kafka records and holds the pure viewing rules: the
// read window of a partition, output order, byte encoding and token
// redaction in headers.
package kafka

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/victornguen/KUI/internal/schema"
)

// ErrNotFound — the cluster, topic or partition does not exist.
var ErrNotFound = errors.New("kafka: cluster, topic or partition not found")

// ErrProtected — internal topics (names starting with "__") cannot be changed.
var ErrProtected = errors.New("kafka: internal topics cannot be changed")

// ErrGroupActive — offsets can only be changed while a group has no members.
var ErrGroupActive = errors.New("kafka: the group has active members; stop its consumers first")

// AllPartitions in Query.Partition reads every partition of the topic.
const AllPartitions int32 = -1

// From is the point records are read from.
type From string

const (
	FromEnd       From = "end"
	FromBeginning From = "beginning"
	FromOffset    From = "offset"
	FromTimestamp From = "timestamp"
)

// Query is a request to read topic records.
type Query struct {
	Topic     string
	Partition int32
	From      From
	Offset    int64
	Timestamp time.Time
	Limit     int64
	// Scan is how many records of each partition to look at; 0 means Limit.
	Scan int64
	// Match selects records; nil selects all.
	Match func(Record) bool
}

// Depth is the size of the read window of one partition.
func (q Query) Depth() int64 {
	if q.Scan > 0 {
		return q.Scan
	}
	return q.Limit
}

// ReadResult holds matching records in Arrange order plus scan stats.
// Complete=false: the time budget ran out before the window was read and
// Limit matches were found. LimitReached: the search stopped at Limit matches.
type ReadResult struct {
	Records      []Record
	Scanned      int64
	Complete     bool
	LimitReached bool
}

// Span is a half-open offset interval of a partition [Start, Stop).
type Span struct {
	Start int64
	Stop  int64
}

// firstRound is the per-partition size of the first search block from the end.
const firstRound = 256

// Rounds splits partition windows into read rounds. A search from the end
// goes from newer records to older ones in blocks that double in size, so it
// can stop after any round once enough matches are found. Anything else is
// read in a single round.
func Rounds(windows map[int32]Span, from From, searching bool) []map[int32]Span {
	if !searching || from != FromEnd {
		return []map[int32]Span{windows}
	}
	tops := make(map[int32]int64, len(windows))
	for id, window := range windows {
		tops[id] = window.Stop
	}
	var rounds []map[int32]Span
	for size := int64(firstRound); ; size *= 2 {
		round := map[int32]Span{}
		for id, window := range windows {
			if top := tops[id]; top > window.Start {
				start := max(window.Start, top-size)
				round[id] = Span{Start: start, Stop: top}
				tops[id] = start
			}
		}
		if len(round) == 0 {
			return rounds
		}
		rounds = append(rounds, round)
	}
}

// Partition is a partition with log bounds at request time: [Low, High).
type Partition struct {
	ID   int32
	Low  int64
	High int64
	// Leader is -1 when the partition is offline.
	Leader   int32
	Replicas []int32
	ISR      []int32
	// Size is the bytes of the largest replica, -1 if unknown.
	Size int64
}

// Topic is a cluster topic.
type Topic struct {
	Name       string
	Internal   bool
	Partitions []Partition
	// Size is the bytes of all partitions (largest replica each), -1 if unknown.
	Size int64
	// KeyFormat and ValueFormat are set by the serdes config.
	KeyFormat, ValueFormat *TopicFormat
}

// TopicFormat is a configured key or value format of a topic.
type TopicFormat struct {
	Name      string `json:"name"`
	Encodable bool   `json:"encodable"`
}

// Format tells which configured format decoded a key or value.
type Format struct {
	Name string
	// Error: the data did not decode; it is left as it was.
	Error string
}

// Header is a record header.
type Header struct {
	Key   string
	Value []byte
	// Masked: the value was hidden by masking rules.
	Masked bool
}

// Record is a consumed record. Nil Key/Value means the value is absent.
type Record struct {
	Partition int32
	Offset    int64
	Timestamp time.Time
	Key       []byte
	Value     []byte
	Headers   []Header
	// KeySchema and ValueSchema are set when Key or Value were decoded from
	// the Schema Registry wire format; Key and Value then hold JSON.
	KeySchema   *schema.Decoded
	ValueSchema *schema.Decoded
	// KeyFormat and ValueFormat are set when a configured serde decoded them.
	KeyFormat, ValueFormat *Format
	// Masked: masking changed or withheld the key or value.
	Masked bool
}

// Window returns the half-open offset interval [start, stop) to read.
// requested is the offset for FromOffset/FromTimestamp; it is clamped to the log.
func Window(partition Partition, from From, requested, limit int64) (start, stop int64) {
	switch from {
	case FromEnd:
		return max(partition.Low, partition.High-limit), partition.High
	case FromBeginning:
		start = partition.Low
	default:
		start = min(max(requested, partition.Low), partition.High)
	}
	return start, min(partition.High, start+limit)
}

// Arrange orders records of all partitions and keeps at most limit:
// newest first for FromEnd, oldest first otherwise.
func Arrange(records []Record, from From, limit int64) []Record {
	slices.SortFunc(records, func(a, b Record) int {
		return cmp.Or(a.Timestamp.Compare(b.Timestamp), cmp.Compare(a.Partition, b.Partition), cmp.Compare(a.Offset, b.Offset))
	})
	if from == FromEnd {
		slices.Reverse(records)
	}
	if int64(len(records)) > limit {
		records = records[:limit]
	}
	return records
}

// Keep bounds accumulated matches: at 2*limit records it keeps the limit best
// in Arrange order, so memory does not grow with scan depth.
func Keep(records []Record, from From, limit int64) []Record {
	if int64(len(records)) < 2*limit {
		return records
	}
	return Arrange(records, from, limit)
}

// Payload is JSON-safe bytes: Text for valid UTF-8, Base64 otherwise.
type Payload struct {
	Text   *string `json:"text,omitempty"`
	Base64 *string `json:"base64,omitempty"`
}

// EncodePayload returns nil for an absent value.
func EncodePayload(value []byte) *Payload {
	if value == nil {
		return nil
	}
	text := string(value)
	if utf8.ValidString(text) {
		return &Payload{Text: &text}
	}
	encoded := base64.StdEncoding.EncodeToString(value)
	return &Payload{Base64: &encoded}
}

// Redacted replaces a token signature or a value that does not look like a token.
const Redacted = "<redacted>"

func redactToken(value string) string {
	prefix, token := "", value
	if len(value) > len("Bearer ") && strings.EqualFold(value[:len("Bearer ")], "Bearer ") {
		prefix, token = value[:len("Bearer ")], value[len("Bearer "):]
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[2] == "" {
		return Redacted
	}
	var header struct {
		Alg string `json:"alg"`
	}
	var payload map[string]any
	if !decodeSegment(parts[0], &header) || header.Alg == "" || !decodeSegment(parts[1], &payload) {
		return Redacted
	}
	return prefix + parts[0] + "." + parts[1] + "." + Redacted
}

// decodeSegment reads a base64url JSON object of a JWT.
func decodeSegment(segment string, target any) bool {
	raw, err := base64.RawURLEncoding.DecodeString(segment)
	return err == nil && json.Unmarshal(raw, target) == nil
}

// ParseTime accepts RFC3339 or unix time in milliseconds.
func ParseTime(value string) (time.Time, error) {
	if millis, err := strconv.ParseInt(value, 10, 64); err == nil {
		return time.UnixMilli(millis).UTC(), nil
	}
	return time.Parse(time.RFC3339, value)
}
