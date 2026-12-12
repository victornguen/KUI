// Package serde decodes and encodes keys and values of topics whose format is
// set in the config rather than found in a Schema Registry: Protobuf from
// .proto files or a descriptor set, Avro from a schema file, MessagePack,
// CBOR, numbers, UUIDs, hex and base64.
package serde

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/bufbuild/protocompile"
	"github.com/fxamacker/cbor/v2"
	"github.com/hamba/avro/v2"
	"github.com/hamba/avro/v2/ocf"
	"github.com/vmihailenco/msgpack/v5"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/victornguen/KUI/internal/schema"
)

// Config sets the formats of the key and value of matching topics.
type Config struct {
	// Topics are glob patterns, e.g. "shipments" or "metrics.*".
	Topics []string `yaml:"topics"`
	Key    *Format  `yaml:"key"`
	Value  *Format  `yaml:"value"`
}

// Format is one format with its options.
type Format struct {
	// Type: string, int32, int64, uint32, uint64, double, uuid, hex, base64,
	// msgpack, cbor, protobuf, protobuf-raw, avro or avro-embedded.
	Type string `yaml:"type"`
	// Protobuf: .proto files with their import paths, or a binary
	// FileDescriptorSet (protoc -o, buf build -o), and the message's full name.
	Files         []string `yaml:"files"`
	ImportPaths   []string `yaml:"importPaths"`
	DescriptorSet string   `yaml:"descriptorSet"`
	Message       string   `yaml:"message"`
	// Avro: the schema, inline or from a file.
	Schema     string `yaml:"schema"`
	SchemaFile string `yaml:"schemaFile"`
}

// Serde turns bytes into text or JSON and back.
type Serde interface {
	// Name is shown next to decoded data, e.g. "protobuf demo.Shipment".
	Name() string
	Decode(data []byte) ([]byte, error)
	// Encode returns ErrNotEncodable for formats that only decode.
	Encode(text []byte) ([]byte, error)
}

// ErrNotEncodable: the format can be read but not written.
var ErrNotEncodable = errors.New("this format can only be read")

// Set holds the configured formats in config order: the first match wins.
type Set struct{ rules []rule }

type rule struct {
	topics     []string
	key, value Serde
}

// New loads and checks every configured format.
func New(configs []Config) (*Set, error) {
	set := &Set{}
	for index, config := range configs {
		if len(config.Topics) == 0 {
			return nil, fmt.Errorf("serdes[%d]: topics are required", index)
		}
		for _, pattern := range config.Topics {
			if _, err := path.Match(pattern, ""); err != nil {
				return nil, fmt.Errorf("serdes[%d]: bad topic pattern %q", index, pattern)
			}
		}
		if config.Key == nil && config.Value == nil {
			return nil, fmt.Errorf("serdes[%d]: key or value is required", index)
		}
		item := rule{topics: config.Topics}
		var err error
		if config.Key != nil {
			if item.key, err = build(*config.Key); err != nil {
				return nil, fmt.Errorf("serdes[%d].key: %w", index, err)
			}
		}
		if config.Value != nil {
			if item.value, err = build(*config.Value); err != nil {
				return nil, fmt.Errorf("serdes[%d].value: %w", index, err)
			}
		}
		set.rules = append(set.rules, item)
	}
	return set, nil
}

// For returns the key and value formats of a topic; nil means none is set.
func (s *Set) For(topic string) (key, value Serde) {
	if s == nil {
		return nil, nil
	}
	for _, item := range s.rules {
		for _, pattern := range item.topics {
			if matched, _ := path.Match(pattern, topic); matched {
				return item.key, item.value
			}
		}
	}
	return nil, nil
}

func build(format Format) (Serde, error) {
	kind := strings.ToLower(format.Type)
	switch kind {
	case "string", "":
		return text{}, nil
	case "int32", "int64", "uint32", "uint64", "double":
		return number(kind), nil
	case "uuid":
		return uuid{}, nil
	case "hex":
		return hexSerde{}, nil
	case "base64":
		return base64Serde{}, nil
	case "msgpack":
		return msgpackSerde{}, nil
	case "cbor":
		return cborSerde{}, nil
	case "protobuf-raw":
		return protobufRaw{}, nil
	case "avro-embedded":
		return avroEmbedded{}, nil
	case "avro":
		text := format.Schema
		if format.SchemaFile != "" {
			data, err := os.ReadFile(format.SchemaFile)
			if err != nil {
				return nil, err
			}
			text = string(data)
		}
		if text == "" {
			return nil, errors.New("avro needs schema or schemaFile")
		}
		parsed, err := avro.Parse(text)
		if err != nil {
			return nil, fmt.Errorf("avro schema: %w", err)
		}
		return avroSerde{schema: parsed}, nil
	case "protobuf":
		descriptor, err := loadMessage(format)
		if err != nil {
			return nil, err
		}
		return protobufSerde{descriptor: descriptor}, nil
	}
	return nil, fmt.Errorf("unknown type %q", format.Type)
}

func loadMessage(format Format) (protoreflect.MessageDescriptor, error) {
	if format.Message == "" {
		return nil, errors.New("protobuf needs message: the message's full name")
	}
	var files *protoregistryFiles
	switch {
	case format.DescriptorSet != "":
		data, err := os.ReadFile(format.DescriptorSet)
		if err != nil {
			return nil, err
		}
		var set descriptorpb.FileDescriptorSet
		if err := proto.Unmarshal(data, &set); err != nil {
			return nil, fmt.Errorf("descriptorSet: %w", err)
		}
		registry, err := protodesc.NewFiles(&set)
		if err != nil {
			return nil, fmt.Errorf("descriptorSet: %w", err)
		}
		files = &protoregistryFiles{find: registry.FindDescriptorByName}
	case len(format.Files) > 0:
		compiler := protocompile.Compiler{
			Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{ImportPaths: format.ImportPaths}),
		}
		compiled, err := compiler.Compile(context.Background(), format.Files...)
		if err != nil {
			return nil, fmt.Errorf("protobuf files: %w", err)
		}
		files = &protoregistryFiles{find: func(name protoreflect.FullName) (protoreflect.Descriptor, error) {
			for _, file := range compiled {
				if found := file.FindDescriptorByName(name); found != nil {
					return found, nil
				}
			}
			return nil, errors.New("not found")
		}}
	default:
		return nil, errors.New("protobuf needs files or descriptorSet")
	}
	found, err := files.find(protoreflect.FullName(format.Message))
	if err != nil {
		return nil, fmt.Errorf("no message %q", format.Message)
	}
	message, ok := found.(protoreflect.MessageDescriptor)
	if !ok {
		return nil, fmt.Errorf("%q is not a message", format.Message)
	}
	return message, nil
}

type protoregistryFiles struct {
	find func(protoreflect.FullName) (protoreflect.Descriptor, error)
}

type text struct{}

func (text) Name() string                       { return "string" }
func (text) Decode(data []byte) ([]byte, error) { return data, nil }
func (text) Encode(data []byte) ([]byte, error) { return data, nil }

type number string

func (n number) Name() string { return string(n) }

func (n number) size() int {
	if n == "int32" || n == "uint32" {
		return 4
	}
	return 8
}

func (n number) Decode(data []byte) ([]byte, error) {
	if len(data) != n.size() {
		return nil, fmt.Errorf("%s needs %d bytes, got %d", n, n.size(), len(data))
	}
	switch n {
	case "int32":
		return strconv.AppendInt(nil, int64(int32(binary.BigEndian.Uint32(data))), 10), nil
	case "uint32":
		return strconv.AppendUint(nil, uint64(binary.BigEndian.Uint32(data)), 10), nil
	case "int64":
		return strconv.AppendInt(nil, int64(binary.BigEndian.Uint64(data)), 10), nil
	case "uint64":
		return strconv.AppendUint(nil, binary.BigEndian.Uint64(data), 10), nil
	}
	value := math.Float64frombits(binary.BigEndian.Uint64(data))
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return []byte(`"` + strconv.FormatFloat(value, 'g', -1, 64) + `"`), nil
	}
	return strconv.AppendFloat(nil, value, 'g', -1, 64), nil
}

func (n number) Encode(data []byte) ([]byte, error) {
	textValue := strings.TrimSpace(string(data))
	out := make([]byte, n.size())
	switch n {
	case "int32", "int64":
		value, err := strconv.ParseInt(textValue, 10, n.size()*8)
		if err != nil {
			return nil, fmt.Errorf("expected an %s", n)
		}
		if n == "int32" {
			binary.BigEndian.PutUint32(out, uint32(int32(value)))
		} else {
			binary.BigEndian.PutUint64(out, uint64(value))
		}
	case "uint32", "uint64":
		value, err := strconv.ParseUint(textValue, 10, n.size()*8)
		if err != nil {
			return nil, fmt.Errorf("expected a %s", n)
		}
		if n == "uint32" {
			binary.BigEndian.PutUint32(out, uint32(value))
		} else {
			binary.BigEndian.PutUint64(out, value)
		}
	default:
		value, err := strconv.ParseFloat(strings.Trim(textValue, `"`), 64)
		if err != nil {
			return nil, errors.New("expected a number")
		}
		binary.BigEndian.PutUint64(out, math.Float64bits(value))
	}
	return out, nil
}

type uuid struct{}

func (uuid) Name() string { return "uuid" }

func (uuid) Decode(data []byte) ([]byte, error) {
	if len(data) != 16 {
		return nil, fmt.Errorf("uuid needs 16 bytes, got %d", len(data))
	}
	encoded := hex.EncodeToString(data)
	return []byte(encoded[:8] + "-" + encoded[8:12] + "-" + encoded[12:16] + "-" + encoded[16:20] + "-" + encoded[20:]), nil
}

func (uuid) Encode(data []byte) ([]byte, error) {
	decoded, err := hex.DecodeString(strings.ReplaceAll(strings.TrimSpace(string(data)), "-", ""))
	if err != nil || len(decoded) != 16 {
		return nil, errors.New("expected a UUID like 123e4567-e89b-12d3-a456-426614174000")
	}
	return decoded, nil
}

type hexSerde struct{}

func (hexSerde) Name() string                       { return "hex" }
func (hexSerde) Decode(data []byte) ([]byte, error) { return []byte(hex.EncodeToString(data)), nil }
func (hexSerde) Encode(data []byte) ([]byte, error) {
	decoded, err := hex.DecodeString(strings.Join(strings.Fields(string(data)), ""))
	if err != nil {
		return nil, errors.New("expected hex digits")
	}
	return decoded, nil
}

type base64Serde struct{}

func (base64Serde) Name() string { return "base64" }
func (base64Serde) Decode(data []byte) ([]byte, error) {
	return []byte(base64.StdEncoding.EncodeToString(data)), nil
}
func (base64Serde) Encode(data []byte) ([]byte, error) {
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(data)))
	if err != nil {
		return nil, errors.New("expected base64")
	}
	return decoded, nil
}

// jsonFrom parses JSON keeping numbers exact.
func jsonFrom(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("not valid JSON: %w", err)
	}
	if decoder.More() {
		return nil, errors.New("not valid JSON: more than one value")
	}
	return numbersOf(value), nil
}

// numbersOf turns json.Number into int64 or float64, which encoders know.
func numbersOf(value any) any {
	switch typed := value.(type) {
	case json.Number:
		if integer, err := typed.Int64(); err == nil {
			return integer
		}
		float, _ := typed.Float64()
		return float
	case map[string]any:
		for key, item := range typed {
			typed[key] = numbersOf(item)
		}
	case []any:
		for index, item := range typed {
			typed[index] = numbersOf(item)
		}
	}
	return value
}

// toJSON writes generic decoded data as JSON: maps with non-string keys get
// their keys as text, bytes become base64 or text when they are UTF-8.
func toJSON(value any) ([]byte, error) {
	return json.Marshal(jsonValue(value, 0))
}

func jsonValue(value any, depth int) any {
	if depth > 64 {
		return "…"
	}
	switch typed := value.(type) {
	case map[any]any:
		result := make(map[string]any, len(typed))
		for key, item := range typed {
			result[fmt.Sprint(key)] = jsonValue(item, depth+1)
		}
		return result
	case map[string]any:
		for key, item := range typed {
			typed[key] = jsonValue(item, depth+1)
		}
	case []any:
		for index, item := range typed {
			typed[index] = jsonValue(item, depth+1)
		}
	case []byte:
		if utf8.Valid(typed) {
			return string(typed)
		}
		return base64.StdEncoding.EncodeToString(typed)
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			return strconv.FormatFloat(typed, 'g', -1, 64)
		}
	case float32:
		if math.IsNaN(float64(typed)) || math.IsInf(float64(typed), 0) {
			return strconv.FormatFloat(float64(typed), 'g', -1, 32)
		}
	case cbor.Tag:
		return map[string]any{"tag": typed.Number, "value": jsonValue(typed.Content, depth+1)}
	}
	return value
}

type msgpackSerde struct{}

func (msgpackSerde) Name() string { return "msgpack" }

func (msgpackSerde) Decode(data []byte) ([]byte, error) { return msgpackToJSON(data) }

func (msgpackSerde) Encode(data []byte) ([]byte, error) {
	value, err := jsonFrom(data)
	if err != nil {
		return nil, err
	}
	return msgpack.Marshal(value)
}

type cborSerde struct{}

var cborDecoder, _ = cbor.DecOptions{MaxNestedLevels: 64, MaxArrayElements: 1 << 20, MaxMapPairs: 1 << 20}.DecMode()

func (cborSerde) Name() string { return "cbor" }

func (cborSerde) Decode(data []byte) ([]byte, error) {
	var value any
	if err := cborDecoder.Unmarshal(data, &value); err != nil {
		return nil, fmt.Errorf("cbor: %w", err)
	}
	return toJSON(value)
}

func (cborSerde) Encode(data []byte) ([]byte, error) {
	value, err := jsonFrom(data)
	if err != nil {
		return nil, err
	}
	return cbor.Marshal(value)
}

type avroSerde struct{ schema avro.Schema }

func (s avroSerde) Name() string { return "avro " + nameOf(s.schema) }

func (s avroSerde) Decode(data []byte) ([]byte, error) { return schema.AvroToJSON(s.schema, data) }
func (s avroSerde) Encode(data []byte) ([]byte, error) { return schema.JSONToAvro(s.schema, data) }

func nameOf(parsed avro.Schema) string {
	if named, ok := parsed.(avro.NamedSchema); ok {
		return named.FullName()
	}
	return string(parsed.Type())
}

// avroEmbedded reads an Avro object container file: the schema is inside.
type avroEmbedded struct{}

func (avroEmbedded) Name() string { return "avro-embedded" }

// embeddedConfig bounds what one container may allocate.
var embeddedConfig = avro.Config{MaxByteSliceSize: 1 << 20, MaxSliceAllocSize: 1 << 20}.Freeze()

const maxEmbeddedOutput = 16 << 20

func (avroEmbedded) Decode(data []byte) ([]byte, error) {
	decoder, err := ocf.NewDecoder(bytes.NewReader(data), ocf.WithDecoderConfig(embeddedConfig))
	if err != nil {
		return nil, fmt.Errorf("avro container: %w", err)
	}
	// Blocks are decompressed whole: a compressed block could expand without
	// limit, so only uncompressed containers are read.
	if codec := string(decoder.Metadata()["avro.codec"]); codec != "" && codec != "null" {
		return nil, fmt.Errorf("avro container: %s-compressed containers are not shown", codec)
	}
	parsed := decoder.Schema()
	var items []json.RawMessage
	total := 0
	for decoder.HasNext() {
		var raw any
		if err := decoder.Decode(&raw); err != nil {
			return nil, fmt.Errorf("avro container: %w", err)
		}
		// Re-encode the record to read it in schema order.
		encoded, err := embeddedConfig.Marshal(parsed, raw)
		if err != nil {
			return nil, err
		}
		decoded, err := schema.AvroToJSON(parsed, encoded)
		if err != nil {
			return nil, err
		}
		total += len(decoded)
		if items = append(items, decoded); len(items) > 10_000 || total > maxEmbeddedOutput {
			return nil, errors.New("avro container: too many records")
		}
	}
	if err := decoder.Error(); err != nil {
		return nil, fmt.Errorf("avro container: %w", err)
	}
	if len(items) == 1 {
		return items[0], nil
	}
	return json.Marshal(items)
}

func (avroEmbedded) Encode([]byte) ([]byte, error) { return nil, ErrNotEncodable }

type protobufSerde struct {
	descriptor protoreflect.MessageDescriptor
}

func (s protobufSerde) Name() string { return "protobuf " + string(s.descriptor.FullName()) }

func (s protobufSerde) Decode(data []byte) ([]byte, error) {
	message := dynamicpb.NewMessage(s.descriptor)
	if err := proto.Unmarshal(data, message); err != nil {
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

func (s protobufSerde) Encode(data []byte) ([]byte, error) {
	message := dynamicpb.NewMessage(s.descriptor)
	if err := protojson.Unmarshal(data, message); err != nil {
		return nil, err
	}
	return proto.Marshal(message)
}

// protobufRaw reads Protobuf without a schema: fields by number. A
// length-delimited field shows as a nested message when it parses as one,
// else as text when it is UTF-8, else as base64.
type protobufRaw struct{}

func (protobufRaw) Name() string                  { return "protobuf-raw" }
func (protobufRaw) Encode([]byte) ([]byte, error) { return nil, ErrNotEncodable }

func (protobufRaw) Decode(data []byte) ([]byte, error) {
	fields, ok := rawMessage(data, 0)
	if !ok {
		return nil, errors.New("protobuf-raw: not a Protobuf message")
	}
	return json.Marshal(fields)
}

func rawMessage(data []byte, depth int) (map[string]any, bool) {
	if depth > 32 {
		return nil, false
	}
	fields := map[string]any{}
	for len(data) > 0 {
		number, kind, size := protowire.ConsumeTag(data)
		if size < 0 || number <= 0 {
			return nil, false
		}
		data = data[size:]
		var value any
		switch kind {
		case protowire.VarintType:
			v, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return nil, false
			}
			value, size = v, n
		case protowire.Fixed32Type:
			v, n := protowire.ConsumeFixed32(data)
			if n < 0 {
				return nil, false
			}
			value, size = v, n
		case protowire.Fixed64Type:
			v, n := protowire.ConsumeFixed64(data)
			if n < 0 {
				return nil, false
			}
			value, size = v, n
		case protowire.BytesType:
			v, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return nil, false
			}
			size = n
			// Short text often parses as a message too: text wins.
			if printable(v) {
				value = string(v)
			} else if nested, ok := rawMessage(v, depth+1); ok && len(v) > 0 {
				value = nested
			} else {
				value = base64.StdEncoding.EncodeToString(v)
			}
		default:
			return nil, false
		}
		data = data[size:]
		key := strconv.Itoa(int(number))
		// A repeated field collects its values in a list.
		if existing, found := fields[key]; found {
			list, isList := existing.([]any)
			if !isList {
				list = []any{existing}
			}
			fields[key] = append(list, value)
		} else {
			fields[key] = value
		}
	}
	return fields, true
}

func printable(data []byte) bool {
	if !utf8.Valid(data) {
		return false
	}
	for _, char := range string(data) {
		if char < 0x20 && char != '\n' && char != '\r' && char != '\t' {
			return false
		}
	}
	return true
}
