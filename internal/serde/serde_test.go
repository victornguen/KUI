package serde

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bufbuild/protocompile"
	"github.com/hamba/avro/v2"
	"github.com/hamba/avro/v2/ocf"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
)

const shipmentProto = `syntax = "proto3"; package demo; import "google/protobuf/timestamp.proto";
message Shipment { string id = 1; int64 order_id = 2; repeated Item items = 3; google.protobuf.Timestamp at = 4;
  message Item { string sku = 1; int32 qty = 2; } }`

func roundTrip(t *testing.T, serde Serde, input, want string) []byte {
	t.Helper()
	encoded, err := serde.Encode([]byte(input))
	if err != nil {
		t.Fatalf("%s encode %s: %v", serde.Name(), input, err)
	}
	decoded, err := serde.Decode(encoded)
	if err != nil || string(decoded) != want {
		t.Fatalf("%s: decode = %s, %v; want %s", serde.Name(), decoded, err, want)
	}
	return encoded
}

func mustBuild(t *testing.T, format Format) Serde {
	t.Helper()
	serde, err := build(format)
	if err != nil {
		t.Fatal(err)
	}
	return serde
}

func TestSimpleFormats(t *testing.T) {
	if encoded := roundTrip(t, mustBuild(t, Format{Type: "int64"}), "-42", "-42"); len(encoded) != 8 {
		t.Fatalf("int64 is %d bytes", len(encoded))
	}
	roundTrip(t, mustBuild(t, Format{Type: "int32"}), "7", "7")
	roundTrip(t, mustBuild(t, Format{Type: "uint64"}), "18446744073709551615", "18446744073709551615")
	roundTrip(t, mustBuild(t, Format{Type: "double"}), "2.5", "2.5")
	roundTrip(t, mustBuild(t, Format{Type: "uuid"}), "123e4567-e89b-12d3-a456-426614174000", "123e4567-e89b-12d3-a456-426614174000")
	roundTrip(t, mustBuild(t, Format{Type: "hex"}), "00ff 10", "00ff10")
	roundTrip(t, mustBuild(t, Format{Type: "base64"}), "AAH/", "AAH/")
	roundTrip(t, mustBuild(t, Format{Type: "msgpack"}), `{"a":[1,2.5,"x",null,true]}`, `{"a":[1,2.5,"x",null,true]}`)
	roundTrip(t, mustBuild(t, Format{Type: "cbor"}), `{"a":{"b":-3}}`, `{"a":{"b":-3}}`)
	for _, test := range []struct{ kind, input string }{{"int32", "3000000000"}, {"uuid", "nope"}, {"hex", "zz"}, {"msgpack", "{"}} {
		if _, err := mustBuild(t, Format{Type: test.kind}).Encode([]byte(test.input)); err == nil {
			t.Errorf("%s encoded %q", test.kind, test.input)
		}
	}
	if _, err := mustBuild(t, Format{Type: "int64"}).Decode([]byte{1, 2}); err == nil {
		t.Error("int64 decoded 2 bytes")
	}
}

func TestProtobufFiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "shipment.proto"), []byte(shipmentProto), 0o600); err != nil {
		t.Fatal(err)
	}
	serde := mustBuild(t, Format{Type: "protobuf", Files: []string{"shipment.proto"}, ImportPaths: []string{dir}, Message: "demo.Shipment"})
	if serde.Name() != "protobuf demo.Shipment" {
		t.Fatalf("name = %s", serde.Name())
	}
	encoded := roundTrip(t, serde, `{"id":"s1","order_id":"9","items":[{"sku":"A","qty":2}],"at":"2026-01-02T03:04:05Z"}`,
		`{"id":"s1","order_id":"9","items":[{"sku":"A","qty":2}],"at":"2026-01-02T03:04:05Z"}`)

	// The same message from a descriptor set, as protoc -o writes it.
	compiled, err := (&protocompile.Compiler{Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{ImportPaths: []string{dir}})}).
		Compile(context.Background(), "shipment.proto")
	if err != nil {
		t.Fatal(err)
	}
	set := &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{
		protodesc.ToFileDescriptorProto(compiled[0].Imports().Get(0).FileDescriptor),
		protodesc.ToFileDescriptorProto(compiled[0]),
	}}
	data, _ := proto.Marshal(set)
	if err := os.WriteFile(filepath.Join(dir, "set.pb"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	item := mustBuild(t, Format{Type: "protobuf", DescriptorSet: filepath.Join(dir, "set.pb"), Message: "demo.Shipment.Item"})
	roundTrip(t, item, `{"sku":"B","qty":1}`, `{"sku":"B","qty":1}`)

	// Without a schema, fields show by number.
	raw, err := mustBuild(t, Format{Type: "protobuf-raw"}).Decode(encoded)
	if err != nil || !strings.HasPrefix(string(raw), `{"1":"s1","2":9,"3":{"1":"A","2":2}`) {
		t.Fatalf("raw = %s, %v", raw, err)
	}
	if _, err := mustBuild(t, Format{Type: "protobuf-raw"}).Decode([]byte{0xff}); err == nil {
		t.Error("garbage decoded as protobuf")
	}
	for _, format := range []Format{
		{Type: "protobuf", Files: []string{"shipment.proto"}, ImportPaths: []string{dir}},
		{Type: "protobuf", Files: []string{"shipment.proto"}, ImportPaths: []string{dir}, Message: "demo.Nope"},
		{Type: "protobuf", Message: "demo.Shipment"},
		{Type: "avro"},
		{Type: "yaml"},
	} {
		if _, err := build(format); err == nil {
			t.Errorf("%+v built", format)
		}
	}
}

func TestAvroFormats(t *testing.T) {
	const schemaText = `{"type":"record","name":"Point","fields":[{"name":"y","type":"int"},{"name":"x","type":"int"}]}`
	roundTrip(t, mustBuild(t, Format{Type: "avro", Schema: schemaText}), `{"x":1,"y":2}`, `{"y":2,"x":1}`)

	var container bytes.Buffer
	encoder, err := ocf.NewEncoder(schemaText, &container)
	if err != nil {
		t.Fatal(err)
	}
	if err := encoder.Encode(map[string]any{"y": 5, "x": 6}); err != nil {
		t.Fatal(err)
	}
	_ = encoder.Close()
	decoded, err := mustBuild(t, Format{Type: "avro-embedded"}).Decode(container.Bytes())
	if err != nil || string(decoded) != `{"y":5,"x":6}` {
		t.Fatalf("embedded = %s, %v", decoded, err)
	}
	_ = avro.MustParse(schemaText)
}

func TestSetMatching(t *testing.T) {
	set, err := New([]Config{
		{Topics: []string{"metrics.*"}, Value: &Format{Type: "double"}},
		{Topics: []string{"*"}, Key: &Format{Type: "int64"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if key, value := set.For("metrics.cpu"); key != nil || value.Name() != "double" {
		t.Errorf("metrics.cpu: %v %v", key, value)
	}
	if key, value := set.For("orders"); key.Name() != "int64" || value != nil {
		t.Errorf("orders: %v %v", key, value)
	}
	if key, value := (*Set)(nil).For("orders"); key != nil || value != nil {
		t.Error("nil set matched")
	}
	for _, configs := range [][]Config{{{Value: &Format{Type: "hex"}}}, {{Topics: []string{"["}, Value: &Format{Type: "hex"}}}, {{Topics: []string{"a"}}}} {
		if _, err := New(configs); err == nil {
			t.Errorf("%+v accepted", configs)
		}
	}
}

func TestMsgpackLimits(t *testing.T) {
	serde := mustBuild(t, Format{Type: "msgpack"})
	// Key order stays; non-string keys become text; timestamps read as time.
	data := []byte{0x83, 0xa1, 'z', 0x01, 0xa1, 'a', 0x92, 0xc3, 0xcb, 0x40, 0x04, 0, 0, 0, 0, 0, 0, 0x07, 0xd6, 0xff, 0, 0, 0, 0x3c}
	decoded, err := serde.Decode(data)
	if err != nil || string(decoded) != `{"z":1,"a":[true,2.5],"7":"1970-01-01T00:01:00Z"}` {
		t.Fatalf("decoded %s, %v", decoded, err)
	}
	for name, data := range map[string][]byte{
		"map32 claiming 4 billion entries":   {0xdf, 0xff, 0xff, 0xff, 0xff, 0x01},
		"array32 claiming 4 billion entries": {0xdd, 0xff, 0xff, 0xff, 0xff},
		"deep nesting":                       bytes.Repeat([]byte{0x91}, 100_000),
		"trailing bytes":                     {0x01, 0x02},
		"short string":                       {0xa5, 'a'},
	} {
		if _, err := serde.Decode(data); err == nil {
			t.Errorf("%s decoded", name)
		}
	}
}

func TestAvroEmbeddedRefusesCompression(t *testing.T) {
	var container bytes.Buffer
	encoder, err := ocf.NewEncoder(`"string"`, &container, ocf.WithCodec(ocf.Deflate))
	if err != nil {
		t.Fatal(err)
	}
	_ = encoder.Encode(strings.Repeat("a", 1000))
	_ = encoder.Close()
	if _, err := mustBuild(t, Format{Type: "avro-embedded"}).Decode(container.Bytes()); err == nil || !strings.Contains(err.Error(), "deflate") {
		t.Fatalf("compressed container: %v", err)
	}
}
