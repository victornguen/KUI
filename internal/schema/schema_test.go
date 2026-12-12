package schema

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/hamba/avro/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

const (
	avroSchema  = `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"note","type":["null","string"]}]}`
	jsonSchema  = `{"type":"object","properties":{"id":{"type":"integer"}},"required":["id"]}`
	protoSchema = `syntax = "proto3"; package demo; message Other { int32 x = 1; } message Order { message Line { string sku = 1; } int64 id = 1; Line line = 2; }`
)

func fakeRegistry(t *testing.T) (*Registry, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	schemas := map[string]string{
		"1": `{"schema":` + quote(avroSchema) + `}`,
		"2": `{"schemaType":"PROTOBUF","schema":` + quote(protoSchema) + `}`,
		"3": `{"schemaType":"JSON","schema":` + quote(jsonSchema) + `}`,
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		for subject, id := range map[string]string{"orders-value": "1", "shipments-value": "2", "events-value": "3"} {
			if strings.HasPrefix(r.URL.Path, "/subjects/"+subject+"/versions/") {
				var stored map[string]any
				_ = json.Unmarshal([]byte(schemas[id]), &stored)
				stored["subject"], stored["version"], stored["id"] = subject, 1, json.Number(id)
				encoded, _ := json.Marshal(stored)
				_, _ = w.Write(encoded)
				return
			}
		}
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/schemas/ids/"), "/")
		body, ok := schemas[parts[0]]
		switch {
		case !ok:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error_code":40403,"message":"Schema not found"}`))
		case len(parts) == 2 && parts[1] == "versions":
			_, _ = w.Write([]byte(`[{"subject":"orders-value","version":1}]`))
		default:
			_, _ = w.Write([]byte(body))
		}
	}))
	t.Cleanup(server.Close)
	registry, err := New(Config{URL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return registry, &calls
}

func quote(value string) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

func wire(id int, rest ...[]byte) []byte {
	out := []byte{0, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(out[1:], uint32(id))
	for _, part := range rest {
		out = append(out, part...)
	}
	return out
}

func TestDecode(t *testing.T) {
	registry, calls := fakeRegistry(t)
	ctx := context.Background()

	avroBytes, err := avro.Marshal(avro.MustParse(avroSchema), map[string]any{"id": int64(42), "note": "rush"})
	if err != nil {
		t.Fatal(err)
	}
	decoded, info := registry.Decode(ctx, wire(1, avroBytes))
	if info == nil || info.Error != "" || info.Type != "AVRO" || info.Subject != "orders-value" {
		t.Fatalf("avro info = %+v", info)
	}
	if string(decoded) != `{"id":42,"note":"rush"}` {
		t.Fatalf("avro = %s", decoded)
	}
	before := calls.Load()
	registry.Decode(ctx, wire(1, avroBytes))
	if calls.Load() != before {
		t.Fatal("schema was fetched again instead of cached")
	}

	// Message index [1, 0] is not used here; [1] is the second top-level message: Order.
	file, err := compileProto(ctx, protoSchema, nil)
	if err != nil {
		t.Fatal(err)
	}
	order := dynamicpb.NewMessage(file.Messages().ByName("Order"))
	order.Set(order.Descriptor().Fields().ByName("id"), protoValueInt(7))
	line := dynamicpb.NewMessage(file.Messages().ByName("Order").Messages().ByName("Line"))
	line.Set(line.Descriptor().Fields().ByName("sku"), protoValueString("A-1"))
	order.Set(order.Descriptor().Fields().ByName("line"), protoValueMessage(line))
	protoBytes, err := proto.Marshal(order)
	if err != nil {
		t.Fatal(err)
	}
	// Indexes are zigzag varints: count 1 (0x02), index 1 (0x02).
	decoded, info = registry.Decode(ctx, wire(2, []byte{0x02, 0x02}, protoBytes))
	if info == nil || info.Error != "" || info.Type != "PROTOBUF" {
		t.Fatalf("protobuf info = %+v", info)
	}
	if string(decoded) != `{"id":"7","line":{"sku":"A-1"}}` {
		t.Fatalf("protobuf = %s", decoded)
	}

	decoded, info = registry.Decode(ctx, wire(3, []byte(`{"a":1}`)))
	if info == nil || info.Type != "JSON" || string(decoded) != `{"a":1}` {
		t.Fatalf("json = %s %+v", decoded, info)
	}

	plain := []byte(`{"not":"wire format"}`)
	if decoded, info = registry.Decode(ctx, plain); info != nil || string(decoded) != string(plain) {
		t.Fatalf("plain JSON was touched: %s %+v", decoded, info)
	}
	unknown := wire(99, []byte("x"))
	if decoded, info = registry.Decode(ctx, unknown); info != nil || string(decoded) != string(unknown) {
		t.Fatalf("unknown id: %s %+v", decoded, info)
	}
	corrupt := wire(1, []byte{0xff})
	if decoded, info = registry.Decode(ctx, corrupt); info == nil || info.Error == "" || string(decoded) != string(corrupt) {
		t.Fatalf("corrupt avro: %s %+v", decoded, info)
	}
	if decoded, info = (*Registry)(nil).Decode(ctx, wire(1, avroBytes)); info != nil {
		t.Fatalf("nil registry decoded: %s", decoded)
	}
}

func protoValueInt(value int64) protoreflect.Value     { return protoreflect.ValueOfInt64(value) }
func protoValueString(value string) protoreflect.Value { return protoreflect.ValueOfString(value) }
func protoValueMessage(value proto.Message) protoreflect.Value {
	return protoreflect.ValueOfMessage(value.ProtoReflect())
}

func TestEncode(t *testing.T) {
	registry, _ := fakeRegistry(t)
	ctx := context.Background()
	for _, test := range []struct{ subject, message, input, want string }{
		{"orders-value", "", `{"note":"rush","id":42}`, `{"id":42,"note":"rush"}`},
		{"orders-value", "", `{"id":7,"note":null}`, `{"id":7,"note":null}`},
		{"shipments-value", "", `{"x":3}`, `{"x":3}`},
		{"shipments-value", "demo.Order.Line", `{"sku":"A-1"}`, `{"sku":"A-1"}`},
		{"shipments-value", "demo.Order", `{"id":"5","line":{"sku":"B"}}`, `{"id":"5","line":{"sku":"B"}}`},
		{"events-value", "", `{"id": 1, "extra": true}`, `{"id":1,"extra":true}`},
	} {
		encoded, decoded, err := registry.Encode(ctx, test.subject, -1, test.message, []byte(test.input))
		if err != nil {
			t.Fatalf("%s %s: %v", test.subject, test.input, err)
		}
		if decoded.Subject != test.subject {
			t.Errorf("subject = %q", decoded.Subject)
		}
		back, info := registry.Decode(ctx, encoded)
		if info == nil || info.Error != "" || string(back) != test.want {
			t.Errorf("%s %s: round trip = %s (%+v), want %s", test.subject, test.input, back, info, test.want)
		}
	}
	for _, test := range []struct{ subject, message, input, want string }{
		{"orders-value", "", `{"id":"x"}`, "id: expected an integer"},
		{"orders-value", "", `{"note":"n"}`, "id: required"},
		{"orders-value", "", `{"id":1,"note":null,"other":1}`, "other: not in the schema"},
		{"shipments-value", "demo.Nope", `{}`, "no message"},
		{"shipments-value", "", `{"x":"y"}`, "demo.Other"},
		{"events-value", "", `{"name":"no id"}`, "/: missing property 'id'"},
		{"events-value", "", `not json`, "not valid JSON"},
	} {
		_, _, err := registry.Encode(ctx, test.subject, -1, test.message, []byte(test.input))
		var httpErr *HTTPError
		if !errors.As(err, &httpErr) || httpErr.Status != http.StatusBadRequest || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s %s: err = %v, want 400 with %q", test.subject, test.input, err, test.want)
		}
	}
	if _, _, err := registry.Encode(ctx, "missing-value", -1, "", []byte(`{}`)); err == nil || err.(*HTTPError).Status != http.StatusNotFound {
		t.Errorf("unknown subject: %v", err)
	}
}

func TestJSONSchemaLoadsNothing(t *testing.T) {
	if _, err := compileJSONSchema(`{"$ref":"file:///etc/hosts"}`, map[string]string{}); err == nil {
		t.Fatal("a file $ref compiled")
	}
	if _, err := compileJSONSchema(`{"$ref":"https://example.com/s.json"}`, map[string]string{}); err == nil {
		t.Fatal("a remote $ref compiled")
	}
	if _, err := compileJSONSchema(`{"$ref":"address.json"}`, map[string]string{"address.json": `{"type":"string"}`}); err != nil {
		t.Fatalf("reference: %v", err)
	}
}
