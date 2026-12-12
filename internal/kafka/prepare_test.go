package kafka

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/victornguen/KUI/internal/schema"
	"github.com/victornguen/KUI/internal/serde"
)

func TestPrepareWithholdsUndecodedSchemaData(t *testing.T) {
	// A registry that knows no schema at all answers 500: decoding fails.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	registry, err := schema.New(schema.Config{URL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	wire := append([]byte{0, 0, 0, 0, 1}, []byte("\x0asecret")...)
	for _, fields := range [][]string{{"password"}, nil} {
		masker, err := NewMasker(MaskingConfig{Fields: fields})
		if err != nil {
			t.Fatal(err)
		}
		clusters := &Clusters{masker: masker}
		got := clusters.prepare(context.Background(), &cluster{registry: registry}, "orders", Record{Value: wire})
		if got.ValueSchema == nil || got.ValueSchema.Error == "" {
			t.Fatalf("decode error not reported: %+v", got.ValueSchema)
		}
		want := wire
		if fields != nil {
			want = []byte(Withheld)
		}
		if string(got.Value) != string(want) {
			t.Fatalf("fields %v: value = %q", fields, got.Value)
		}
	}
}

func TestProtectedTopics(t *testing.T) {
	c := &cluster{protectedTopics: []string{"schemas-*"}}
	for topic, want := range map[string]bool{
		"__consumer_offsets": true, "_schemas": true, "_confluent-license": true, "_connect-configs": true,
		"connect-configs": true, "connect-offsets": true, "my-connect-status": true, "schemas-prod": true,
		"orders": false, "connector-events": false, "payments-status": false,
	} {
		if got := c.protected(topic); got != want {
			t.Errorf("protected(%q) = %v, want %v", topic, got, want)
		}
	}
}

func TestProtectedTopicsMaskSecrets(t *testing.T) {
	clusters := &Clusters{}
	value := []byte(`{"properties":{"connector.class":"x.Sink","connection.password":"s3cret","ssl.key":"k","topics":"orders"}}`)
	got := clusters.prepare(context.Background(), &cluster{}, "connect-configs", Record{Value: value})
	want := `{"properties":{"connector.class":"x.Sink","connection.password":"***","ssl.key":"***","topics":"orders"}}`
	if string(got.Value) != want {
		t.Fatalf("value = %s", got.Value)
	}
	if plain := clusters.prepare(context.Background(), &cluster{}, "orders", Record{Value: value}); string(plain.Value) != string(value) {
		t.Fatalf("ordinary topic masked: %s", plain.Value)
	}
}

func TestPrepareWithSerdes(t *testing.T) {
	serdes, err := serde.New([]serde.Config{{Topics: []string{"metrics"}, Key: &serde.Format{Type: "int64"}, Value: &serde.Format{Type: "msgpack"}}})
	if err != nil {
		t.Fatal(err)
	}
	masker, err := NewMasker(MaskingConfig{Fields: []string{"password"}})
	if err != nil {
		t.Fatal(err)
	}
	clusters := &Clusters{masker: masker}
	c := &cluster{serdes: serdes}
	_, valueFormat := serdes.For("metrics")
	value, _ := valueFormat.Encode([]byte(`{"cpu":0.5,"password":"p"}`))
	got := clusters.prepare(context.Background(), c, "metrics", Record{Key: []byte{0, 0, 0, 0, 0, 0, 0, 7}, Value: value})
	if string(got.Key) != "7" || got.KeyFormat.Name != "int64" || got.ValueFormat.Name != "msgpack" {
		t.Fatalf("decoded %q %+v %+v", got.Key, got.KeyFormat, got.ValueFormat)
	}
	// The encoder writes map keys in any order.
	var decoded map[string]any
	if json.Unmarshal(got.Value, &decoded) != nil || !reflect.DeepEqual(decoded, map[string]any{"cpu": 0.5, "password": "***"}) || !got.Masked {
		t.Fatalf("value = %s masked=%v", got.Value, got.Masked)
	}
	// Data that does not decode is withheld while masking fields.
	bad := clusters.prepare(context.Background(), c, "metrics", Record{Key: []byte{1}, Value: []byte{0xc1}})
	if bad.KeyFormat.Error == "" || string(bad.Value) != Withheld || !bad.Masked {
		t.Fatalf("bad: %+v %q", bad.KeyFormat, bad.Value)
	}
	// Other topics are untouched.
	if other := clusters.prepare(context.Background(), c, "orders", Record{Value: []byte("x")}); other.ValueFormat != nil {
		t.Fatal("orders decoded")
	}
}
