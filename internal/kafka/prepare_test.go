package kafka

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/victornguen/KUI/internal/schema"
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
