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
		got := clusters.prepare(context.Background(), &cluster{registry: registry}, Record{Value: wire})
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
