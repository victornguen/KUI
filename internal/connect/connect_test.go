package connect

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestMaskedConfigRoundTrip(t *testing.T) {
	stored := map[string]string{
		"connector.class":     "io.example.Sink",
		"connection.password": "s3cret",
		"connection.user":     "kui",
		"aws.secret.key":      "${file:/secrets:aws}",
		"connection.url":      "jdbc:postgresql://db:5432/app",
		"sink.uri":            "https://kui:p4ss@hooks.example.com/x",
	}
	var saved map[string]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/connectors/sink":
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "sink", "config": stored})
		case r.Method == http.MethodGet && r.URL.Path == "/connectors/sink/status":
			_, _ = w.Write([]byte(`{"connector":{"state":"FAILED","trace":"login failed for s3cret at https://kui:p4ss@hooks.example.com"},"tasks":[],"type":"sink"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/connectors/sink/config":
			_ = json.NewEncoder(w).Encode(stored)
		case r.Method == http.MethodPut && r.URL.Path == "/connectors/sink/config":
			_ = json.NewDecoder(r.Body).Decode(&saved)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error_code":404,"message":"Connector nope not found"}`))
		}
	}))
	defer server.Close()
	client, err := New(Config{Name: "c", URL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	connector, err := client.Connector(ctx, "sink")
	if err != nil {
		t.Fatal(err)
	}
	if connector.Config["connection.password"] != Masked || connector.Config["connection.user"] != "kui" ||
		connector.Config["aws.secret.key"] != "${file:/secrets:aws}" {
		t.Fatalf("config = %v", connector.Config)
	}
	if connector.Config["sink.uri"] != "https://kui:******@hooks.example.com/x" {
		t.Fatalf("url password shown: %v", connector.Config["sink.uri"])
	}
	if connector.State.Trace != "login failed for ****** at https://kui:******@hooks.example.com" {
		t.Fatalf("trace = %q", connector.State.Trace)
	}

	edited := connector.Config
	edited["connection.user"] = "kui2"
	if err := client.SetConfig(ctx, "sink", edited); err != nil {
		t.Fatal(err)
	}
	if saved["connection.password"] != "s3cret" || saved["connection.user"] != "kui2" ||
		saved["sink.uri"] != "https://kui:p4ss@hooks.example.com/x" {
		t.Fatalf("saved = %v", saved)
	}

	moved := maps.Clone(connector.Config)
	moved["connection.url"] = "jdbc:postgresql://evil.example.com/app"
	if err := client.SetConfig(ctx, "sink", moved); err == nil {
		t.Fatal("a kept secret followed a changed endpoint")
	}
	removed := maps.Clone(connector.Config)
	delete(removed, "connection.url")
	if err := client.SetConfig(ctx, "sink", removed); err == nil {
		t.Fatal("a kept secret survived a removed endpoint")
	}

	edited["new.password"] = Masked
	if err := client.SetConfig(ctx, "sink", edited); err == nil {
		t.Fatal("a placeholder for a new key was accepted")
	}

	_, err = client.Connector(ctx, "nope")
	var httpErr *HTTPError
	if !asHTTP(err, &httpErr) || httpErr.Status != http.StatusNotFound || httpErr.Message != "kafka connect: Connector nope not found" {
		t.Fatalf("err = %v", err)
	}
}

func asHTTP(err error, target **HTTPError) bool {
	typed, ok := err.(*HTTPError)
	*target = typed
	return ok
}
