package serde

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestHTTPSerde(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/orders/decode":
			if bytes.Equal(body, []byte{0xff}) {
				http.Error(w, "not an order", http.StatusUnprocessableEntity)
				return
			}
			_, _ = w.Write([]byte(`{"upper":"` + strings.ToUpper(string(body)) + `"}`))
		case "/orders/encode":
			_, _ = w.Write(bytes.ToLower(body))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	set, err := New([]Config{{Topics: []string{"orders"}, Value: &Format{Type: "http", URL: server.URL + "/orders/", Encode: true}}})
	if err != nil {
		t.Fatal(err)
	}
	_, value := set.For("orders")
	decoded, err := value.Decode([]byte("abc"))
	if err != nil || string(decoded) != `{"upper":"ABC"}` {
		t.Fatalf("decode: %q %v", decoded, err)
	}
	if _, err := value.Decode([]byte{0xff}); err == nil || !strings.Contains(err.Error(), "not an order") {
		t.Fatalf("plugin error not passed on: %v", err)
	}
	encoded, err := value.Encode([]byte("XYZ"))
	if err != nil || string(encoded) != "xyz" {
		t.Fatalf("encode: %q %v", encoded, err)
	}
	before := calls.Load()
	if _, err := value.Encode(nil); err != nil || calls.Load() != before {
		t.Fatalf("the encodable probe must not call the plugin: %v", err)
	}

	readOnly, _ := newHTTPSerde(server.URL+"/orders", false)
	if _, err := readOnly.Encode([]byte("x")); !errors.Is(err, ErrNotEncodable) {
		t.Fatalf("without encode: %v", err)
	}
	for _, bad := range []string{"", "localhost:9090", "ftp://host/x"} {
		if _, err := New([]Config{{Topics: []string{"x"}, Value: &Format{Type: "http", URL: bad}}}); err == nil {
			t.Fatalf("url %q accepted", bad)
		}
	}
}
