package main

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/victornguen/KUI/internal/kafka"
	"github.com/victornguen/KUI/internal/ksql"
)

func TestKsqlStatementsNeedBypassMasking(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"@type":"currentStatus"}]`))
	}))
	defer server.Close()
	clusters, err := kafka.New(nil,
		kafka.ClusterConfig{Name: "listed", Brokers: []string{"127.0.0.1:1"}, KsqlDB: &ksql.Config{URL: server.URL}},
		kafka.ClusterConfig{Name: "allowed", Brokers: []string{"127.0.0.1:1"}, KsqlDB: &ksql.Config{URL: server.URL, BypassMasking: true}})
	require.NoError(t, err)
	defer clusters.Close()
	authorization := &auth{} // no login: everyone has the default role
	authorization.access, err = newAccess(AccessConfig{DefaultRole: "admin"}, clusters.Names(), false)
	require.NoError(t, err)
	mux := http.NewServeMux()
	(&api{clusters: clusters, auth: authorization, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}).register(mux)

	run := func(cluster string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/"+cluster+"/ksql/statements", strings.NewReader(`{"ksql":"SHOW STREAMS;"}`))
		r.Header.Set("Content-Type", "application/json")
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, r)
		return recorder
	}
	listed := run("listed")
	assert.Equal(t, http.StatusForbidden, listed.Code)
	assert.Contains(t, listed.Body.String(), "ksqldb.bypassMasking")
	assert.Equal(t, http.StatusOK, run("allowed").Code)

	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/clusters", nil))
	assert.Contains(t, recorder.Body.String(), `"name":"listed","role":"admin","schemaRegistry":false,"connect":false,"ksqldb":true,"ksqlStatements":false`)
	assert.Contains(t, recorder.Body.String(), `"name":"allowed","role":"admin","schemaRegistry":false,"connect":false,"ksqldb":true,"ksqlStatements":true`)
}
