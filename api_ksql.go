package main

import (
	"net/http"
	"strings"
	"time"

	"github.com/victornguen/KUI/internal/ksql"
)

// ksqlDB runs with its own credentials: statements and queries skip KUI's
// masking and protected topics. They need ksqldb.bypassMasking on the cluster
// and the admin role. Columns named like masked fields are still hidden, as a
// courtesy: renamed or computed columns are not.
func (a *api) registerKsql(mux *http.ServeMux) {
	base := "/api/v1/clusters/{cluster}/ksql"
	mux.HandleFunc("GET "+base, a.ksqlOverview)
	mux.HandleFunc("POST "+base+"/statements", a.write(RoleAdmin, a.ksqlStatements))
	mux.HandleFunc("POST "+base+"/query", a.write(RoleAdmin, a.ksqlQuery))
}

const (
	ksqlDefaultRows = 100
	ksqlMaxRows     = 1000
	ksqlQueryTime   = 10 * time.Second
)

func (a *api) ksqlClient(w http.ResponseWriter, r *http.Request) (*ksql.Client, bool) {
	client, err := a.clusters.Ksql(r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return nil, false
	}
	return client, true
}

func (a *api) ksqlOverview(w http.ResponseWriter, r *http.Request) {
	client, ok := a.ksqlClient(w, r)
	if !ok {
		return
	}
	overview, err := client.Overview(r.Context())
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, overview)
}

type ksqlRequest struct {
	Ksql       string            `json:"ksql"`
	SQL        string            `json:"sql"`
	Properties map[string]string `json:"properties"`
	Limit      int               `json:"limit"`
}

// ksqlRunner is the client when statements and queries are allowed.
func (a *api) ksqlRunner(w http.ResponseWriter, r *http.Request) (*ksql.Client, bool) {
	client, ok := a.ksqlClient(w, r)
	if ok && !client.BypassMasking() {
		writeError(w, http.StatusForbidden, "running ksqlDB statements is off on this cluster: ksqlDB skips KUI's masking, "+
			"so an operator must allow it with ksqldb.bypassMasking")
		return nil, false
	}
	return client, ok
}

func (a *api) ksqlStatements(w http.ResponseWriter, r *http.Request) {
	var body ksqlRequest
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(body.Ksql) == "" {
		writeError(w, http.StatusBadRequest, "ksql is required")
		return
	}
	client, ok := a.ksqlRunner(w, r)
	if !ok {
		return
	}
	answer, err := client.Execute(r.Context(), body.Ksql, body.Properties)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(answer)
}

// ksqlQuery runs a SELECT. Push queries (EMIT CHANGES) stop after the row
// limit, 8 MiB or 10 s, whichever comes first.
// ponytail: answers once at the end; stream rows over SSE if people want to watch.
func (a *api) ksqlQuery(w http.ResponseWriter, r *http.Request) {
	var body ksqlRequest
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(body.SQL) == "" {
		writeError(w, http.StatusBadRequest, "sql is required")
		return
	}
	if body.Limit <= 0 {
		body.Limit = ksqlDefaultRows
	}
	client, ok := a.ksqlRunner(w, r)
	if !ok {
		return
	}
	result, err := client.Run(r.Context(), body.SQL, body.Properties, ksql.Limits{Rows: min(body.Limit, ksqlMaxRows), Bytes: 8 << 20, Time: ksqlQueryTime})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	masked := false
	for index, row := range result.Rows {
		var changed bool
		result.Rows[index], changed = a.clusters.MaskRow(result.Columns, row)
		masked = masked || changed
	}
	writeJSON(w, http.StatusOK, struct {
		ksql.Result
		Masked bool `json:"masked,omitempty"`
	}{result, masked})
}
