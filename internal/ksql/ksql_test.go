package ksql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func fake(t *testing.T) *Client {
	client, _ := fakeWithCloses(t)
	return client
}

func fakeWithCloses(t *testing.T) (*Client, chan string) {
	t.Helper()
	closed := make(chan string, 10)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch r.URL.Path {
		case "/close-query":
			closed <- body["queryId"].(string)
		case "/ksql":
			if strings.HasPrefix(body["ksql"].(string), "SHOW") {
				_, _ = w.Write([]byte(`[{"@type":"streams","streams":[{"name":"ORDERS","topic":"orders","keyFormat":"KAFKA","valueFormat":"JSON"}]},` +
					`{"@type":"tables","tables":[]},{"@type":"queries","queries":[{"id":"CSAS_1","queryString":"CREATE ...","sinks":["BIG"],"state":"RUNNING"}]}]`))
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"@type":"statement_error","error_code":40001,"message":"line 1:1: Syntax Error"}`))
		case "/query-stream":
			if r.Header.Get("Accept") != "application/vnd.ksqlapi.delimited.v1" {
				t.Errorf("accept %q", r.Header.Get("Accept"))
			}
			sql := body["sql"].(string)
			if strings.Contains(sql, "nope") {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"@type":"statement_error","message":"NOPE does not exist."}`))
				return
			}
			_, _ = w.Write([]byte(`{"queryId":"q1","columnNames":["ID","STATUS"],"columnTypes":["INTEGER","STRING"]}` + "\n"))
			rows := 3
			if strings.Contains(sql, "EMIT CHANGES") {
				rows = 1000
			}
			for index := range rows {
				fmt.Fprintf(w, "[%d,\"paid\"]\n", index)
			}
			if strings.Contains(sql, "EMIT CHANGES") {
				w.(http.Flusher).Flush()
				<-r.Context().Done() // a push query runs until the client leaves
			}
		}
	}))
	t.Cleanup(server.Close)
	client, err := New(Config{URL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return client, closed
}

func TestOverview(t *testing.T) {
	overview, err := fake(t).Overview(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(overview.Streams) != 1 || overview.Streams[0].Topic != "orders" || len(overview.Tables) != 0 || overview.Queries[0].State != "RUNNING" {
		t.Fatalf("%+v", overview)
	}
}

func TestExecuteError(t *testing.T) {
	_, err := fake(t).Execute(context.Background(), "SELEC 1;", nil)
	var answer *HTTPError
	if !errors.As(err, &answer) || answer.Status != http.StatusBadRequest || answer.Message != "ksqldb: line 1:1: Syntax Error" {
		t.Fatalf("%v", err)
	}
}

func TestRun(t *testing.T) {
	client := fake(t)
	limits := Limits{Rows: 100, Bytes: 1 << 20, Time: 5 * time.Second}

	pull, err := client.Run(context.Background(), "SELECT * FROM T;", nil, limits)
	if err != nil || !pull.Complete || len(pull.Rows) != 3 || pull.Columns[1] != "STATUS" || string(pull.Rows[2]) != `[2,"paid"]` {
		t.Fatalf("pull %+v %v", pull, err)
	}

	start := time.Now()
	push, err := client.Run(context.Background(), "SELECT * FROM S EMIT CHANGES;", nil, Limits{Rows: 10, Bytes: 1 << 20, Time: 5 * time.Second})
	if err != nil || push.Complete || push.Stopped != "rows" || len(push.Rows) != 10 || time.Since(start) > 2*time.Second {
		t.Fatalf("push by rows %+v %v", push, err)
	}

	bySize, err := client.Run(context.Background(), "SELECT * FROM S EMIT CHANGES;", nil, Limits{Rows: 10000, Bytes: 100, Time: 5 * time.Second})
	if err != nil || bySize.Stopped != "size" || len(bySize.Rows) == 0 || len(bySize.Rows) > 12 {
		t.Fatalf("push by size %d rows %q %v", len(bySize.Rows), bySize.Stopped, err)
	}

	byTime, err := client.Run(context.Background(), "SELECT * FROM S EMIT CHANGES;", nil, Limits{Rows: 10000, Bytes: 1 << 20, Time: 300 * time.Millisecond})
	if err != nil || byTime.Stopped != "time" || len(byTime.Rows) != 1000 {
		t.Fatalf("push by time %d rows %q %v", len(byTime.Rows), byTime.Stopped, err)
	}

	_, err = client.Run(context.Background(), "SELECT * FROM nope EMIT CHANGES;", nil, limits)
	var answer *HTTPError
	if !errors.As(err, &answer) || answer.Status != http.StatusBadRequest || !strings.Contains(answer.Message, "NOPE does not exist") {
		t.Fatalf("%v", err)
	}
}

func TestRunClosesStoppedQueries(t *testing.T) {
	client, closed := fakeWithCloses(t)
	if _, err := client.Run(context.Background(), "SELECT * FROM T;", nil, Limits{Rows: 100, Bytes: 1 << 20, Time: time.Second}); err != nil {
		t.Fatal(err)
	}
	if len(closed) != 0 {
		t.Fatal("a finished pull query needs no close")
	}
	if _, err := client.Run(context.Background(), "SELECT * FROM S EMIT CHANGES;", nil, Limits{Rows: 10000, Bytes: 1 << 20, Time: 200 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if id := <-closed; id != "q1" {
		t.Fatalf("closed %q", id)
	}
}

func TestUnreachable(t *testing.T) {
	client, _ := New(Config{URL: "http://127.0.0.1:1"})
	_, err := client.Overview(context.Background())
	var answer *HTTPError
	if !errors.As(err, &answer) || answer.Status != http.StatusBadGateway {
		t.Fatalf("%v", err)
	}
}
