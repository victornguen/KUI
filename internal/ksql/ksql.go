// Package ksql talks to a ksqlDB server's REST API: statements, queries with
// bounded results, and the lists of streams, tables and persistent queries.
package ksql

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/victornguen/KUI/internal/tlsconfig"
)

// Config is the ksqlDB server of a cluster.
type Config struct {
	URL      string            `yaml:"url"`
	Username string            `yaml:"username"`
	Password string            `yaml:"password"`
	TLS      *tlsconfig.Config `yaml:"tls"`
	// BypassMasking lets admins run statements and queries. ksqlDB reads and
	// writes topics with its own rights, so KUI's masking (fields, Connect
	// secrets) and protected topics do not hold there: a renamed column or a
	// CREATE STREAM AS SELECT shows any field. Off: streams, tables and queries are only listed.
	BypassMasking bool `yaml:"bypassMasking"`
}

// Client talks to one ksqlDB server.
type Client struct {
	bypassMasking            bool
	base, username, password string
	http                     *http.Client
	// stream has no client timeout: push queries end by their context.
	stream *http.Client
}

// New creates the client; it does no network I/O.
func New(config Config) (*Client, error) {
	if config.URL == "" {
		return nil, errors.New("ksqldb: url is required")
	}
	httpClient, err := tlsconfig.HTTPClient(config.TLS)
	if err != nil {
		return nil, fmt.Errorf("ksqldb tls: %w", err)
	}
	stream := *httpClient
	stream.Timeout = 0
	return &Client{bypassMasking: config.BypassMasking, base: strings.TrimRight(config.URL, "/"), username: config.Username, password: config.Password, http: httpClient, stream: &stream}, nil
}

// BypassMasking tells whether statements and queries may run.
func (c *Client) BypassMasking() bool { return c.bypassMasking }

// HTTPError is an error answer of ksqlDB, or 502 when it is unreachable.
type HTTPError struct {
	Status  int
	Message string
}

func (e *HTTPError) Error() string   { return e.Message }
func (e *HTTPError) HTTPStatus() int { return e.Status }

func (c *Client) post(ctx context.Context, client *http.Client, path, accept string, body any) (*http.Response, error) {
	encoded, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(encoded))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Accept", accept)
	request.Header.Set("Content-Type", "application/json")
	if c.username != "" {
		request.SetBasicAuth(c.username, c.password)
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, &HTTPError{Status: http.StatusBadGateway, Message: "ksqldb is unavailable: " + err.Error()}
	}
	if response.StatusCode < 400 {
		return response, nil
	}
	defer response.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	var answer struct {
		Message string `json:"message"`
	}
	_ = json.Unmarshal(data, &answer)
	status := response.StatusCode
	if status >= 500 {
		status = http.StatusBadGateway
	}
	return nil, &HTTPError{Status: status, Message: "ksqldb: " + cmpOr(answer.Message, response.Status)}
}

func cmpOr(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}

// Execute runs statements (CREATE, DROP, TERMINATE, SHOW, ...) and returns
// ksqlDB's answer, one entry per statement.
func (c *Client) Execute(ctx context.Context, statements string, properties map[string]string) (json.RawMessage, error) {
	response, err := c.post(ctx, c.http, "/ksql", "application/vnd.ksql.v1+json",
		map[string]any{"ksql": statements, "streamsProperties": orEmpty(properties)})
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 8<<20))
	if err != nil {
		return nil, &HTTPError{Status: http.StatusBadGateway, Message: "ksqldb: " + err.Error()}
	}
	return data, nil
}

func orEmpty(properties map[string]string) map[string]string {
	if properties == nil {
		return map[string]string{}
	}
	return properties
}

// Source is a stream or a table.
type Source struct {
	Name        string `json:"name"`
	Topic       string `json:"topic"`
	KeyFormat   string `json:"keyFormat"`
	ValueFormat string `json:"valueFormat"`
	IsWindowed  bool   `json:"isWindowed"`
}

// Query is a persistent query.
type Query struct {
	ID          string   `json:"id"`
	QueryString string   `json:"queryString"`
	Sinks       []string `json:"sinks"`
	State       string   `json:"state"`
}

// Overview lists the streams, tables and persistent queries.
type Overview struct {
	Streams []Source `json:"streams"`
	Tables  []Source `json:"tables"`
	Queries []Query  `json:"queries"`
}

// Overview runs SHOW STREAMS, SHOW TABLES and SHOW QUERIES.
func (c *Client) Overview(ctx context.Context) (Overview, error) {
	data, err := c.Execute(ctx, "SHOW STREAMS; SHOW TABLES; SHOW QUERIES;", nil)
	if err != nil {
		return Overview{}, err
	}
	var answers []struct {
		Streams []Source `json:"streams"`
		Tables  []Source `json:"tables"`
		Queries []Query  `json:"queries"`
	}
	if err := json.Unmarshal(data, &answers); err != nil {
		return Overview{}, &HTTPError{Status: http.StatusBadGateway, Message: "ksqldb: unexpected answer: " + err.Error()}
	}
	result := Overview{Streams: []Source{}, Tables: []Source{}, Queries: []Query{}}
	for _, answer := range answers {
		result.Streams = append(result.Streams, answer.Streams...)
		result.Tables = append(result.Tables, answer.Tables...)
		result.Queries = append(result.Queries, answer.Queries...)
	}
	return result, nil
}

// Result holds the rows of a query. Complete: the query ended by itself (a
// pull query, or LIMIT reached); otherwise KUI stopped it at a cap.
type Result struct {
	QueryID  string            `json:"queryId"`
	Columns  []string          `json:"columns"`
	Types    []string          `json:"types"`
	Rows     []json.RawMessage `json:"rows"`
	Complete bool              `json:"complete"`
	// Stopped says which cap stopped a push query: rows, size or time.
	Stopped string `json:"stopped,omitempty"`
}

// Limits bound a query: push queries (EMIT CHANGES) never end by themselves.
type Limits struct {
	Rows  int
	Bytes int
	Time  time.Duration
}

// Run runs a SELECT and reads rows until the query ends or a limit is hit.
// Leaving early also closes the query: ksqlDB notices a closed connection
// only when it next writes a row, so a quiet push query would keep running.
func (c *Client) Run(ctx context.Context, sql string, properties map[string]string, limits Limits) (result Result, err error) {
	ctx, cancel := context.WithTimeout(ctx, limits.Time)
	defer cancel()
	defer func() {
		if result.QueryID != "" && !result.Complete {
			c.closeQuery(result.QueryID)
		}
	}()
	response, err := c.post(ctx, c.stream, "/query-stream", "application/vnd.ksqlapi.delimited.v1",
		map[string]any{"sql": sql, "properties": orEmpty(properties)})
	if err != nil {
		if ctx.Err() != nil {
			return Result{}, &HTTPError{Status: http.StatusGatewayTimeout, Message: "ksqldb did not answer in time"}
		}
		return Result{}, err
	}
	defer response.Body.Close()

	reader := bufio.NewReaderSize(response.Body, 64<<10)
	result = Result{Rows: []json.RawMessage{}}
	size := 0
	for {
		line, err := readLine(reader, limits.Bytes)
		if errors.Is(err, io.EOF) {
			result.Complete = true
			return result, nil
		}
		if err != nil {
			switch {
			case ctx.Err() != nil:
				result.Stopped = "time"
			case errors.Is(err, errLineTooLong):
				result.Stopped = "size"
			default:
				return result, &HTTPError{Status: http.StatusBadGateway, Message: "ksqldb: " + err.Error()}
			}
			return result, nil
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		if result.Columns == nil {
			var header struct {
				QueryID     string   `json:"queryId"`
				ColumnNames []string `json:"columnNames"`
				ColumnTypes []string `json:"columnTypes"`
			}
			if err := json.Unmarshal(line, &header); err != nil {
				return result, &HTTPError{Status: http.StatusBadGateway, Message: "ksqldb: unexpected header: " + err.Error()}
			}
			result.QueryID, result.Columns, result.Types = header.QueryID, orNone(header.ColumnNames), orNone(header.ColumnTypes)
			continue
		}
		if line[0] != '[' {
			// An error inside the stream: {"@type":"generic_error","message":...}.
			var failure struct {
				Message string `json:"message"`
			}
			_ = json.Unmarshal(line, &failure)
			return result, &HTTPError{Status: http.StatusBadGateway, Message: "ksqldb: " + cmpOr(failure.Message, string(line))}
		}
		size += len(line)
		if size > limits.Bytes {
			result.Stopped = "size"
			return result, nil
		}
		result.Rows = append(result.Rows, json.RawMessage(bytes.Clone(line)))
		if len(result.Rows) >= limits.Rows {
			result.Stopped = "rows"
			return result, nil
		}
	}
}

// closeQuery ends a push query; best effort, ksqlDB also ends it on its next write.
func (c *Client) closeQuery(id string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	response, err := c.post(ctx, c.http, "/close-query", "application/json", map[string]string{"queryId": id})
	if err == nil {
		_ = response.Body.Close()
	}
}

func orNone(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

var errLineTooLong = errors.New("row too large")

// readLine reads one line of at most limit bytes.
func readLine(reader *bufio.Reader, limit int) ([]byte, error) {
	var line []byte
	for {
		chunk, err := reader.ReadSlice('\n')
		line = append(line, chunk...)
		if len(line) > limit {
			return nil, errLineTooLong
		}
		switch {
		case err == nil:
			return bytes.TrimRight(line, "\r\n"), nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF) && len(bytes.TrimSpace(line)) > 0:
			return line, nil
		default:
			return nil, err
		}
	}
}
