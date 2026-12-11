// Package connect is a client of the Kafka Connect REST API.
package connect

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/victornguen/KUI/internal/tlsconfig"
)

// Config is one Connect cluster.
type Config struct {
	Name     string            `yaml:"name"`
	URL      string            `yaml:"url"`
	Username string            `yaml:"username"`
	Password string            `yaml:"password"`
	TLS      *tlsconfig.Config `yaml:"tls"`
}

// Masked replaces sensitive config values in answers; sending it back keeps
// the stored value.
const Masked = "******"

var (
	// sensitive matches config keys whose values are hidden.
	sensitive = regexp.MustCompile(`(?i)(password|passwd|secret|token|credential|private|api\.?key|jaas|user\.info|auth|\.key$)`)
	// endpoint matches keys that say where a connector connects: a kept
	// secret must not follow a changed endpoint to another server.
	endpoint = regexp.MustCompile(`(?i)(url|uri|host|server|endpoint|address|bootstrap|region|bucket|dsn|proxy|connection\.string|connector\.class)`)
	// reference is a whole ${provider:path:key} value: not a secret itself.
	reference = regexp.MustCompile(`^\$\{[^{}]+\}$`)
	// userInfo is user:password@ in a URL.
	userInfo = regexp.MustCompile(`(://[^/\s:@]+):[^/\s@]+@`)
)

// Client talks to one Connect cluster.
type Client struct {
	name, base, username, password string
	http                           *http.Client
}

// New creates the client; it does no network I/O.
func New(config Config) (*Client, error) {
	if config.Name == "" || config.URL == "" {
		return nil, errors.New("connect: name and url are required")
	}
	httpClient, err := tlsconfig.HTTPClient(config.TLS)
	if err != nil {
		return nil, fmt.Errorf("connect %q tls: %w", config.Name, err)
	}
	return &Client{name: config.Name, base: strings.TrimRight(config.URL, "/"), username: config.Username, password: config.Password, http: httpClient}, nil
}

// Name is the configured name of the Connect cluster.
func (c *Client) Name() string { return c.name }

// HTTPError is an error answer of Connect, or 502 when it is unreachable.
type HTTPError struct {
	Status  int
	Message string
}

func (e *HTTPError) Error() string   { return e.Message }
func (e *HTTPError) HTTPStatus() int { return e.Status }

func (c *Client) do(ctx context.Context, method, path string, body, target any) error {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.base+path, reader)
	if err != nil {
		return err
	}
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if c.username != "" {
		request.SetBasicAuth(c.username, c.password)
	}
	response, err := c.http.Do(request)
	if err != nil {
		return &HTTPError{Status: http.StatusBadGateway, Message: "kafka connect is unavailable: " + err.Error()}
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 8<<20))
	if err != nil {
		return &HTTPError{Status: http.StatusBadGateway, Message: "kafka connect: " + err.Error()}
	}
	if response.StatusCode >= 400 {
		var answer struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(data, &answer)
		status := response.StatusCode
		if status >= 500 {
			status = http.StatusBadGateway
		}
		return &HTTPError{Status: status, Message: "kafka connect: " + cmpOr(answer.Message, response.Status)}
	}
	if target == nil || len(data) == 0 {
		return nil
	}
	return json.Unmarshal(data, target)
}

func cmpOr(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}

// State is the status of a connector or a task.
type State struct {
	State    string `json:"state"`
	WorkerID string `json:"worker_id"`
	Trace    string `json:"trace,omitempty"`
}

// TaskState is the status of one task.
type TaskState struct {
	ID int `json:"id"`
	State
}

// Connector is a connector with its config and status.
type Connector struct {
	Name   string            `json:"name"`
	Type   string            `json:"type"`
	Config map[string]string `json:"config"`
	State  State             `json:"connector"`
	Tasks  []TaskState       `json:"tasks"`
	Topics []string          `json:"topics,omitempty"`
}

// Connectors lists connectors with config and status, sorted by name.
func (c *Client) Connectors(ctx context.Context) ([]Connector, error) {
	var expanded map[string]struct {
		Info struct {
			Type   string            `json:"type"`
			Config map[string]string `json:"config"`
		} `json:"info"`
		Status struct {
			Connector State       `json:"connector"`
			Tasks     []TaskState `json:"tasks"`
		} `json:"status"`
	}
	if err := c.do(ctx, http.MethodGet, "/connectors?expand=info&expand=status", nil, &expanded); err != nil {
		return nil, err
	}
	result := make([]Connector, 0, len(expanded))
	for name, item := range expanded {
		result = append(result, scrubbed(Connector{
			Name: name, Type: item.Info.Type, Config: item.Info.Config,
			State: item.Status.Connector, Tasks: item.Status.Tasks,
		}))
	}
	slices.SortFunc(result, func(a, b Connector) int { return strings.Compare(a.Name, b.Name) })
	return result, nil
}

// Connector returns one connector with the topics it uses.
func (c *Client) Connector(ctx context.Context, name string) (Connector, error) {
	path := "/connectors/" + url.PathEscape(name)
	var info struct {
		Type   string            `json:"type"`
		Config map[string]string `json:"config"`
	}
	if err := c.do(ctx, http.MethodGet, path, nil, &info); err != nil {
		return Connector{}, err
	}
	var status struct {
		Connector State       `json:"connector"`
		Tasks     []TaskState `json:"tasks"`
		Type      string      `json:"type"`
	}
	if err := c.do(ctx, http.MethodGet, path+"/status", nil, &status); err != nil {
		return Connector{}, err
	}
	result := scrubbed(Connector{Name: name, Type: cmpOr(status.Type, info.Type), Config: info.Config, State: status.Connector, Tasks: status.Tasks})
	var topics map[string]struct {
		Topics []string `json:"topics"`
	}
	if c.do(ctx, http.MethodGet, path+"/topics", nil, &topics) == nil {
		result.Topics = topics[name].Topics
	}
	return result, nil
}

func isSecret(key, value string) bool {
	return sensitive.MatchString(key) && value != "" && !reference.MatchString(value)
}

// scrubbed masks secret settings and URL passwords, and removes secret values
// from error traces, which often quote the failing connection settings.
func scrubbed(connector Connector) Connector {
	secrets := []string{}
	config := make(map[string]string, len(connector.Config))
	for key, value := range connector.Config {
		if isSecret(key, value) {
			if len(value) >= 4 {
				secrets = append(secrets, value)
			}
			value = Masked
		}
		config[key] = userInfo.ReplaceAllString(value, "$1:"+Masked+"@")
	}
	scrub := func(trace string) string {
		for _, secret := range secrets {
			trace = strings.ReplaceAll(trace, secret, Masked)
		}
		return userInfo.ReplaceAllString(trace, "$1:"+Masked+"@")
	}
	connector.Config = config
	connector.State.Trace = scrub(connector.State.Trace)
	tasks := make([]TaskState, len(connector.Tasks))
	for index, task := range connector.Tasks {
		task.Trace = scrub(task.Trace)
		tasks[index] = task
	}
	connector.Tasks = tasks
	return connector
}

// restoreMasked puts stored secrets back where the edit kept the mask. It
// refuses when an endpoint setting changed, so that a secret cannot be sent to
// a server it was not meant for: retype it then.
func restoreMasked(config, current map[string]string) (map[string]string, error) {
	merged := make(map[string]string, len(config))
	changedEndpoint := ""
	for key, value := range config {
		shown := userInfo.ReplaceAllString(current[key], "$1:"+Masked+"@")
		if endpoint.MatchString(key) && value != Masked && value != current[key] && value != shown {
			changedEndpoint = key
		}
	}
	for key := range current {
		if _, kept := config[key]; !kept && endpoint.MatchString(key) {
			changedEndpoint = key
		}
	}
	for key, value := range config {
		if strings.Contains(value, Masked) {
			stored, ok := current[key]
			switch {
			case !ok:
				return nil, &HTTPError{Status: http.StatusBadRequest, Message: fmt.Sprintf("%s: enter a value, %q is only a placeholder", key, Masked)}
			case changedEndpoint != "":
				return nil, &HTTPError{Status: http.StatusBadRequest, Message: fmt.Sprintf("%s changed: enter %s again instead of %q", changedEndpoint, key, Masked)}
			case value == Masked || userInfo.ReplaceAllString(stored, "$1:"+Masked+"@") == value:
				value = stored
			default:
				return nil, &HTTPError{Status: http.StatusBadRequest, Message: fmt.Sprintf("%s: enter the whole value instead of %q", key, Masked)}
			}
		}
		merged[key] = value
	}
	return merged, nil
}

// Create creates a connector.
func (c *Client) Create(ctx context.Context, name string, config map[string]string) error {
	return c.do(ctx, http.MethodPost, "/connectors", map[string]any{"name": name, "config": config}, nil)
}

// SetConfig replaces a connector's config. A value still equal to Masked keeps
// the stored one, so editing a masked config does not destroy secrets.
func (c *Client) SetConfig(ctx context.Context, name string, config map[string]string) error {
	path := "/connectors/" + url.PathEscape(name) + "/config"
	var current map[string]string
	if err := c.do(ctx, http.MethodGet, path, nil, &current); err != nil {
		return err
	}
	merged, err := restoreMasked(config, current)
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodPut, path, merged, nil)
}

// Action is pause, resume, restart or delete.
func (c *Client) Action(ctx context.Context, name, action string) error {
	path := "/connectors/" + url.PathEscape(name)
	switch action {
	case "pause":
		return c.do(ctx, http.MethodPut, path+"/pause", nil, nil)
	case "resume":
		return c.do(ctx, http.MethodPut, path+"/resume", nil, nil)
	case "restart":
		return c.do(ctx, http.MethodPost, path+"/restart?includeTasks=true&onlyFailed=false", nil, nil)
	case "delete":
		return c.do(ctx, http.MethodDelete, path, nil, nil)
	}
	return &HTTPError{Status: http.StatusBadRequest, Message: "action: expected pause, resume, restart or delete"}
}

// RestartTask restarts one task.
func (c *Client) RestartTask(ctx context.Context, name string, task int) error {
	return c.do(ctx, http.MethodPost, fmt.Sprintf("/connectors/%s/tasks/%d/restart", url.PathEscape(name), task), nil, nil)
}

// Plugin is an installed connector class.
type Plugin struct {
	Class   string `json:"class"`
	Type    string `json:"type"`
	Version string `json:"version"`
}

// Plugins lists the installed connector plugins.
func (c *Client) Plugins(ctx context.Context) ([]Plugin, error) {
	var plugins []Plugin
	err := c.do(ctx, http.MethodGet, "/connector-plugins", nil, &plugins)
	return plugins, err
}
