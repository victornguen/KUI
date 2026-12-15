package serde

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// maxPluginResponse caps what KUI reads back from a plugin per message.
const maxPluginResponse = 16 << 20

// pluginClient is shared so connections to a plugin are kept alive: a search
// decodes up to 100000 messages, one request each.
var pluginClient = &http.Client{
	Timeout:   5 * time.Second,
	Transport: &http.Transport{MaxIdleConnsPerHost: 16, IdleConnTimeout: time.Minute},
}

// httpSerde hands bytes to a service: POST {url}/decode with the raw bytes
// returns text or JSON, POST {url}/encode with the text returns the bytes.
type httpSerde struct {
	url     string
	encodes bool
}

func newHTTPSerde(raw string, encodes bool) (Serde, error) {
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, errors.New("http needs url: the plugin's address, e.g. http://localhost:9090/orders")
	}
	return httpSerde{url: strings.TrimSuffix(raw, "/"), encodes: encodes}, nil
}

func (s httpSerde) Name() string { return "plugin " + s.url }

func (s httpSerde) Decode(data []byte) ([]byte, error) {
	return s.call("/decode", "application/octet-stream", data)
}

func (s httpSerde) Encode(text []byte) ([]byte, error) {
	if !s.encodes {
		return nil, ErrNotEncodable
	}
	if text == nil {
		return nil, nil // KUI asks with nil whether the format encodes; no call for that
	}
	return s.call("/encode", "text/plain; charset=utf-8", text)
}

func (s httpSerde) call(path, contentType string, body []byte) ([]byte, error) {
	response, err := pluginClient.Post(s.url+path, contentType, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("plugin: %w", err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, maxPluginResponse+1))
	if err != nil {
		return nil, fmt.Errorf("plugin: %w", err)
	}
	if len(data) > maxPluginResponse {
		return nil, errors.New("plugin: the answer is over 16 MiB")
	}
	if response.StatusCode != http.StatusOK {
		message := strings.TrimSpace(string(data))
		if len(message) > 300 {
			message = message[:300] + "…"
		}
		return nil, fmt.Errorf("plugin: %s: %s", response.Status, message)
	}
	return data, nil
}
