package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// AccessPluginConfig points at a service of yours that decides the roles.
// KUI posts {"clusters"} with the user's access token in Authorization; the
// service takes the user from the token, which it must verify, and answers
// {"roles": {"<cluster>" or "*": "none|viewer|producer|admin"}}, also accepted
// wrapped as {"result": {"roles": …}}. Clusters it leaves out get
// access.defaultRole. Needs auth.oidc with keepTokens: KUI asks
// again every recheck with a renewed token, so a revoked role ends within it.
type AccessPluginConfig struct {
	URL     string        `yaml:"url"`
	Recheck time.Duration `yaml:"recheck"`
}

const maxAccessResponse = 64 << 10

type accessPlugin struct {
	url     string
	recheck time.Duration
	client  *http.Client
}

func newAccessPlugin(config AccessPluginConfig) (*accessPlugin, error) {
	parsed, err := url.Parse(config.URL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, errors.New("url must be an http or https URL")
	}
	recheck := config.Recheck
	switch {
	case recheck == 0:
		recheck = time.Minute
	case recheck < 10*time.Second:
		return nil, errors.New("recheck must be at least 10s")
	}
	return &accessPlugin{url: config.URL, recheck: recheck, client: &http.Client{Timeout: 5 * time.Second}}, nil
}

// roles asks the plugin for the user's role on every cluster. Any failure is an
// error, so callers deny access rather than guess.
func (p *accessPlugin) roles(ctx context.Context, token string, clusters []string, fallback Role) (map[string]string, error) {
	// No user fields: the token is the only identity a plugin may trust.
	body, _ := json.Marshal(map[string]any{"clusters": clusters})
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := p.client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("access plugin: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(response.Body, maxAccessResponse))
	if err != nil {
		return nil, fmt.Errorf("access plugin: %w", err)
	}
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("access plugin answered %d: %.300s", response.StatusCode, strings.TrimSpace(string(raw)))
	}
	var answer struct {
		Roles  map[string]string `json:"roles"`
		Result *struct {
			Roles map[string]string `json:"roles"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &answer); err != nil {
		return nil, fmt.Errorf("access plugin: invalid answer: %w", err)
	}
	if answer.Roles == nil && answer.Result != nil {
		answer.Roles = answer.Result.Roles
	}
	if answer.Roles == nil {
		return nil, errors.New(`access plugin: the answer has no "roles"`)
	}
	result := make(map[string]string, len(clusters))
	for _, cluster := range clusters {
		role := fallback
		name, ok := answer.Roles[cluster]
		if !ok {
			name, ok = answer.Roles["*"]
		}
		if ok {
			if role, err = parseRole(name); err != nil {
				return nil, fmt.Errorf("access plugin: cluster %s: %w", cluster, err)
			}
		}
		result[cluster] = role.String()
	}
	return result, nil
}
