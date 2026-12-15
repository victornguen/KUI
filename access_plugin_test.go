package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/victornguen/KUI/internal/kafka"
)

func TestAccessPluginConfig(t *testing.T) {
	_, err := newAccess(AccessConfig{Rules: []AccessRule{{Emails: []string{"a@b.c"}, Role: "none"}}}, nil, true)
	require.ErrorContains(t, err, "defaultRole none", "a none rule would read as no match and give the default")
	_, err = newAccess(AccessConfig{DefaultRole: "none"}, nil, false)
	require.Error(t, err, "none needs a login")
	_, err = newAccess(AccessConfig{Rules: []AccessRule{{Role: "admin"}}, Plugin: AccessPluginConfig{URL: "http://p"}}, nil, true)
	require.Error(t, err, "rules or plugin")
	_, err = newAccess(AccessConfig{Plugin: AccessPluginConfig{URL: "ftp://p"}}, nil, true)
	require.Error(t, err)
	_, err = newAccess(AccessConfig{Plugin: AccessPluginConfig{URL: "http://p", Recheck: time.Second}}, nil, true)
	require.Error(t, err)
	access, err := newAccess(AccessConfig{DefaultRole: "none", Plugin: AccessPluginConfig{URL: "http://p"}}, nil, true)
	require.NoError(t, err)
	assert.Equal(t, time.Minute, access.plugin.recheck)
	assert.Equal(t, RoleNone, access.defaultRole)
}

func TestAccessPluginRoles(t *testing.T) {
	answer, status := `{}`, http.StatusOK
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer token-1", r.Header.Get("Authorization"))
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, map[string]any{"clusters": []any{"dev", "prod", "stage"}}, body, "no user fields: the token is the identity")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(answer))
	}))
	defer server.Close()
	plugin, err := newAccessPlugin(AccessPluginConfig{URL: server.URL})
	require.NoError(t, err)
	ask := func() (map[string]string, error) {
		return plugin.roles(t.Context(), "token-1", []string{"dev", "prod", "stage"}, RoleNone)
	}

	answer = `{"roles": {"dev": "admin", "*": "viewer"}}`
	roles, err := ask()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"dev": "admin", "prod": "viewer", "stage": "viewer"}, roles)

	answer = `{"roles": {"dev": "Producer"}}`
	roles, err = ask()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"dev": "producer", "prod": "none", "stage": "none"}, roles, "left out: the default role")

	answer = `{"result": {"roles": {"*": "admin"}}}`
	roles, err = ask()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"dev": "admin", "prod": "admin", "stage": "admin"}, roles, "wrapped in result")

	answer = `{"ok": true}`
	_, err = ask()
	require.ErrorContains(t, err, `no "roles"`)

	answer = `{"roles": {"dev": "root"}}`
	_, err = ask()
	require.ErrorContains(t, err, "unknown role")

	answer, status = `admin-api is down`, http.StatusBadGateway
	_, err = ask()
	require.ErrorContains(t, err, "answered 502: admin-api is down")
}

func TestAccessPluginRecheck(t *testing.T) {
	answer, calls := `{"roles": {"dev": "producer"}}`, 0
	plugin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		assert.Equal(t, "Bearer access-1", r.Header.Get("Authorization"))
		if answer == "" {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(answer))
	}))
	defer plugin.Close()

	a := testAuth(OIDCConfig{KeepTokens: true})
	a.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	var err error
	a.access, err = newAccess(AccessConfig{DefaultRole: "none", Plugin: AccessPluginConfig{URL: plugin.URL}}, []string{"dev", "prod"}, true)
	require.NoError(t, err)
	handler := a.middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, _ := a.session(r)
		_, _ = w.Write([]byte(user.Roles["dev"]))
	}))
	tokens := httptest.NewRecorder()
	a.saveTokens(tokens, httptest.NewRequest(http.MethodGet, "/", nil), keptTokens{Email: "a@b.c", Token: &oauth2.Token{
		AccessToken: "access-1", Expiry: time.Now().Add(time.Hour),
	}})
	serve := func(path string, checked time.Time) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.AddCookie(&http.Cookie{Name: sessionCookie, Value: a.encode(session{
			Email: "a@b.c", Roles: map[string]string{"dev": "viewer", "prod": "none"},
			Expires: time.Now().Add(time.Hour).Unix(), Checked: checked.Unix(),
		})})
		for _, cookie := range tokens.Result().Cookies() {
			r.AddCookie(cookie)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, r)
		return recorder
	}
	sessionSet := func(recorder *httptest.ResponseRecorder) (session, bool) {
		for _, cookie := range recorder.Result().Cookies() {
			if cookie.Name == sessionCookie && cookie.MaxAge > 0 {
				var user session
				return user, a.decode(cookie.Value, &user)
			}
		}
		return session{}, false
	}

	fresh := serve("/api/v1/clusters/dev/topics", time.Now())
	assert.Equal(t, "viewer", fresh.Body.String(), "checked recently: no call")
	assert.Equal(t, 0, calls)
	assert.Equal(t, http.StatusForbidden, serve("/api/v1/clusters/prod/topics", time.Now()).Code, "none hides a cluster")

	due := serve("/api/v1/clusters/dev/topics", time.Now().Add(-2*time.Minute))
	assert.Equal(t, "producer", due.Body.String(), "the renewed roles apply to this request")
	assert.Equal(t, 1, calls)
	renewed, ok := sessionSet(due)
	require.True(t, ok)
	assert.Equal(t, map[string]string{"dev": "producer", "prod": "none"}, renewed.Roles)

	answer = ""
	assert.Equal(t, http.StatusServiceUnavailable, serve("/api/v1/clusters", time.Now().Add(-2*time.Minute)).Code, "a failing plugin denies")

	answer = `{"roles": {"*": "none"}}`
	revoked := serve("/kafka/dev", time.Now().Add(-2*time.Minute))
	assert.Equal(t, http.StatusForbidden, revoked.Code)
	for _, cookie := range revoked.Result().Cookies() {
		if cookie.Name == sessionCookie {
			assert.Negative(t, cookie.MaxAge, "the session is dropped")
		}
	}

	a.config.KeepTokens = false
	expired := serve("/api/v1/clusters", time.Now().Add(-2*time.Minute))
	assert.Equal(t, http.StatusUnauthorized, expired.Code, "no token to ask with: sign in again")
}

func TestAccessNoneHidesClustersAndAddons(t *testing.T) {
	a := testAuth(OIDCConfig{})
	var err error
	a.access, err = newAccess(AccessConfig{DefaultRole: "producer"}, []string{"dev", "prod", "new"}, true)
	require.NoError(t, err)
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r = r.WithContext(context.WithValue(r.Context(), sessionKey{}, session{Email: "a@b.c", Roles: map[string]string{"dev": "admin", "prod": "none"}}))
	assert.Equal(t, RoleNone, a.role(r, "new"), "a cluster added after login stays hidden until the next check")

	addons := []AddonConfig{{Name: "dev-only", Clusters: []string{"dev"}}, {Name: "prod-only", Clusters: []string{"prod"}}, {Name: "both", Clusters: []string{"prod", "dev"}}}
	clusters, err := kafka.New(nil, kafka.ClusterConfig{Name: "dev", Brokers: []string{"127.0.0.1:1"}}, kafka.ClusterConfig{Name: "prod", Brokers: []string{"127.0.0.1:1"}})
	require.NoError(t, err)
	defer clusters.Close()
	recorder := httptest.NewRecorder()
	(&api{auth: a, clusters: clusters, addons: addons}).listAddons(recorder, r)
	var listed struct {
		Items []AddonConfig `json:"items"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &listed))
	require.Len(t, listed.Items, 2)
	assert.Equal(t, "dev-only", listed.Items[0].Name)
	assert.Equal(t, []string{"dev"}, listed.Items[1].Clusters, "only the clusters the user may see")
}
