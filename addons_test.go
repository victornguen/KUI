package main

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/victornguen/KUI/internal/kafka"
)

func TestAddons(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "index.html"), []byte("<h1>chat</h1>"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "app.js"), []byte("1"), 0o600))
	secret := filepath.Join(filepath.Dir(dir), "secret.txt")
	require.NoError(t, os.WriteFile(secret, []byte("top-secret"), 0o600))
	defer os.Remove(secret)

	addons := []AddonConfig{{Name: "chat", Title: "Chat", Dir: dir, Clusters: []string{"dev"}, Settings: map[string]any{"topic": "t"}}}
	require.NoError(t, checkAddons(addons, []string{"dev"}))
	for _, broken := range []AddonConfig{
		{Name: "Chat", Title: "x", Dir: dir},
		{Name: "../x", Title: "x", Dir: dir},
		{Name: "chat", Dir: dir},
		{Name: "chat", Title: "x", Dir: t.TempDir()},
		{Name: "chat", Title: "x", Dir: dir, Clusters: []string{"prod"}},
	} {
		assert.Error(t, checkAddons([]AddonConfig{broken}, []string{"dev"}), broken)
	}
	assert.ErrorContains(t, checkAddons(append(addons, addons...), []string{"dev"}), "twice")

	mux := http.NewServeMux()
	clusters, err := kafka.New(nil, kafka.ClusterConfig{Name: "dev", Brokers: []string{"127.0.0.1:1"}})
	require.NoError(t, err)
	defer clusters.Close()
	(&api{auth: &auth{access: &access{defaultRole: RoleViewer}}, clusters: clusters, addons: addons, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}).register(mux)
	registerAddons(mux, addons)
	get := func(path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		(&auth{}).middleware(mux).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}

	page := get("/addons/chat/")
	assert.Equal(t, http.StatusOK, page.Code)
	assert.Equal(t, "<h1>chat</h1>", page.Body.String())
	assert.Equal(t, "SAMEORIGIN", page.Header().Get("X-Frame-Options"), "KUI may frame addons")
	assert.Contains(t, page.Header().Get("Content-Security-Policy"), "frame-ancestors 'self';")
	assert.Contains(t, page.Header().Get("Content-Security-Policy"), "script-src 'self';")
	assert.Equal(t, http.StatusOK, get("/addons/chat/app.js").Code)
	assert.Equal(t, "DENY", get("/api/v1/me").Header().Get("X-Frame-Options"), "KUI itself is never framed")
	for _, path := range []string{"/addons/chat/../secret.txt", "/addons/chat/%2e%2e/secret.txt", "/addons/chat/..%2fsecret.txt"} {
		assert.NotContains(t, get(path).Body.String(), "top-secret", path)
	}

	var listed struct {
		Items []map[string]any `json:"items"`
	}
	require.NoError(t, json.Unmarshal(get("/api/v1/addons").Body.Bytes(), &listed))
	assert.Equal(t, []map[string]any{{"name": "chat", "title": "Chat", "clusters": []any{"dev"}, "settings": map[string]any{"topic": "t"}}}, listed.Items,
		"the directory stays on the server")
}

func TestLoadConfigAddons(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "kui.yaml")
	require.NoError(t, os.WriteFile(path, []byte("clusters: [{name: dev, brokers: [x:9092]}]\naddons:\n  - {name: chat, title: Chat, dir: addons/chat, settings: {topic: t}}\n"), 0o600))
	config, err := loadConfig(path)
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(dir, "addons/chat"), config.Addons[0].Dir, "relative to the config file")
	assert.Equal(t, []string{}, config.Addons[0].Clusters)
}

func TestLoginTokens(t *testing.T) {
	refreshes := 0
	idp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, r.ParseForm())
		if r.PostForm.Get("refresh_token") != "refresh-1" {
			http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)
			return
		}
		refreshes++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"access-2","token_type":"Bearer","expires_in":300}`))
	}))
	defer idp.Close()

	a := testAuth(OIDCConfig{KeepTokens: true})
	a.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	a.oauth = oauth2.Config{ClientID: "kui", Endpoint: oauth2.Endpoint{TokenURL: idp.URL, AuthStyle: oauth2.AuthStyleInParams}}
	sessionFor := func(email string) *http.Cookie {
		return &http.Cookie{Name: sessionCookie, Value: a.encode(session{Email: email, Expires: time.Now().Add(time.Hour).Unix()})}
	}
	// request carries the session and the cookies an earlier response set.
	request := func(email string, earlier *httptest.ResponseRecorder) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/", nil)
		r.AddCookie(sessionFor(email))
		for _, cookie := range earlier.Result().Cookies() {
			if cookie.MaxAge >= 0 {
				r.AddCookie(cookie)
			}
		}
		return r
	}

	saved := httptest.NewRecorder()
	big := strings.Repeat("x", 5000) // a token larger than one cookie
	a.saveTokens(saved, request("a@b.c", httptest.NewRecorder()), keptTokens{Email: "a@b.c", Token: &oauth2.Token{
		AccessToken: big, RefreshToken: "refresh-1", Expiry: time.Now().Add(time.Minute),
	}})
	assert.Len(t, saved.Result().Cookies(), 2, "split under the cookie size limit")
	for _, cookie := range saved.Result().Cookies() {
		assert.True(t, cookie.HttpOnly)
		assert.NotContains(t, cookie.Value, "refresh-1", "encrypted")
	}
	token, err := a.loginToken(httptest.NewRecorder(), request("a@b.c", saved))
	require.NoError(t, err)
	assert.Equal(t, big, token)
	_, err = a.loginToken(httptest.NewRecorder(), request("eve@b.c", saved))
	require.ErrorIs(t, err, errNoLoginToken, "tokens belong to the user who signed in")

	expired := httptest.NewRecorder()
	a.saveTokens(expired, request("a@b.c", saved), keptTokens{Email: "a@b.c", Token: &oauth2.Token{
		AccessToken: "access-1", RefreshToken: "refresh-1", Expiry: time.Now().Add(-time.Minute),
	}})
	assert.Len(t, expired.Result().Cookies(), 2, "the second part is deleted")
	renewed := httptest.NewRecorder()
	token, err = a.loginToken(renewed, request("a@b.c", expired))
	require.NoError(t, err)
	assert.Equal(t, "access-2", token)
	assert.Equal(t, 1, refreshes)
	token, err = a.loginToken(httptest.NewRecorder(), request("a@b.c", renewed))
	require.NoError(t, err)
	assert.Equal(t, "access-2", token, "the renewed token is kept")
	assert.Equal(t, 1, refreshes)

	stale := httptest.NewRecorder()
	a.saveTokens(stale, request("a@b.c", saved), keptTokens{Email: "a@b.c", Token: &oauth2.Token{
		AccessToken: "access-1", RefreshToken: "revoked", Expiry: time.Now().Add(-time.Minute),
	}})
	_, err = a.loginToken(httptest.NewRecorder(), request("a@b.c", stale))
	require.ErrorIs(t, err, errLoginTokenExpired)

	a.config.KeepTokens = false
	_, err = a.loginToken(httptest.NewRecorder(), request("a@b.c", saved))
	require.ErrorIs(t, err, errNoLoginToken)
}

func TestFromLoginOnlyIntoMaskedHeaders(t *testing.T) {
	masker, err := kafka.NewMasker(kafka.MaskingConfig{})
	require.NoError(t, err)
	clusters, err := kafka.New(masker, kafka.ClusterConfig{Name: "dev", Brokers: []string{"127.0.0.1:1"}})
	require.NoError(t, err)
	defer clusters.Close()
	a := &api{clusters: clusters, auth: testAuth(OIDCConfig{}), logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	produce := func(key string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"value":"v","headers":[{"key":"`+key+`","fromLogin":"bearer"}]}`))
		r.SetPathValue("cluster", "dev")
		r.SetPathValue("topic", "t")
		recorder := httptest.NewRecorder()
		a.produceMessage(recorder, r)
		return recorder
	}
	refused := produce("x-user")
	assert.Equal(t, http.StatusBadRequest, refused.Code)
	assert.Contains(t, refused.Body.String(), "masking.headers")
	kept := produce("Authorization")
	assert.Equal(t, http.StatusBadRequest, kept.Code)
	assert.Contains(t, kept.Body.String(), "keeps no login token", "a masked header gets as far as the token")
}
