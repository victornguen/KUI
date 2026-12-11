package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testAuth(config OIDCConfig) *auth {
	config.GroupsClaim = "groups"
	config.RedirectURL = "https://kui.example.com/auth/callback"
	return &auth{
		config:   config,
		secret:   []byte(strings.Repeat("s", 32)),
		ttl:      time.Hour,
		now:      time.Now,
		verifier: &oidc.IDTokenVerifier{},
	}
}

func TestSessionCookie(t *testing.T) {
	a := testAuth(OIDCConfig{})
	request := func(value string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.AddCookie(&http.Cookie{Name: sessionCookie, Value: value})
		return r
	}
	valid := a.encode(session{Email: "a@b.c", Expires: time.Now().Add(time.Minute).Unix()})

	got, ok := a.session(request(valid))
	assert.True(t, ok)
	assert.Equal(t, "a@b.c", got.Email)

	body, signature, _ := strings.Cut(valid, ".")
	forged := a.encode(session{Email: "evil@b.c", Expires: time.Now().Add(time.Minute).Unix()})
	forgedBody, _, _ := strings.Cut(forged, ".")
	_, ok = a.session(request(forgedBody + "." + signature))
	assert.False(t, ok, "body swapped under another signature")
	_, ok = a.session(request(body))
	assert.False(t, ok, "missing signature")
	_, ok = a.session(request(a.encode(session{Email: "a@b.c", Expires: time.Now().Add(-time.Second).Unix()})))
	assert.False(t, ok, "expired")
	recorder := httptest.NewRecorder()
	a.setCookie(recorder, sessionCookie, "", -time.Second)
	assert.Contains(t, recorder.Header().Get("Set-Cookie"), "Max-Age=0", "logout deletes the cookie")

	other := testAuth(OIDCConfig{})
	other.secret = []byte(strings.Repeat("x", 32))
	_, ok = other.session(request(valid))
	assert.False(t, ok, "other secret")
}

func TestSafeRedirect(t *testing.T) {
	for target, want := range map[string]string{
		"/kafka/local/orders?view=1": "/kafka/local/orders?view=1",
		"":                           "/",
		"https://evil.com":           "/",
		"//evil.com":                 "/",
		"/\\evil.com":                "/",
		"/x\r\nSet-Cookie: a=b":      "/",
		"/\t/evil.com":               "/",
		"/\x7f/evil.com":             "/",
	} {
		assert.Equal(t, want, safeRedirect(target), target)
	}
}

func TestAuthorize(t *testing.T) {
	claims := func(email string, verified bool, groups ...any) map[string]any {
		return map[string]any{"email": email, "email_verified": verified, "groups": groups}
	}
	open := testAuth(OIDCConfig{})
	_, ok := open.authorize(claims("anyone@x.io", false))
	assert.True(t, ok, "no allow-lists: any authenticated user")

	restricted := testAuth(OIDCConfig{AllowedEmails: []string{"Boss@Corp.io"}, AllowedEmailDomains: []string{"@team.io"}, AllowedGroups: []string{"kafka-admins"}})
	for name, tc := range map[string]struct {
		claims map[string]any
		want   bool
	}{
		"listed email":            {claims("boss@corp.io", true), true},
		"domain":                  {claims("dev@team.io", true), true},
		"subdomain is not domain": {claims("dev@evil.team.io", true), false},
		"unverified email":        {claims("dev@team.io", false), false},
		"group":                   {claims("x@other.io", false, "kafka-admins"), true},
		"other group":             {claims("x@other.io", true, "users"), false},
	} {
		_, ok := restricted.authorize(tc.claims)
		assert.Equal(t, tc.want, ok, name)
	}

	skip := testAuth(OIDCConfig{AllowedEmailDomains: []string{"team.io"}, InsecureSkipEmailVerified: true})
	_, ok = skip.authorize(map[string]any{"email": "dev@team.io"})
	assert.True(t, ok)
}

func TestMiddleware(t *testing.T) {
	a := testAuth(OIDCConfig{})
	handler := a.middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) }))
	serve := func(path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}
	assert.Equal(t, http.StatusUnauthorized, serve("/api/v1/clusters").Code)
	page := serve("/kafka/local?q=a")
	assert.Equal(t, http.StatusFound, page.Code)
	assert.Equal(t, "/auth/login?rd=%2Fkafka%2Flocal%3Fq%3Da", page.Header().Get("Location"))
	assert.Equal(t, http.StatusTeapot, serve("/healthz").Code)
	assert.Equal(t, http.StatusTeapot, serve("/auth/callback").Code)

	disabled := (&auth{}).middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) }))
	recorder := httptest.NewRecorder()
	disabled.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/clusters", nil))
	assert.Equal(t, http.StatusTeapot, recorder.Code)
}

func TestParseMessagesQuery(t *testing.T) {
	parse := func(query string) error {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/clusters/c/topics/t/messages?"+query, nil)
		r.SetPathValue("topic", "t")
		_, err := parseMessagesQuery(r)
		return err
	}
	require.NoError(t, parse(""))
	require.NoError(t, parse("from=offset&partition=0&offset=5&q=header.a%3Db"))
	require.NoError(t, parse("from=timestamp&timestamp=2026-01-01T00:00:00Z"))
	for _, bad := range []string{"from=offset", "from=timestamp&timestamp=x", "from=middle", "limit=0", "limit=501", "scan=0", "partition=-2", "q=%22open"} {
		assert.Error(t, parse(bad), bad)
	}
}

func TestLoadConfigExpandsEnvInValuesOnly(t *testing.T) {
	path := t.TempDir() + "/config.yaml"
	require.NoError(t, os.WriteFile(path, []byte("clusters:\n  - name: a\n    brokers: [b:9092]\n    sasl:\n      mechanism: PLAIN\n      password: ${KUI_TEST_PASSWORD}\nauth:\n  sessionTTL: 1h\n"), 0o600))
	t.Setenv("KUI_TEST_PASSWORD", "p: {x}\n- \"y\"")
	t.Setenv("KUI_BROKERS", "")

	config, err := loadConfig(path)
	require.NoError(t, err)
	assert.Equal(t, "p: {x}\n- \"y\"", config.Clusters[0].SASL.Password)
	assert.Equal(t, time.Hour, config.Auth.SessionTTL)
}

func TestParseProduceRequest(t *testing.T) {
	parse := func(contentType, body string) ([]byte, []byte, error) {
		r := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/c/topics/t/messages", strings.NewReader(body))
		r.Header.Set("Content-Type", contentType)
		key, value, _, err := parseProduceRequest(httptest.NewRecorder(), r)
		return key, value, err
	}
	key, value, err := parse("application/json; charset=utf-8", `{"key":"k","value":"{\"a\":1}","headers":[{"key":"h","value":"v"}]}`)
	require.NoError(t, err)
	assert.Equal(t, "k", string(key))
	assert.JSONEq(t, `{"a":1}`, string(value))

	key, value, err = parse("application/json", `{"value":null}`)
	require.NoError(t, err)
	assert.Nil(t, key)
	assert.Nil(t, value, "null value is a tombstone")

	for name, bad := range map[string][2]string{
		"form content type": {"application/x-www-form-urlencoded", `{"value":"x"}`},
		"text content type": {"text/plain", `{"value":"x"}`},
		"unknown field":     {"application/json", `{"valu":"x"}`},
		"empty header key":  {"application/json", `{"headers":[{"key":"","value":"v"}]}`},
		"too large":         {"application/json", `{"value":"` + strings.Repeat("x", maxProduceBody) + `"}`},
	} {
		_, _, err := parse(bad[0], bad[1])
		assert.Error(t, err, name)
	}
}
