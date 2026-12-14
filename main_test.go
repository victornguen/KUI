package main

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/victornguen/KUI/internal/kafka"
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
	parse := func(body string) (kafka.Message, error) {
		r := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/c/topics/t/messages", strings.NewReader(body))
		return parseProduceRequest(httptest.NewRecorder(), r, &produceRequest{})
	}
	message, err := parse(`{"key":"k","value":"{\"a\":1}","partition":2,"headers":[{"key":"h","value":"v"}]}`)
	require.NoError(t, err)
	assert.Equal(t, "k", string(message.Key))
	assert.JSONEq(t, `{"a":1}`, string(message.Value))
	assert.Equal(t, int32(2), *message.Partition)

	message, err = parse(`{"value":null}`)
	require.NoError(t, err)
	assert.Nil(t, message.Key)
	assert.Nil(t, message.Value, "null value is a tombstone")
	assert.Nil(t, message.Partition)

	for name, bad := range map[string]string{
		"unknown field":      `{"valu":"x"}`,
		"empty header key":   `{"headers":[{"key":"","value":"v"}]}`,
		"negative partition": `{"partition":-1}`,
		"fromLogin kind":     `{"headers":[{"key":"token","fromLogin":"cookie"}]}`,
		"fromLogin value":    `{"headers":[{"key":"token","fromLogin":"bearer","value":"x"}]}`,
		"too large":          `{"value":"` + strings.Repeat("x", maxBody) + `"}`,
	} {
		_, err := parse(bad)
		assert.Error(t, err, name)
	}
}

func TestWriteGate(t *testing.T) {
	clusters, err := kafka.New(nil, kafka.ClusterConfig{Name: "dev", Brokers: []string{"127.0.0.1:1"}},
		kafka.ClusterConfig{Name: "prod", Brokers: []string{"127.0.0.1:1"}, ReadOnly: true})
	require.NoError(t, err)
	defer clusters.Close()
	logs := &strings.Builder{}
	authorization := testAuth(OIDCConfig{})
	authorization.access, err = newAccess(AccessConfig{Rules: []AccessRule{{Role: "admin", Clusters: []string{"d*"}, Emails: []string{"admin@example.com"}}}},
		clusters.Names(), true)
	require.NoError(t, err)
	a := &api{clusters: clusters, auth: authorization, logger: slog.New(slog.NewJSONHandler(logs, nil))}
	handler := a.write(RoleAdmin, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })

	call := func(cluster, contentType string, user *session) int {
		r := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/"+cluster+"/topics", strings.NewReader("{}"))
		r.SetPathValue("cluster", cluster)
		r.Header.Set("Content-Type", contentType)
		if user != nil {
			user.Expires = time.Now().Add(time.Hour).Unix()
			r.AddCookie(&http.Cookie{Name: sessionCookie, Value: authorization.encode(user)})
		}
		recorder := httptest.NewRecorder()
		handler(recorder, r)
		return recorder.Code
	}
	admin := func() *session {
		return &session{Email: "admin@example.com", Roles: authorization.access.resolve(identity{email: "admin@example.com", verified: true})}
	}
	assert.Equal(t, http.StatusTeapot, call("dev", "application/json", admin()))
	assert.Equal(t, http.StatusUnsupportedMediaType, call("dev", "text/plain", admin()), "cross-site form posts are refused")
	assert.Equal(t, http.StatusForbidden, call("prod", "application/json", admin()), "readOnly caps every role")
	other := &session{Email: "x@example.com", Roles: authorization.access.resolve(identity{email: "x@example.com", verified: true})}
	assert.Equal(t, http.StatusForbidden, call("dev", "application/json", other), "default role is producer")
	assert.Equal(t, http.StatusForbidden, call("dev", "application/json", &session{Email: "old@example.com"}), "a session without roles is a viewer")
	assert.Contains(t, logs.String(), `"msg":"audit","user":"admin@example.com","method":"POST"`)
}

func TestAccess(t *testing.T) {
	_, err := newAccess(AccessConfig{Rules: []AccessRule{{Role: "admin"}}}, nil, false)
	require.Error(t, err, "rules need SSO")
	_, err = newAccess(AccessConfig{DefaultRole: "root"}, nil, false)
	require.Error(t, err)

	access, err := newAccess(AccessConfig{DefaultRole: "viewer", Rules: []AccessRule{
		{Role: "producer", Groups: []string{"devs"}},
		{Role: "admin", Clusters: []string{"dev-*"}, EmailDomains: []string{"example.com"}},
	}}, []string{"dev-1", "prod"}, true)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"dev-1": "admin", "prod": "producer"},
		access.resolve(identity{email: "a@example.com", verified: true, groups: []string{"devs"}}))
	assert.Equal(t, map[string]string{"dev-1": "producer", "prod": "producer"},
		access.resolve(identity{email: "a@example.com", verified: false, groups: []string{"devs"}}), "unverified emails do not count")
	assert.Equal(t, map[string]string{"dev-1": "viewer", "prod": "viewer"}, access.resolve(identity{}))
}

func TestTopSeries(t *testing.T) {
	all := map[string][]float64{}
	for index := range 12 {
		all["t"+strconv.Itoa(index)] = []float64{0, float64(index)}
	}
	all["idle"] = []float64{0, 0}
	top := topOf(all, "t0", byLast)
	require.Len(t, top, topSeries+1)
	assert.Equal(t, "t11", top[0].Name)
	assert.Equal(t, "t0", top[topSeries].Name)
	assert.Len(t, topOf(all, "missing", byLast), topSeries)
	assert.Equal(t, "idle", topOf(map[string][]float64{"idle": {0, 0}, "busy": {0, 1}}, "idle", byTotal)[1].Name)
	assert.Len(t, topOf(map[string][]float64{"idle": {0, 0}}, "", byTotal), 0)
	assert.Equal(t, `a\"b\\c\n`, escapeLabel("a\"b\\c\n"))
}

func TestMemoryLimit(t *testing.T) {
	dir := t.TempDir()
	write := func(content string) string {
		path := filepath.Join(dir, "memory.max")
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		return path
	}
	assert.Equal(t, int64(350), memoryLimit("", write("500\n")))
	assert.Zero(t, memoryLimit("", write("max\n")))
	assert.Zero(t, memoryLimit("256MiB", write("500\n")))
	assert.Zero(t, memoryLimit("", filepath.Join(dir, "missing")))
}

func TestLoadConfigIsStrict(t *testing.T) {
	config, err := loadConfig("config.example.yaml")
	require.NoError(t, err, "the documented example parses")
	assert.True(t, config.Clusters[1].ReadOnly)

	path := filepath.Join(t.TempDir(), "kui.yaml")
	require.NoError(t, os.WriteFile(path, []byte("clusters:\n  - name: prod\n    brokers: [b:9092]\n    readonly: true\n"), 0o600))
	_, err = loadConfig(path)
	assert.ErrorContains(t, err, "field readonly not found")
}
