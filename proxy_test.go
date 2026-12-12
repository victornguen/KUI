package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProxyAuth(t *testing.T) {
	a, err := newAuth(t.Context(), AuthConfig{Proxy: ProxyConfig{
		UserHeader: "X-Forwarded-Email", GroupsHeader: "X-Forwarded-Groups", NameHeader: "X-Forwarded-Preferred-Username",
		TrustedProxies: []string{"10.0.0.0/8", "::1"}, LogoutURL: "https://auth.example.com/logout",
	}})
	require.NoError(t, err)
	a.access, err = newAccess(AccessConfig{DefaultRole: "viewer", Rules: []AccessRule{
		{Role: "admin", Groups: []string{"kafka-admins"}},
		{Role: "producer", EmailDomains: []string{"example.com"}},
	}}, []string{"prod"}, true)
	require.NoError(t, err)
	mux := http.NewServeMux()
	a.register(mux)
	mux.HandleFunc("GET /api/v1/me", func(w http.ResponseWriter, r *http.Request) {
		user, _ := a.session(r)
		_, _ = w.Write([]byte(user.Email + "|" + user.Name + "|" + user.Roles["prod"]))
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	handler := a.middleware(mux)
	probe := httptest.NewRecorder()
	handler.ServeHTTP(probe, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	assert.Equal(t, http.StatusOK, probe.Code, "kubelet probes come without the proxy")
	request := func(from string, headers map[string]string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/me", nil)
		r.RemoteAddr = from
		for name, value := range headers {
			r.Header.Set(name, value)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, r)
		return recorder
	}

	got := request("10.1.2.3:5555", map[string]string{"X-Forwarded-Email": "alice@example.com", "X-Forwarded-Groups": "devs, kafka-admins", "X-Forwarded-Preferred-Username": "alice"})
	assert.Equal(t, "alice@example.com|alice|admin", got.Body.String())
	got = request("[::1]:5555", map[string]string{"X-Forwarded-Email": "bob@example.com"})
	assert.Equal(t, "bob@example.com|bob@example.com|producer", got.Body.String(), "email rule; name falls back to the user")
	got = request("10.1.2.3:5555", map[string]string{"X-Forwarded-Email": "svc"})
	assert.Equal(t, "svc|svc|viewer", got.Body.String())

	assert.Equal(t, http.StatusUnauthorized, request("192.168.1.9:5555", map[string]string{"X-Forwarded-Email": "alice@example.com"}).Code,
		"headers from an untrusted address are ignored")
	assert.Equal(t, http.StatusUnauthorized, request("10.1.2.3:5555", nil).Code, "no user header")

	r := httptest.NewRequest(http.MethodGet, "/api/v1/me", nil)
	r.RemoteAddr = "10.1.2.3:5555"
	r.Header.Set("X-Forwarded-Email", "mallory@example.com")
	r.Header.Add("X-Forwarded-Groups", "kafka-admins")
	r.Header.Add("X-Forwarded-Groups", "devs")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, r)
	assert.Equal(t, http.StatusUnauthorized, recorder.Code, "a header the client sent and the proxy appended to")

	login := func(headers map[string]string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, "/auth/login?rd=/clusters/prod", nil)
		r.RemoteAddr = "10.1.2.3:5555"
		for name, value := range headers {
			r.Header.Set(name, value)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, r)
		return recorder
	}
	assert.Equal(t, "/clusters/prod", login(map[string]string{"X-Forwarded-Email": "alice@example.com"}).Header().Get("Location"))
	assert.Equal(t, http.StatusUnauthorized, login(nil).Code, "no UI page to loop through")

	r = httptest.NewRequest(http.MethodGet, "/auth/logout", nil)
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, r)
	assert.Equal(t, "https://auth.example.com/logout", recorder.Header().Get("Location"))

	for name, config := range map[string]ProxyConfig{
		"no proxies": {UserHeader: "X-User"},
		"bad cidr":   {UserHeader: "X-User", TrustedProxies: []string{"proxy.local"}},
	} {
		_, err := newAuth(t.Context(), AuthConfig{Proxy: config})
		assert.Error(t, err, name)
	}
}
