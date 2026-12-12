package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jimlambrt/gldap"
	"github.com/jimlambrt/gldap/testdirectory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	people = "ou=people,dc=example,dc=org"
	groups = "ou=groups,dc=example,dc=org"
)

// ldapAuth starts an LDAPS directory with a service account, alice in
// kafka-admins and bob in no group; every password is "password".
func ldapAuth(t *testing.T, change func(*LDAPConfig)) *auth {
	t.Helper()
	directory := testdirectory.Start(t)
	users := testdirectory.NewUsers(t, []string{"kui-service", "alice", "bob"})
	users[1].Attributes = append(users[1].Attributes, gldap.NewEntryAttribute("mail", []string{"alice@example.com"}))
	directory.SetUsers(users...)
	admins := testdirectory.NewGroup(t, "kafka-admins", []string{"alice"})
	admins.Attributes = append(admins.Attributes, gldap.NewEntryAttribute("cn", []string{"kafka-admins"}))
	directory.SetGroups(admins)

	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, []byte(directory.Cert()), 0o600))
	config := LDAPConfig{
		URL:          fmt.Sprintf("ldaps://%s:%d", directory.Host(), directory.Port()),
		BindDN:       "cn=kui-service," + people,
		BindPassword: "password",
		UserBaseDN:   people,
		UserFilter:   "(cn={username})",
		// testdirectory users have a name attribute, no uid.
		UsernameAttribute: "name",
		GroupBaseDN:       groups,
	}
	config.TLS.CAFile = ca
	if change != nil {
		change(&config)
	}
	result, err := newAuth(t.Context(), AuthConfig{LDAP: config, SessionSecret: strings.Repeat("s", 32)})
	require.NoError(t, err)
	result.access, err = newAccess(AccessConfig{DefaultRole: "viewer", Rules: []AccessRule{
		{Role: "admin", Groups: []string{"kafka-admins"}},
		{Role: "producer", Emails: []string{"alice@example.com"}, Clusters: []string{"dev"}},
	}}, []string{"prod", "dev"}, true)
	require.NoError(t, err)
	return result
}

func postLogin(a *auth, form url.Values, headers map[string]string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	a.register(mux)
	r := httptest.NewRequest(http.MethodPost, "/auth/login", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	for name, value := range headers {
		r.Header.Set(name, value)
	}
	recorder := httptest.NewRecorder()
	a.middleware(mux).ServeHTTP(recorder, r)
	return recorder
}

func sessionOf(t *testing.T, a *auth, recorder *httptest.ResponseRecorder) session {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	for _, cookie := range recorder.Result().Cookies() {
		r.AddCookie(cookie)
	}
	user, ok := a.session(r)
	require.True(t, ok, "no session cookie")
	return user
}

func TestLDAPLogin(t *testing.T) {
	a := ldapAuth(t, nil)

	recorder := postLogin(a, url.Values{"username": {"alice"}, "password": {"password"}, "rd": {"/clusters/prod"}}, nil)
	require.Equal(t, http.StatusSeeOther, recorder.Code, recorder.Body.String())
	assert.Equal(t, "/clusters/prod", recorder.Header().Get("Location"))
	assert.True(t, recorder.Result().Cookies()[0].Secure, "LDAP cookies are Secure unless insecureCookies")
	alice := sessionOf(t, a, recorder)
	assert.Equal(t, "alice", alice.Email, "the directory's username is the identity")
	assert.Equal(t, "alice", alice.Name)
	assert.Equal(t, map[string]string{"prod": "admin", "dev": "admin"}, alice.Roles, "group rule")

	bob := sessionOf(t, a, postLogin(a, url.Values{"username": {"bob"}, "password": {"password"}, "rd": {"//evil.example"}}, nil))
	assert.Equal(t, map[string]string{"prod": "viewer", "dev": "viewer"}, bob.Roles)

	for name, form := range map[string]url.Values{
		"wrong password":  {"username": {"bob"}, "password": {"nope"}},
		"unknown user":    {"username": {"carol"}, "password": {"password"}},
		"empty password":  {"username": {"bob"}, "password": {""}},
		"wildcard name":   {"username": {"*"}, "password": {"password"}},
		"filter injected": {"username": {"x)(cn=alice"}, "password": {"password"}},
	} {
		recorder := postLogin(a, form, nil)
		assert.Equal(t, http.StatusUnauthorized, recorder.Code, name)
		assert.Contains(t, recorder.Body.String(), "Invalid username or password.", name)
		assert.Empty(t, recorder.Result().Cookies(), name)
	}
}

func TestLDAPLoginRedirectStaysLocal(t *testing.T) {
	a := ldapAuth(t, nil)
	recorder := postLogin(a, url.Values{"username": {"bob"}, "password": {"password"}, "rd": {"https://evil.example/"}}, nil)
	assert.Equal(t, "/", recorder.Header().Get("Location"))
}

func TestLDAPTrustEmailAndAllowedGroups(t *testing.T) {
	trusted := ldapAuth(t, func(config *LDAPConfig) { config.TrustEmail = true })
	alice := sessionOf(t, trusted, postLogin(trusted, url.Values{"username": {"alice"}, "password": {"password"}}, nil))
	assert.Equal(t, "admin", alice.Roles["dev"], "highest role wins")

	only := ldapAuth(t, func(config *LDAPConfig) { config.AllowedGroups = []string{"kafka-admins"} })
	assert.Equal(t, http.StatusSeeOther, postLogin(only, url.Values{"username": {"alice"}, "password": {"password"}}, nil).Code)
	assert.Equal(t, http.StatusUnauthorized, postLogin(only, url.Values{"username": {"bob"}, "password": {"password"}}, nil).Code)
}

func TestLDAPLoginRefusesCrossSite(t *testing.T) {
	a := ldapAuth(t, nil)
	form := url.Values{"username": {"bob"}, "password": {"password"}}
	assert.Equal(t, http.StatusForbidden, postLogin(a, form, map[string]string{"Sec-Fetch-Site": "cross-site"}).Code)
	assert.Equal(t, http.StatusForbidden, postLogin(a, form, map[string]string{"Origin": "https://evil.example"}).Code)
	assert.Equal(t, http.StatusSeeOther, postLogin(a, form, map[string]string{"Origin": "http://example.com"}).Code, "httptest host")
}

func TestLDAPThrottle(t *testing.T) {
	a := ldapAuth(t, nil)
	wrong := url.Values{"username": {"bob"}, "password": {"nope"}}
	for range 5 {
		assert.Equal(t, http.StatusUnauthorized, postLogin(a, wrong, nil).Code)
	}
	assert.Equal(t, http.StatusTooManyRequests, postLogin(a, url.Values{"username": {"Bob"}, "password": {"password"}}, nil).Code,
		"the name is throttled whatever its case, even with the right password")
	assert.Equal(t, http.StatusSeeOther, postLogin(a, url.Values{"username": {"alice"}, "password": {"password"}}, nil).Code,
		"other names still log in")

	assert.Equal(t, http.StatusTooManyRequests, postLogin(a, url.Values{"username": {"bo"}, "password": {"password"}}, nil).Code,
		"another name that finds the same entry is throttled through its DN (testdirectory matches substrings)")

	now := time.Now()
	a.ldap.byUser.now = func() time.Time { return now.Add(time.Minute) }
	assert.Equal(t, http.StatusSeeOther, postLogin(a, url.Values{"username": {"bob"}, "password": {"password"}}, nil).Code,
		"a token comes back after a minute")
}

func TestLDAPIdentityFallsBackToDN(t *testing.T) {
	a := ldapAuth(t, func(config *LDAPConfig) { config.UsernameAttribute = "uid" })
	bob := sessionOf(t, a, postLogin(a, url.Values{"username": {"bob"}, "password": {"password"}}, nil))
	assert.Equal(t, "cn=bob,"+people, bob.Email)
}

func TestThrottleCountsParallelAttempts(t *testing.T) {
	limit := newThrottle(5, time.Hour)
	taken := make(chan bool, 20)
	for range 20 {
		go func() { taken <- limit.take("bob") }()
	}
	allowed := 0
	for range 20 {
		if <-taken {
			allowed++
		}
	}
	assert.Equal(t, 5, allowed)
	limit.refund("bob")
	assert.True(t, limit.take("bob"), "a refund gives a token back")
}

func TestLDAPUnreachable(t *testing.T) {
	a := ldapAuth(t, func(config *LDAPConfig) { config.URL = "ldaps://127.0.0.1:1" })
	recorder := postLogin(a, url.Values{"username": {"bob"}, "password": {"password"}}, nil)
	assert.Equal(t, http.StatusBadGateway, recorder.Code)
	assert.NotContains(t, recorder.Body.String(), "127.0.0.1", "details stay in the log")
}

func TestLDAPConfig(t *testing.T) {
	secret := strings.Repeat("s", 32)
	for name, config := range map[string]AuthConfig{
		"both":        {LDAP: LDAPConfig{URL: "ldaps://x", UserBaseDN: "dc=x"}, OIDC: OIDCConfig{IssuerURL: "https://x"}, SessionSecret: secret},
		"short":       {LDAP: LDAPConfig{URL: "ldaps://x", UserBaseDN: "dc=x"}, SessionSecret: "short"},
		"scheme":      {LDAP: LDAPConfig{URL: "http://x", UserBaseDN: "dc=x"}, SessionSecret: secret},
		"no base":     {LDAP: LDAPConfig{URL: "ldaps://x"}, SessionSecret: secret},
		"no username": {LDAP: LDAPConfig{URL: "ldaps://x", UserBaseDN: "dc=x", UserFilter: "(uid=bob)"}, SessionSecret: secret},
	} {
		_, err := newAuth(t.Context(), config)
		assert.Error(t, err, name)
	}

	a, err := newAuth(t.Context(), AuthConfig{LDAP: LDAPConfig{URL: "ldap://x", UserBaseDN: "dc=x"}, SessionSecret: secret})
	require.NoError(t, err)
	assert.True(t, a.ldap.startTLS, "ldap:// is upgraded with StartTLS")
	mux := http.NewServeMux()
	a.register(mux)
	handler := a.middleware(mux)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))
	assert.Equal(t, http.StatusFound, recorder.Code, "/ is not public without OIDC")
	assert.Equal(t, "/auth/login?rd=%2F", recorder.Header().Get("Location"))

	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/auth/login?rd=/topics", nil))
	assert.Equal(t, http.StatusOK, recorder.Code)
	assert.Contains(t, recorder.Body.String(), `name="rd" value="/topics"`)

	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/auth/logout", nil))
	assert.Equal(t, "/auth/login", recorder.Header().Get("Location"))
}

// TestOpenLDAP runs against a real OpenLDAP, when KUI_TEST_OPENLDAP_CA names its CA:
//
//	docker run -d --name kui-openldap --hostname localhost -p 10389:389 -p 10637:636 \
//	  -e LDAP_DOMAIN=example.org -e LDAP_ADMIN_PASSWORD=admin -e LDAP_TLS_VERIFY_CLIENT=never osixia/openldap:1.5.0
//	docker exec kui-openldap cat /container/service/:ssl-tools/assets/default-ca/default-ca.pem > ca.pem
//
// with people alice (alice-pass, in cn=kafka-admins), bob (bob-pass) and a
// user whose uid is literally "b*" (star-pass) under ou=people,dc=example,dc=org.
func TestOpenLDAP(t *testing.T) {
	ca := os.Getenv("KUI_TEST_OPENLDAP_CA")
	if ca == "" {
		t.Skip("KUI_TEST_OPENLDAP_CA is not set")
	}
	for _, address := range []string{"ldap://localhost:10389", "ldaps://localhost:10637"} {
		t.Run(address, func(t *testing.T) {
			config := LDAPConfig{
				URL: address, BindDN: "cn=admin,dc=example,dc=org", BindPassword: "admin",
				UserBaseDN: "ou=people,dc=example,dc=org", GroupBaseDN: "ou=groups,dc=example,dc=org",
			}
			config.TLS.CAFile = ca
			a, err := newAuth(t.Context(), AuthConfig{LDAP: config, SessionSecret: strings.Repeat("s", 32)})
			require.NoError(t, err)
			a.access, err = newAccess(AccessConfig{DefaultRole: "viewer", Rules: []AccessRule{{Role: "admin", Groups: []string{"kafka-admins"}}}},
				[]string{"prod"}, true)
			require.NoError(t, err)
			login := func(username, password string) *httptest.ResponseRecorder {
				return postLogin(a, url.Values{"username": {username}, "password": {password}}, nil)
			}

			alice := sessionOf(t, a, login("alice", "alice-pass"))
			assert.Equal(t, session{Email: "alice", Name: "Alice Admin", Roles: map[string]string{"prod": "admin"}, Expires: alice.Expires}, alice)
			bob := sessionOf(t, a, login("BOB", "bob-pass"))
			assert.Equal(t, "bob", bob.Email, "the directory's spelling")
			assert.Equal(t, "Bob Builder", bob.Name, "cn without displayName")
			assert.Equal(t, "viewer", bob.Roles["prod"])
			star := sessionOf(t, a, login("b*", "star-pass"))
			assert.Equal(t, "b*", star.Email, "a literal star, escaped in the filter")

			for name, credentials := range map[string][2]string{
				"wrong password": {"alice", "nope"},
				"wildcard":       {"*", "bob-pass"},
				"prefix":         {"b*", "bob-pass"},
				"injection":      {"alice)(uid=*", "alice-pass"},
				"empty password": {"alice", ""},
			} {
				assert.Equal(t, http.StatusUnauthorized, login(credentials[0], credentials[1]).Code, name)
			}

			a.ldap.config.UserBaseDN = "ou=nobody,dc=example,dc=org"
			assert.Equal(t, http.StatusUnauthorized, login("alice", "alice-pass").Code, "a missing base DN is logged, not shown")
		})
	}
}
