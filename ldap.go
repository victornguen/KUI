package main

import (
	"crypto/tls"
	"errors"
	"fmt"
	"html/template"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/go-ldap/ldap/v3"

	"github.com/victornguen/KUI/internal/tlsconfig"
)

// LDAPConfig is a login form checked against a directory (OpenLDAP, Active
// Directory, FreeIPA, ...): KUI finds the user with a service account, reads
// their groups, then binds as the user to check the password.
type LDAPConfig struct {
	// URL is ldaps://host:636, or ldap://host:389 upgraded with StartTLS.
	URL string `yaml:"url"`
	// TLS: caFile for a private CA; enabled is ignored.
	TLS tlsconfig.Config `yaml:"tls"`
	// InsecureNoTLS sends passwords over plain ldap:// (tests only).
	InsecureNoTLS bool `yaml:"insecureNoTLS"`
	// BindDN and BindPassword: the service account that searches; anonymous when empty.
	BindDN       string `yaml:"bindDN"`
	BindPassword string `yaml:"bindPassword"`
	UserBaseDN   string `yaml:"userBaseDN"`
	// UserFilter finds the user: {username} is replaced, escaped. Default (uid={username});
	// Active Directory: (sAMAccountName={username}).
	UserFilter string `yaml:"userFilter"`
	// UsernameAttribute names the user in sessions and the audit log, as the
	// directory stores it: uid by default, sAMAccountName for AD. The DN when missing.
	UsernameAttribute string `yaml:"usernameAttribute"`
	GroupBaseDN       string `yaml:"groupBaseDN"`
	// GroupFilter finds the user's groups: {dn} and {username} are replaced, escaped.
	// Default (member={dn}); posixGroup: (memberUid={username}).
	GroupFilter        string `yaml:"groupFilter"`
	GroupNameAttribute string `yaml:"groupNameAttribute"` // cn
	EmailAttribute     string `yaml:"emailAttribute"`     // mail
	NameAttribute      string `yaml:"nameAttribute"`      // displayName, else cn
	// TrustEmail lets access rules match the email attribute. Off by default:
	// some directories let users edit their own mail. Group rules always work.
	TrustEmail bool `yaml:"trustEmail"`
	// AllowedGroups: when set, only members of these groups may log in.
	AllowedGroups []string `yaml:"allowedGroups"`
}

const (
	ldapTimeout     = 10 * time.Second
	maxUsernameSize = 256
	maxPasswordSize = 1024
	maxUserGroups   = 1000
)

// errInvalidLogin is the one answer for an unknown user, a wrong password and
// an ambiguous name, so the form does not tell which names exist.
var errInvalidLogin = errors.New("invalid username or password")

// errThrottled: the account found in the directory had too many failed logins.
var errThrottled = errors.New("too many failed logins")

type ldapLogin struct {
	config   LDAPConfig
	tls      *tls.Config
	startTLS bool
	// Failed logins cost a token; an empty bucket answers 429. Per name so one
	// account cannot be guessed fast, per address so one client cannot spray names.
	byUser, byAddress *throttle
}

type ldapUser struct {
	username, name, email string
	groups                []string
}

func newLDAP(config LDAPConfig) (*ldapLogin, error) {
	target, err := url.Parse(config.URL)
	if err != nil || target.Host == "" || (target.Scheme != "ldap" && target.Scheme != "ldaps") {
		return nil, errors.New("ldap.url must be ldaps://host[:port] or ldap://host[:port]")
	}
	if config.UserBaseDN == "" {
		return nil, errors.New("ldap.userBaseDN is required")
	}
	tlsConfig, err := tlsconfig.Load(config.TLS)
	if err != nil {
		return nil, fmt.Errorf("ldap.tls: %w", err)
	}
	tlsConfig.ServerName = target.Hostname()
	config.UserFilter = cmpOr(config.UserFilter, "(uid={username})")
	config.GroupFilter = cmpOr(config.GroupFilter, "(member={dn})")
	config.GroupNameAttribute = cmpOr(config.GroupNameAttribute, "cn")
	config.EmailAttribute = cmpOr(config.EmailAttribute, "mail")
	config.UsernameAttribute = cmpOr(config.UsernameAttribute, "uid")
	if !strings.Contains(config.UserFilter, "{username}") {
		return nil, errors.New("ldap.userFilter must contain {username}")
	}
	return &ldapLogin{
		config:    config,
		tls:       tlsConfig,
		startTLS:  target.Scheme == "ldap" && !config.InsecureNoTLS,
		byUser:    newThrottle(5, time.Minute),
		byAddress: newThrottle(30, 2*time.Second),
	}, nil
}

// authenticate finds the user as the service account, reads the groups, then
// binds as the user's DN: the DN always comes from the directory, never from
// input. admit is asked before the bind with the DN, the account's one name.
func (l *ldapLogin) authenticate(username, password string, admit func(dn string) bool) (ldapUser, error) {
	// An empty password is an unauthenticated bind, which many servers accept.
	if username == "" || password == "" || len(username) > maxUsernameSize || len(password) > maxPasswordSize {
		return ldapUser{}, errInvalidLogin
	}
	conn, err := ldap.DialURL(l.config.URL, ldap.DialWithTLSConfig(l.tls), ldap.DialWithDialer(&net.Dialer{Timeout: ldapTimeout}))
	if err != nil {
		return ldapUser{}, fmt.Errorf("connect to the directory: %w", err)
	}
	defer conn.Close()
	conn.SetTimeout(ldapTimeout)
	if l.startTLS {
		if err := conn.StartTLS(l.tls); err != nil {
			return ldapUser{}, fmt.Errorf("start TLS with the directory: %w", err)
		}
	}
	if l.config.BindDN != "" {
		if err := conn.Bind(l.config.BindDN, l.config.BindPassword); err != nil {
			return ldapUser{}, fmt.Errorf("bind as the service account: %w", err)
		}
	}

	nameAttributes := []string{"displayName", "cn"}
	if l.config.NameAttribute != "" {
		nameAttributes = []string{l.config.NameAttribute}
	}
	found, err := conn.Search(ldap.NewSearchRequest(
		l.config.UserBaseDN, ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, 2, int(ldapTimeout.Seconds()), false,
		strings.ReplaceAll(l.config.UserFilter, "{username}", ldap.EscapeFilter(username)),
		append([]string{l.config.EmailAttribute, l.config.UsernameAttribute}, nameAttributes...), nil,
	))
	// No Such Object: some servers answer it for a search that finds nothing;
	// on most it means userBaseDN does not exist, which an operator must see.
	if ldap.IsErrorWithCode(err, ldap.LDAPResultNoSuchObject) {
		slog.Warn("ldap: user search found no such object; check userBaseDN", slog.String("userBaseDN", l.config.UserBaseDN))
	}
	if ldap.IsErrorWithCode(err, ldap.LDAPResultSizeLimitExceeded) || ldap.IsErrorWithCode(err, ldap.LDAPResultNoSuchObject) ||
		(err == nil && len(found.Entries) != 1) {
		return ldapUser{}, errInvalidLogin
	}
	if err != nil {
		return ldapUser{}, fmt.Errorf("search the user: %w", err)
	}
	entry := found.Entries[0]
	if !admit(entry.DN) {
		return ldapUser{}, errThrottled
	}
	user := ldapUser{
		username: cmpOr(entry.GetAttributeValue(l.config.UsernameAttribute), entry.DN),
		email:    entry.GetAttributeValue(l.config.EmailAttribute),
	}
	user.name = user.username
	for _, attribute := range nameAttributes {
		if value := entry.GetAttributeValue(attribute); value != "" {
			user.name = value
			break
		}
	}

	if l.config.GroupBaseDN != "" {
		filter := strings.NewReplacer("{dn}", ldap.EscapeFilter(entry.DN), "{username}", ldap.EscapeFilter(username)).Replace(l.config.GroupFilter)
		groups, err := conn.Search(ldap.NewSearchRequest(
			l.config.GroupBaseDN, ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, maxUserGroups, int(ldapTimeout.Seconds()), false,
			filter, []string{l.config.GroupNameAttribute}, nil,
		))
		// No Such Object: some servers answer it for a search that finds nothing;
		// on most it means groupBaseDN does not exist, and everyone gets the default role.
		if ldap.IsErrorWithCode(err, ldap.LDAPResultNoSuchObject) {
			slog.Warn("ldap: group search found no such object; check groupBaseDN", slog.String("groupBaseDN", l.config.GroupBaseDN))
		}
		if err != nil && !ldap.IsErrorWithCode(err, ldap.LDAPResultSizeLimitExceeded) && !ldap.IsErrorWithCode(err, ldap.LDAPResultNoSuchObject) {
			return ldapUser{}, fmt.Errorf("search the groups: %w", err)
		}
		if groups != nil {
			for _, group := range groups.Entries {
				if name := group.GetAttributeValue(l.config.GroupNameAttribute); name != "" {
					user.groups = append(user.groups, name)
				}
			}
		}
	}

	if err := conn.Bind(entry.DN, password); err != nil {
		if ldap.IsErrorWithCode(err, ldap.LDAPResultInvalidCredentials) {
			return ldapUser{}, errInvalidLogin
		}
		return ldapUser{}, fmt.Errorf("bind as the user: %w", err)
	}
	return user, nil
}

// identity: the email counts for access rules only when the directory is trusted for it.
func (l *ldapLogin) identity(user ldapUser) identity {
	return identity{email: user.email, verified: l.config.TrustEmail, groups: user.groups}
}

var loginPage = template.Must(template.New("login").Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Sign in · KUI</title>
<style>
body{margin:0;min-height:100vh;display:grid;place-items:center;background:#f5f5f5;font:14px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif;color:#1f1f1f}
form{background:#fff;padding:32px;border-radius:8px;box-shadow:0 1px 3px rgba(0,0,0,.12);width:min(320px,90vw);display:grid;gap:12px}
h1{margin:0 0 8px;font-size:20px}label{display:grid;gap:4px;font-weight:500}
input{font:inherit;padding:8px 10px;border:1px solid #d9d9d9;border-radius:6px}
input:focus{outline:2px solid #1677ff;outline-offset:-1px}
button{font:inherit;padding:9px;border:0;border-radius:6px;background:#1677ff;color:#fff;font-weight:600;cursor:pointer}
p{margin:0;color:#cf1322}
</style></head><body>
<form method="post" action="/auth/login">
<h1>KUI</h1>
{{if .Error}}<p role="alert">{{.Error}}</p>{{end}}
<label>Username<input name="username" autocomplete="username" required autofocus value="{{.Username}}"></label>
<label>Password<input name="password" type="password" autocomplete="current-password" required></label>
<input type="hidden" name="rd" value="{{.Redirect}}">
<button type="submit">Sign in</button>
</form></body></html>`))

type loginForm struct{ Error, Username, Redirect string }

func (a *auth) loginForm(w http.ResponseWriter, r *http.Request) {
	a.renderLogin(w, http.StatusOK, loginForm{Redirect: safeRedirect(r.URL.Query().Get("rd"))})
}

func (a *auth) renderLogin(w http.ResponseWriter, status int, form loginForm) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = loginPage.Execute(w, form)
}

func (a *auth) loginSubmit(w http.ResponseWriter, r *http.Request) {
	if !sameOrigin(r) {
		http.Error(w, "cross-site login refused", http.StatusForbidden)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 8<<10)
	if err := r.ParseForm(); err != nil {
		http.Error(w, "invalid form", http.StatusBadRequest)
		return
	}
	username := strings.TrimSpace(r.PostForm.Get("username"))
	form := loginForm{Username: username, Redirect: safeRedirect(r.PostForm.Get("rd"))}
	// Every attempt takes its tokens first, so parallel guesses are counted too;
	// only failed logins keep them. The DN key catches every spelling of a name.
	address, _, _ := net.SplitHostPort(r.RemoteAddr)
	var spent charges
	throttled := !spent.take(a.ldap.byAddress, address) || !spent.take(a.ldap.byUser, "name:"+strings.ToLower(username))
	var user ldapUser
	var err error
	if !throttled {
		user, err = a.ldap.authenticate(username, r.PostForm.Get("password"), func(dn string) bool {
			return spent.take(a.ldap.byUser, "dn:"+strings.ToLower(dn))
		})
		if err == nil && len(a.ldap.config.AllowedGroups) > 0 && !(identity{groups: user.groups}).matches(nil, nil, a.ldap.config.AllowedGroups) {
			err = errInvalidLogin
		}
	}
	switch {
	case throttled || errors.Is(err, errThrottled):
		spent.refund()
		form.Error = "Too many failed attempts. Wait a minute and try again."
		a.renderLogin(w, http.StatusTooManyRequests, form)
		return
	case errors.Is(err, errInvalidLogin):
		form.Error = "Invalid username or password."
		a.renderLogin(w, http.StatusUnauthorized, form)
		return
	case err != nil:
		spent.refund()
		a.logger.Error("ldap login", slog.String("error", err.Error()))
		form.Error = "The directory is not reachable. Try again later."
		a.renderLogin(w, http.StatusBadGateway, form)
		return
	}
	spent.refund()
	// The directory's username, not the typed one, is the identity in sessions and the audit log.
	result := session{Email: user.username, Name: user.name}
	result.Roles = a.access.resolve(a.ldap.identity(user))
	if !anyAccess(result.Roles) {
		form.Error = "This account has no access to KUI."
		a.renderLogin(w, http.StatusForbidden, form)
		return
	}
	result.Expires = a.now().Add(a.ttl).Unix()
	a.setCookie(w, sessionCookie, a.encode(result), a.ttl)
	http.Redirect(w, r, form.Redirect, http.StatusSeeOther)
}

// sameOrigin refuses logins posted from other sites (login CSRF): SameSite
// cookies do not cover it, the attacker would log the victim into their account.
// Requests without either header (curl, old browsers) are not cross-site forms.
func sameOrigin(r *http.Request) bool {
	if site := r.Header.Get("Sec-Fetch-Site"); site != "" {
		return site == "same-origin" || site == "none"
	}
	if origin := r.Header.Get("Origin"); origin != "" {
		parsed, err := url.Parse(origin)
		return err == nil && parsed.Host == r.Host
	}
	return true
}

// throttle is a token bucket per key: capacity tokens, one back every refill.
// ponytail: in memory per replica; a shared store if replicas multiply guesses.
type throttle struct {
	mu       sync.Mutex
	capacity float64
	refill   time.Duration
	buckets  map[string]bucket
	now      func() time.Time
}

type bucket struct {
	tokens float64
	at     time.Time
}

func newThrottle(capacity int, refill time.Duration) *throttle {
	return &throttle{capacity: float64(capacity), refill: refill, buckets: map[string]bucket{}, now: time.Now}
}

func (t *throttle) current(key string) bucket {
	now := t.now()
	value, ok := t.buckets[key]
	if !ok {
		return bucket{tokens: t.capacity, at: now}
	}
	value.tokens = min(t.capacity, value.tokens+float64(now.Sub(value.at))/float64(t.refill))
	value.at = now
	return value
}

// take spends a token when there is one, in one locked step.
func (t *throttle) take(key string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.buckets) >= 10_000 {
		for name := range t.buckets {
			if t.current(name).tokens >= t.capacity {
				delete(t.buckets, name)
			}
		}
	}
	value := t.current(key)
	if value.tokens < 1 {
		return false
	}
	value.tokens--
	t.buckets[key] = value
	return true
}

func (t *throttle) refund(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	value := t.current(key)
	value.tokens = min(t.capacity, value.tokens+1)
	t.buckets[key] = value
}

// charges are the tokens one login attempt took.
type charges []struct {
	throttle *throttle
	key      string
}

func (c *charges) take(t *throttle, key string) bool {
	if !t.take(key) {
		return false
	}
	*c = append(*c, struct {
		throttle *throttle
		key      string
	}{t, key})
	return true
}

func (c charges) refund() {
	for _, charge := range c {
		charge.throttle.refund(charge.key)
	}
}
