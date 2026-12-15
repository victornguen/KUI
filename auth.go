package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

// AuthConfig enables a login: OIDC single sign-on, an LDAP login form, or
// headers from a trusted reverse proxy. Without one the UI is open.
type AuthConfig struct {
	OIDC  OIDCConfig  `yaml:"oidc"`
	LDAP  LDAPConfig  `yaml:"ldap"`
	Proxy ProxyConfig `yaml:"proxy"`
	// SessionSecret signs cookies; at least 32 characters, same on every replica.
	SessionSecret string        `yaml:"sessionSecret"`
	SessionTTL    time.Duration `yaml:"sessionTTL"`
	// InsecureCookies drops the Secure flag of LDAP session cookies, for KUI
	// served over plain http on another host than localhost. OIDC follows redirectURL.
	InsecureCookies bool `yaml:"insecureCookies"`
}

// OIDCConfig is an OpenID Connect client (Keycloak, Okta, Auth0, Google, Entra ID, Dex, ...).
type OIDCConfig struct {
	IssuerURL    string   `yaml:"issuerURL"`
	ClientID     string   `yaml:"clientID"`
	ClientSecret string   `yaml:"clientSecret"`
	RedirectURL  string   `yaml:"redirectURL"`
	Scopes       []string `yaml:"scopes"`
	// A user is let in when no allow-list is set, or when any allow-list matches.
	AllowedEmails       []string `yaml:"allowedEmails"`
	AllowedEmailDomains []string `yaml:"allowedEmailDomains"`
	AllowedGroups       []string `yaml:"allowedGroups"`
	GroupsClaim         string   `yaml:"groupsClaim"`
	// InsecureSkipEmailVerified trusts emails the IdP does not mark as verified
	// (Entra ID does not send email_verified).
	InsecureSkipEmailVerified bool `yaml:"insecureSkipEmailVerified"`
	// KeepTokens keeps the user's access and refresh tokens in an encrypted
	// cookie, so addons can produce messages carrying the user's own token.
	KeepTokens bool `yaml:"keepTokens"`
}

const (
	sessionCookie = "kui_session"
	loginCookie   = "kui_login"
	loginTTL      = 10 * time.Minute
)

type auth struct {
	config OIDCConfig
	ldap   *ldapLogin
	proxy  *proxyAuth
	// callbackPath is the OIDC redirect path, public like /auth/.
	callbackPath string
	logger       *slog.Logger
	oauth        oauth2.Config
	verifier     *oidc.IDTokenVerifier
	logoutURL    string
	secret       []byte
	ttl          time.Duration
	secure       bool
	now          func() time.Time
	access       *access
}

// session is the signed content of the session cookie.
type session struct {
	Email   string            `json:"email,omitempty"`
	Name    string            `json:"name,omitempty"`
	Roles   map[string]string `json:"roles,omitempty"`
	Expires int64             `json:"exp"`
	// Checked is when access.plugin last gave the roles.
	Checked int64 `json:"chk,omitempty"`
}

// sessionKey carries a session renewed during the request, ahead of its cookie.
type sessionKey struct{}

// loginState is the signed content of the cookie that lives during a login.
type loginState struct {
	State    string `json:"state"`
	Nonce    string `json:"nonce"`
	Verifier string `json:"verifier"`
	Redirect string `json:"rd"`
	Expires  int64  `json:"exp"`
}

func newAuth(ctx context.Context, config AuthConfig) (*auth, error) {
	result := &auth{config: config.OIDC, secret: []byte(config.SessionSecret), ttl: config.SessionTTL, now: time.Now, logger: slog.Default()}
	useOIDC, useLDAP, useProxy := config.OIDC.IssuerURL != "", config.LDAP.URL != "", config.Proxy.UserHeader != ""
	switch {
	case !useOIDC && !useLDAP && !useProxy:
		return result, nil
	case (useOIDC && useLDAP) || (useOIDC && useProxy) || (useLDAP && useProxy):
		return nil, errors.New("set one of auth.oidc, auth.ldap and auth.proxy")
	case useProxy:
		var err error
		result.proxy, err = newProxy(config.Proxy)
		return result, err
	case len(config.SessionSecret) < 32:
		return nil, errors.New("sessionSecret must be at least 32 characters")
	}
	if result.ttl <= 0 {
		result.ttl = 12 * time.Hour
	}
	if useLDAP {
		var err error
		if result.ldap, err = newLDAP(config.LDAP); err != nil {
			return nil, err
		}
		result.secure = !config.InsecureCookies
		return result, nil
	}
	switch {
	case config.OIDC.ClientID == "":
		return nil, errors.New("oidc.clientID is required")
	case config.OIDC.RedirectURL == "":
		return nil, errors.New("oidc.redirectURL is required")
	}
	redirect, err := url.Parse(config.OIDC.RedirectURL)
	if err != nil || redirect.Host == "" {
		return nil, errors.New("oidc.redirectURL must be an absolute URL")
	}
	result.secure = redirect.Scheme == "https"
	result.callbackPath = cmpOr(redirect.Path, "/")
	if result.config.GroupsClaim == "" {
		result.config.GroupsClaim = "groups"
	}
	scopes := config.OIDC.Scopes
	if len(scopes) == 0 {
		scopes = []string{oidc.ScopeOpenID, "email", "profile"}
	}
	provider, err := oidc.NewProvider(ctx, config.OIDC.IssuerURL)
	if err != nil {
		return nil, fmt.Errorf("discover %s: %w", config.OIDC.IssuerURL, err)
	}
	var discovery struct {
		EndSession string `json:"end_session_endpoint"`
	}
	_ = provider.Claims(&discovery)
	result.logoutURL = discovery.EndSession
	result.verifier = provider.Verifier(&oidc.Config{ClientID: config.OIDC.ClientID})
	result.oauth = oauth2.Config{
		ClientID:     config.OIDC.ClientID,
		ClientSecret: config.OIDC.ClientSecret,
		RedirectURL:  config.OIDC.RedirectURL,
		Endpoint:     provider.Endpoint(),
		Scopes:       scopes,
	}
	return result, nil
}

func (a *auth) enabled() bool { return a.verifier != nil || a.ldap != nil || a.proxy != nil }

func (a *auth) register(mux *http.ServeMux) {
	switch {
	case a.ldap != nil:
		mux.HandleFunc("GET /auth/login", a.loginForm)
		mux.HandleFunc("POST /auth/login", a.loginSubmit)
	case a.verifier != nil:
		mux.HandleFunc("GET /auth/login", a.login)
		mux.HandleFunc("GET "+a.callbackPath, a.callback)
	case a.proxy != nil:
		mux.HandleFunc("GET /auth/login", a.proxyLogin)
	default:
		return
	}
	mux.HandleFunc("GET /auth/logout", a.logout)
}

// middleware lets authenticated requests through: the API answers 401, pages
// redirect to the login. Health checks and the login flow stay public.
func (a *auth) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		setSecurityHeaders(w)
		if !a.enabled() || r.URL.Path == "/healthz" || strings.HasPrefix(r.URL.Path, "/auth/") || (a.callbackPath != "" && r.URL.Path == a.callbackPath) {
			next.ServeHTTP(w, r)
			return
		}
		if user, ok := a.session(r); ok {
			a.serveSignedIn(w, r, user, next)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/api/") {
			writeError(w, http.StatusUnauthorized, "login required")
			return
		}
		if a.proxy != nil {
			http.Error(w, "Sign in through the login proxy: this request did not come from a trusted proxy with a user.", http.StatusUnauthorized)
			return
		}
		http.Redirect(w, r, "/auth/login?rd="+url.QueryEscape(r.URL.RequestURI()), http.StatusFound)
	})
}

// serveSignedIn renews the roles from access.plugin when they are due and
// keeps users out of what their roles do not show.
func (a *auth) serveSignedIn(w http.ResponseWriter, r *http.Request, user session, next http.Handler) {
	api := strings.HasPrefix(r.URL.Path, "/api/")
	deny := func(status int, message string) {
		if api {
			writeError(w, status, message)
		} else {
			http.Error(w, message, status)
		}
	}
	if a.access != nil && a.access.plugin != nil && a.now().Unix() >= user.Checked+int64(a.access.plugin.recheck/time.Second) {
		renewed, err := a.recheck(w, r, user)
		switch {
		case errors.Is(err, errNoLoginToken) || errors.Is(err, errLoginTokenExpired):
			a.setCookie(w, sessionCookie, "", -time.Second)
			a.clearTokens(w, r)
			if api {
				writeError(w, http.StatusUnauthorized, "login required")
			} else {
				http.Redirect(w, r, "/auth/login?rd="+url.QueryEscape(r.URL.RequestURI()), http.StatusFound)
			}
			return
		case err != nil:
			a.logger.ErrorContext(r.Context(), "access plugin", slog.String("user", user.Email), slog.String("error", err.Error()))
			deny(http.StatusServiceUnavailable, "checking your access failed, try again later")
			return
		}
		if anyAccess(renewed.Roles) {
			a.setCookie(w, sessionCookie, a.encode(renewed), time.Unix(renewed.Expires, 0).Sub(a.now()))
		}
		user = renewed
		r = r.WithContext(context.WithValue(r.Context(), sessionKey{}, user))
	}
	if a.access != nil && !anyAccess(user.Roles) {
		a.setCookie(w, sessionCookie, "", -time.Second)
		a.clearTokens(w, r)
		deny(http.StatusForbidden, "your account has no access to KUI")
		return
	}
	if cluster, ok := strings.CutPrefix(r.URL.Path, "/api/v1/clusters/"); ok {
		cluster, _, _ = strings.Cut(cluster, "/")
		if name, err := url.PathUnescape(cluster); err != nil || a.role(r, name) == RoleNone {
			deny(http.StatusForbidden, fmt.Sprintf("you have no access to cluster %q", cluster))
			return
		}
	}
	next.ServeHTTP(w, r)
}

// recheck asks access.plugin again with the user's renewed access token; the
// caller saves the session when access remains.
func (a *auth) recheck(w http.ResponseWriter, r *http.Request, user session) (session, error) {
	token, err := a.loginToken(w, r)
	if err != nil {
		return user, err
	}
	roles, err := a.access.plugin.roles(r.Context(), token, a.access.clusters, a.access.defaultRole)
	if err != nil {
		return user, err
	}
	user.Roles, user.Checked = roles, a.now().Unix()
	return user, nil
}

func setSecurityHeaders(w http.ResponseWriter) {
	headers := w.Header()
	headers.Set("X-Content-Type-Options", "nosniff")
	headers.Set("X-Frame-Options", "DENY")
	headers.Set("Referrer-Policy", "strict-origin-when-cross-origin")
	headers.Set("Content-Security-Policy", csp("'none'"))
}

func csp(frameAncestors string) string {
	return "default-src 'self'; base-uri 'self'; font-src 'self' data:; form-action 'self'; frame-ancestors " + frameAncestors +
		"; img-src 'self' data:; object-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'"
}

func (a *auth) session(r *http.Request) (session, bool) {
	if a.proxy != nil {
		id, user, ok := a.proxy.identity(r)
		if !ok {
			return session{}, false
		}
		name := cmpOr(strings.TrimSpace(r.Header.Get(cmpOr(a.proxy.config.NameHeader, a.proxy.config.UserHeader))), user)
		return session{Email: user, Name: name, Roles: a.access.resolve(id)}, true
	}
	if renewed, ok := r.Context().Value(sessionKey{}).(session); ok {
		return renewed, true
	}
	var result session
	cookie, err := r.Cookie(sessionCookie)
	if err != nil || !a.decode(cookie.Value, &result) || a.now().Unix() >= result.Expires {
		return session{}, false
	}
	return result, true
}

func (a *auth) login(w http.ResponseWriter, r *http.Request) {
	state := loginState{
		State:    rand.Text(),
		Nonce:    rand.Text(),
		Verifier: oauth2.GenerateVerifier(),
		Redirect: safeRedirect(r.URL.Query().Get("rd")),
		Expires:  a.now().Add(loginTTL).Unix(),
	}
	a.setCookie(w, loginCookie, a.encode(state), loginTTL)
	target := a.oauth.AuthCodeURL(state.State, oidc.Nonce(state.Nonce), oauth2.S256ChallengeOption(state.Verifier))
	http.Redirect(w, r, target, http.StatusFound)
}

func (a *auth) callback(w http.ResponseWriter, r *http.Request) {
	var state loginState
	cookie, err := r.Cookie(loginCookie)
	if err != nil || !a.decode(cookie.Value, &state) || a.now().Unix() >= state.Expires {
		http.Error(w, "login expired, start again at /auth/login", http.StatusBadRequest)
		return
	}
	a.setCookie(w, loginCookie, "", -time.Second)
	query := r.URL.Query()
	if message := query.Get("error"); message != "" {
		http.Error(w, "identity provider: "+message+" "+query.Get("error_description"), http.StatusForbidden)
		return
	}
	if subtle.ConstantTimeCompare([]byte(query.Get("state")), []byte(state.State)) != 1 {
		http.Error(w, "invalid state", http.StatusBadRequest)
		return
	}
	token, err := a.oauth.Exchange(r.Context(), query.Get("code"), oauth2.VerifierOption(state.Verifier))
	if err != nil {
		http.Error(w, "code exchange failed", http.StatusBadGateway)
		return
	}
	rawID, _ := token.Extra("id_token").(string)
	idToken, err := a.verifier.Verify(r.Context(), rawID)
	if err != nil || subtle.ConstantTimeCompare([]byte(idToken.Nonce), []byte(state.Nonce)) != 1 {
		http.Error(w, "invalid ID token", http.StatusBadRequest)
		return
	}
	var claims map[string]any
	if err := idToken.Claims(&claims); err != nil {
		http.Error(w, "invalid ID token claims", http.StatusBadRequest)
		return
	}
	user, ok := a.authorize(claims)
	if !ok {
		http.Error(w, "access denied for "+user.Email, http.StatusForbidden)
		return
	}
	if a.access.plugin != nil {
		roles, err := a.access.plugin.roles(r.Context(), token.AccessToken, a.access.clusters, a.access.defaultRole)
		if err != nil {
			a.logger.ErrorContext(r.Context(), "access plugin", slog.String("user", user.Email), slog.String("error", err.Error()))
			http.Error(w, "checking your access failed, try again later", http.StatusServiceUnavailable)
			return
		}
		user.Roles, user.Checked = roles, a.now().Unix()
	} else {
		user.Roles = a.access.resolve(a.identity(claims))
	}
	if !anyAccess(user.Roles) {
		http.Error(w, "no access to KUI for "+user.Email, http.StatusForbidden)
		return
	}
	user.Expires = a.now().Add(a.ttl).Unix()
	a.setCookie(w, sessionCookie, a.encode(user), a.ttl)
	if a.config.KeepTokens {
		a.saveTokens(w, r, keptTokens{Email: user.Email, Token: token})
	} else {
		a.clearTokens(w, r)
	}
	http.Redirect(w, r, state.Redirect, http.StatusFound)
}

// identity reads the ID token claims the allow-lists and roles look at.
func (a *auth) identity(claims map[string]any) identity {
	result := identity{}
	result.email, _ = claims["email"].(string)
	result.verified, _ = claims["email_verified"].(bool)
	result.verified = result.verified || a.config.InsecureSkipEmailVerified
	raw, _ := claims[a.config.GroupsClaim].([]any)
	for _, group := range raw {
		if name, ok := group.(string); ok {
			result.groups = append(result.groups, name)
		}
	}
	return result
}

// authorize applies the allow-lists to ID token claims.
func (a *auth) authorize(claims map[string]any) (session, bool) {
	email, _ := claims["email"].(string)
	name, _ := claims["name"].(string)
	user := session{Email: email, Name: name}
	config := a.config
	if len(config.AllowedEmails) == 0 && len(config.AllowedEmailDomains) == 0 && len(config.AllowedGroups) == 0 {
		return user, true
	}
	return user, a.identity(claims).matches(config.AllowedEmails, config.AllowedEmailDomains, config.AllowedGroups)
}

// role is what the request's user may do on the cluster. Without SSO everyone
// has the default role. A cluster added since the user signed in stays hidden
// until the next login, or the next access plugin check.
func (a *auth) role(r *http.Request, cluster string) Role {
	if !a.enabled() {
		return a.access.defaultRole
	}
	user, ok := a.session(r)
	if !ok {
		return RoleNone
	}
	role, err := parseRole(user.Roles[cluster])
	switch {
	case err == nil:
		return role
	case a.access != nil:
		return RoleNone
	default:
		return RoleViewer
	}
}

func (a *auth) logout(w http.ResponseWriter, r *http.Request) {
	a.setCookie(w, sessionCookie, "", -time.Second)
	a.clearTokens(w, r)
	switch {
	case a.ldap != nil:
		http.Redirect(w, r, "/auth/login", http.StatusFound)
		return
	case a.proxy != nil && a.proxy.config.LogoutURL != "":
		http.Redirect(w, r, a.proxy.config.LogoutURL, http.StatusFound) // from the config, may be another host
		return
	case a.proxy != nil:
		_, _ = w.Write([]byte("Sign out at your login proxy."))
		return
	}
	if a.logoutURL == "" {
		_, _ = w.Write([]byte("Logged out."))
		return
	}
	target, err := url.Parse(a.logoutURL)
	if err != nil {
		http.Error(w, "invalid end_session_endpoint", http.StatusBadGateway)
		return
	}
	query := target.Query()
	query.Set("client_id", a.config.ClientID)
	target.RawQuery = query.Encode()
	http.Redirect(w, r, target.String(), http.StatusFound)
}

func (a *auth) setCookie(w http.ResponseWriter, name, value string, ttl time.Duration) {
	http.SetCookie(w, &http.Cookie{
		Name: name, Value: value, Path: "/", MaxAge: int(ttl.Seconds()),
		HttpOnly: true, Secure: a.secure, SameSite: http.SameSiteLaxMode,
	})
}

// encode signs JSON with HMAC-SHA256: base64(json) "." base64(mac).
func (a *auth) encode(value any) string {
	payload, _ := json.Marshal(value)
	body := base64.RawURLEncoding.EncodeToString(payload)
	return body + "." + base64.RawURLEncoding.EncodeToString(a.mac(body))
}

func (a *auth) decode(cookie string, target any) bool {
	body, signature, ok := strings.Cut(cookie, ".")
	if !ok {
		return false
	}
	mac, err := base64.RawURLEncoding.DecodeString(signature)
	if err != nil || !hmac.Equal(mac, a.mac(body)) {
		return false
	}
	payload, err := base64.RawURLEncoding.DecodeString(body)
	return err == nil && json.Unmarshal(payload, target) == nil
}

func (a *auth) mac(body string) []byte {
	hash := hmac.New(sha256.New, a.secret)
	hash.Write([]byte(body))
	return hash.Sum(nil)
}

// safeRedirect allows only same-origin relative paths. Control characters are
// rejected too: browsers strip tabs and newlines, so "/\t/evil.com" becomes "//evil.com".
func safeRedirect(target string) string {
	if !strings.HasPrefix(target, "/") || strings.HasPrefix(target, "//") ||
		strings.ContainsFunc(target, func(char rune) bool { return char < 0x20 || char == 0x7f || char == '\\' }) {
		return "/"
	}
	if parsed, err := url.Parse(target); err != nil || parsed.Scheme != "" || parsed.Host != "" || parsed.User != nil {
		return "/"
	}
	return target
}
