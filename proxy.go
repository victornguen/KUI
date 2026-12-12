package main

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
)

// ProxyConfig trusts a reverse proxy that logs users in (oauth2-proxy,
// Authelia, Pomerium, ...) and passes who they are in headers. Headers count
// only on connections from trustedProxies, else anyone could send them. The
// proxy must set or strip every configured header on every request: a groups
// header passed through from the client would let users pick their groups.
type ProxyConfig struct {
	UserHeader string `yaml:"userHeader"` // e.g. X-Forwarded-Email or Remote-User; required
	// GroupsHeader: comma-separated groups, e.g. X-Forwarded-Groups or Remote-Groups.
	GroupsHeader string `yaml:"groupsHeader"`
	NameHeader   string `yaml:"nameHeader"` // e.g. Remote-Name
	// TrustedProxies: addresses or CIDRs the proxy connects from, e.g. [127.0.0.1/32] for a sidecar.
	TrustedProxies []string `yaml:"trustedProxies"`
	// LogoutURL: where Log out goes, e.g. /oauth2/sign_out.
	LogoutURL string `yaml:"logoutURL"`
}

type proxyAuth struct {
	config  ProxyConfig
	trusted []netip.Prefix
}

func newProxy(config ProxyConfig) (*proxyAuth, error) {
	if config.UserHeader == "" {
		return nil, errors.New("proxy.userHeader is required")
	}
	if len(config.TrustedProxies) == 0 {
		return nil, errors.New("proxy.trustedProxies is required: the addresses the proxy connects from")
	}
	result := &proxyAuth{config: config}
	for _, entry := range config.TrustedProxies {
		prefix, err := netip.ParsePrefix(entry)
		if err != nil {
			address, addressErr := netip.ParseAddr(entry)
			if addressErr != nil {
				return nil, fmt.Errorf("proxy.trustedProxies: %q is not an address or CIDR", entry)
			}
			prefix = netip.PrefixFrom(address, address.BitLen())
		}
		result.trusted = append(result.trusted, prefix.Masked())
	}
	return result, nil
}

// proxyLogin is where the UI sends a 401. With the proxy's user it goes back;
// without, it answers 401 here instead of loading the UI again, which would loop.
func (a *auth) proxyLogin(w http.ResponseWriter, r *http.Request) {
	if _, ok := a.session(r); ok {
		http.Redirect(w, r, safeRedirect(r.URL.Query().Get("rd")), http.StatusFound)
		return
	}
	http.Error(w, "Sign in through the login proxy: this request did not come from a trusted proxy with a user.", http.StatusUnauthorized)
}

// identity reads the headers of a request from a trusted proxy. The proxy
// verified the user, so an email in the user header counts for access rules.
func (p *proxyAuth) identity(r *http.Request) (identity, string, bool) {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return identity{}, "", false
	}
	address, err := netip.ParseAddr(host)
	if err != nil {
		return identity{}, "", false
	}
	address = address.Unmap()
	trusted := false
	for _, prefix := range p.trusted {
		trusted = trusted || prefix.Contains(address)
	}
	user := strings.TrimSpace(r.Header.Get(p.config.UserHeader))
	if !trusted || user == "" {
		return identity{}, "", false
	}
	// Two values mean the proxy appended to a header the client sent.
	for _, name := range []string{p.config.UserHeader, p.config.GroupsHeader, p.config.NameHeader} {
		if name != "" && len(r.Header.Values(name)) > 1 {
			return identity{}, "", false
		}
	}
	result := identity{verified: true}
	if strings.Contains(user, "@") {
		result.email = user
	}
	if p.config.GroupsHeader != "" {
		for group := range strings.SplitSeq(r.Header.Get(p.config.GroupsHeader), ",") {
			if group = strings.TrimSpace(group); group != "" {
				result.groups = append(result.groups, group)
			}
		}
	}
	return result, user, true
}
