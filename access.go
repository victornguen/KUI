package main

import (
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
)

// Role is what a user may do on a cluster. Each role includes the ones below it.
type Role int

const (
	// RoleNone sees nothing of the cluster; with none everywhere a user cannot sign in.
	RoleNone Role = iota
	// RoleViewer browses topics, messages, groups, schemas and connectors.
	RoleViewer
	// RoleProducer also produces messages.
	RoleProducer
	// RoleAdmin also changes the cluster: topics, offsets, schemas,
	// connectors, ACLs and users.
	RoleAdmin
)

var roleNames = []string{"none", "viewer", "producer", "admin"}

func (r Role) String() string { return roleNames[r] }

func parseRole(name string) (Role, error) {
	index := slices.Index(roleNames, strings.ToLower(name))
	if index < 0 {
		return RoleNone, fmt.Errorf("unknown role %q: expected none, viewer, producer or admin", name)
	}
	return Role(index), nil
}

// AccessConfig assigns roles. Without SSO everyone gets defaultRole.
type AccessConfig struct {
	// DefaultRole applies to users matching no rule; producer when empty.
	// Admin actions such as deleting topics are therefore opt-in. none keeps
	// such users out, and needs a login.
	DefaultRole string       `yaml:"defaultRole"`
	Rules       []AccessRule `yaml:"rules"`
	// Plugin asks a service of yours for the roles instead of rules.
	Plugin AccessPluginConfig `yaml:"plugin"`
}

// AccessRule gives a role to users matching any of its lists, on the clusters
// matching any of its glob patterns (all clusters when empty). A user gets the
// highest role of the matching rules.
type AccessRule struct {
	Role         string   `yaml:"role"`
	Clusters     []string `yaml:"clusters"`
	Emails       []string `yaml:"emails"`
	EmailDomains []string `yaml:"emailDomains"`
	Groups       []string `yaml:"groups"`
}

type access struct {
	defaultRole Role
	rules       []AccessRule
	roles       []Role
	clusters    []string
	plugin      *accessPlugin
}

func newAccess(config AccessConfig, clusters []string, sso bool) (*access, error) {
	result := &access{defaultRole: RoleProducer, rules: config.Rules, clusters: clusters}
	if config.DefaultRole != "" {
		role, err := parseRole(config.DefaultRole)
		if err != nil {
			return nil, fmt.Errorf("access.defaultRole: %w", err)
		}
		result.defaultRole = role
	}
	switch {
	case len(config.Rules) > 0 && !sso:
		return nil, errors.New("access.rules need a login: set auth.oidc, auth.ldap or auth.proxy")
	case result.defaultRole == RoleNone && !sso:
		return nil, errors.New("access.defaultRole none needs a login: set auth.oidc, auth.ldap or auth.proxy")
	case config.Plugin.URL != "" && len(config.Rules) > 0:
		return nil, errors.New("set one of access.rules and access.plugin")
	case config.Plugin.URL != "":
		plugin, err := newAccessPlugin(config.Plugin)
		if err != nil {
			return nil, fmt.Errorf("access.plugin: %w", err)
		}
		result.plugin = plugin
	}
	for index, rule := range config.Rules {
		role, err := parseRole(rule.Role)
		switch {
		case err != nil:
			return nil, fmt.Errorf("access.rules[%d].role: %w", index, err)
		case role == RoleNone:
			return nil, fmt.Errorf("access.rules[%d].role: a rule gives a role; keep users out with defaultRole none", index)
		}
		for _, pattern := range rule.Clusters {
			if _, err := path.Match(pattern, ""); err != nil {
				return nil, fmt.Errorf("access.rules[%d].clusters: bad pattern %q", index, pattern)
			}
		}
		result.roles = append(result.roles, role)
	}
	return result, nil
}

// identity is what the ID token says about a user.
type identity struct {
	email    string
	verified bool
	groups   []string
}

// matches reports whether the identity is in any of the lists. Emails count
// only when verified.
func (id identity) matches(emails, domains, groups []string) bool {
	if id.email != "" && id.verified {
		lower := strings.ToLower(id.email)
		if slices.ContainsFunc(emails, func(allowed string) bool { return strings.EqualFold(allowed, lower) }) {
			return true
		}
		if at := strings.LastIndex(lower, "@"); at >= 0 && slices.ContainsFunc(domains, func(domain string) bool {
			return strings.EqualFold(strings.TrimPrefix(domain, "@"), lower[at+1:])
		}) {
			return true
		}
	}
	return slices.ContainsFunc(id.groups, func(group string) bool { return slices.Contains(groups, group) })
}

// resolve computes the role on every cluster at login; the session keeps it,
// so the cookie stays small however many groups the user is in.
func (a *access) resolve(id identity) map[string]string {
	result := make(map[string]string, len(a.clusters))
	for _, cluster := range a.clusters {
		role := RoleNone
		for index, rule := range a.rules {
			if a.roles[index] > role && clusterMatches(rule.Clusters, cluster) && id.matches(rule.Emails, rule.EmailDomains, rule.Groups) {
				role = a.roles[index]
			}
		}
		if role == RoleNone {
			role = a.defaultRole
		}
		result[cluster] = role.String()
	}
	return result
}

func clusterMatches(patterns []string, cluster string) bool {
	return len(patterns) == 0 || slices.ContainsFunc(patterns, func(pattern string) bool {
		matched, _ := path.Match(pattern, cluster)
		return matched
	})
}

// statusRecorder keeps the response status for the audit log.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(status int) {
	s.status = status
	s.ResponseWriter.WriteHeader(status)
}

func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

// anyAccess reports whether roles let the user see at least one cluster.
func anyAccess(roles map[string]string) bool {
	for _, name := range roles {
		if role, err := parseRole(name); err == nil && role > RoleNone {
			return true
		}
	}
	return false
}
