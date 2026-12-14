# Single sign-on

For a directory login form or a login proxy instead, see [[LDAP and proxy login]].

KUI signs users in with any OpenID Connect provider: Keycloak, Okta, Auth0, Google, Entra ID, Dex and others.

1. Register a confidential client at the provider, with the redirect URI `https://<kui-host>/auth/callback` and the scopes `openid email profile`. For group rules, add a `groups` claim to the ID token (in Keycloak, a "Group Membership" mapper).
2. Configure it:

```yaml
auth:
  sessionSecret: ${KUI_SESSION_SECRET}   # 32+ characters, the same on every replica
  sessionTTL: 12h
  oidc:
    issuerURL: https://keycloak.example.com/realms/main
    clientID: kui
    clientSecret: ${KUI_OIDC_CLIENT_SECRET}
    redirectURL: https://kui.example.com/auth/callback
    allowedEmailDomains: [example.com]   # and/or allowedEmails, allowedGroups
```

In Helm, set `sso.enabled=true` and the `sso.*` values; the chart keeps the secrets in a Secret.

- With no allow list, everyone the provider can authenticate gets in. With a public provider such as Google, always set a list.
- Email rules need `email_verified=true`. Entra ID does not send it: set `insecureSkipEmailVerified: true` there.
- `keepTokens: true` keeps the user's access and refresh tokens in encrypted cookies, for [[Addons]] that send the user's own token in a message header. Add `offline_access` to `scopes` if your IdP needs it for a refresh token.
- The login uses the authorization code flow with PKCE, `state` and `nonce`. The session is an HMAC-signed, HttpOnly, SameSite=Lax cookie.
- Roles per cluster come from the same identity: see [[Roles, audit and masking]].
