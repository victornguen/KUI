# LDAP and proxy login

> New after v0.3.2: in the next release, or build from the `features` branch.

Besides [[Single sign-on]] with OpenID Connect, KUI can check a username and password against a directory, or trust a login proxy in front of it. Exactly one login mode may be set. Roles come from the same [[access rules|Roles, audit and masking]] in every mode.

## LDAP and Active Directory

```yaml
auth:
  sessionSecret: ${KUI_SESSION_SECRET}      # 32+ characters, the same on every replica
  ldap:
    url: ldaps://ldap.example.com:636       # or ldap://…:389, upgraded with StartTLS
    tls: {caFile: /etc/kui/ldap-ca.pem}
    bindDN: cn=kui,ou=services,dc=example,dc=org
    bindPassword: ${KUI_LDAP_BIND_PASSWORD}
    userBaseDN: ou=people,dc=example,dc=org
    userFilter: (uid={username})            # AD: (sAMAccountName={username})
    usernameAttribute: uid                  # AD: sAMAccountName
    groupBaseDN: ou=groups,dc=example,dc=org
    groupFilter: (member={dn})              # posixGroup: (memberUid={username})
    allowedGroups: [kafka-users]            # optional: only these may sign in
access:
  rules:
    - {role: admin, groups: [kafka-admins]}
```

![LDAP login](../images/ldap-login.png)
![Signed in with the directory name](../images/ldap-signed-in.png)

KUI searches the user as the service account (the typed name is escaped), reads the groups, then binds as the user to check the password. A plain `ldap://` URL is always upgraded with StartTLS; `insecureNoTLS: true` exists for test directories only. Sessions and the audit log name the user as the directory stores them (`usernameAttribute`), and the display name comes from `displayName` or `cn`.

- Every failure answers "invalid username or password", whether the user is missing, the password is wrong or the user is outside `allowedGroups`. A missing `userBaseDN` or `groupBaseDN` is logged as a warning, so a typo does not hide behind that message.
- Failed logins are throttled per account (5, one back each minute) and per client address (30, one back every 2 seconds). Behind an ingress every login comes from its address, so that second limit is shared.
- The login form is plain HTML that refuses cross-site posts. The session cookie is HMAC-signed, HttpOnly, Secure and SameSite=Lax.
- Email rules (`emails`, `emailDomains`) match the `mail` attribute only with `trustEmail: true`, since some directories let users edit their own mail. Group rules are the safe choice.

In Helm: `ldap.enabled=true` and the `ldap.*` values; the bind password and the session secret go into a Secret (`ldap.existingSecret` to bring your own).

## Behind a login proxy

oauth2-proxy, Authelia, Pomerium and similar proxies sign the user in and pass the identity in headers:

```yaml
auth:
  proxy:
    userHeader: X-Forwarded-Email       # Authelia: Remote-User
    groupsHeader: X-Forwarded-Groups    # optional, comma-separated
    nameHeader: X-Forwarded-Preferred-Username   # optional
    trustedProxies: [10.0.0.0/8]        # the proxy's addresses or CIDRs, required
    logoutURL: /oauth2/sign_out         # optional
```

KUI believes the headers only on connections from `trustedProxies`, and refuses a request that repeats one of them. The proxy must set or strip every configured header on every request: otherwise a client could send its own groups. A user value with `@` counts as an email for email rules. `/healthz` stays open for probes; other requests without a user get 401.

In Helm: `proxyAuth.enabled=true` and the `proxyAuth.*` values.
