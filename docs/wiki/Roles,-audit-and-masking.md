# Roles, audit and masking

## Roles

| Role | May |
| --- | --- |
| `none` | nothing: the cluster is hidden and its API refused; with `none` everywhere the user cannot sign in |
| `viewer` | browse topics, messages, groups, brokers, schemas, connectors, ACLs and users |
| `producer` | also produce, resend and copy messages |
| `admin` | also change topics, offsets, schemas, connectors, ACLs and SCRAM users |

```yaml
access:
  defaultRole: viewer           # users matching no rule, and everyone without a login
  rules:                        # need a login; a user gets the highest matching role
    - { role: admin, groups: [kafka-admins] }
    - { role: producer, clusters: ["dev-*", "staging"], emailDomains: [example.com] }
```

The default role is `producer`, so admin actions stay off until you opt in. `defaultRole: none` lets in only the users a rule or the access plugin gives a role (it needs a login); a rule cannot give `none`. Roles are resolved at login. `readOnly: true` on a cluster makes everyone a viewer there. The UI hides what a role may not do, and the server refuses it.

Rules match OIDC emails and groups, LDAP groups (and the `mail` attribute with `trustEmail`), or the groups a login proxy passes: see [[Single sign-on]] and [[LDAP and proxy login]].

## Access plugin

> New in v0.6.0.

When roles live somewhere KUI cannot read, such as your own service's database or a claim KUI does not understand, a service of yours can decide them instead of rules. Change who has access there, and KUI follows within a minute; nothing in KUI's config changes.

```yaml
auth:
  oidc:
    # ...
    keepTokens: true            # required: KUI asks again with the user's renewed token
access:
  defaultRole: none             # clusters the plugin leaves out, and users it gives nothing
  plugin:
    url: http://access.internal:8080/kui/roles
    recheck: 1m                 # the default; at least 10s
```

At login and again every `recheck`, KUI sends:

```
POST /kui/roles
Authorization: Bearer <the user's OIDC access token>
Content-Type: application/json

{"clusters": ["dev", "prod"]}
```

and expects:

```json
{"roles": {"prod": "viewer", "*": "admin"}}
```

The same object wrapped as `{"result": {"roles": …}}` is also accepted, for services whose framework wraps every answer. A cluster takes its own entry, else `*`, else `defaultRole`. Roles are `none`, `viewer`, `producer` and `admin`; `readOnly` clusters still cap them at viewer.

- **The token is the user.** The body names no user on purpose: the plugin must validate the access token (signature and audience, or the IdP's userinfo endpoint) and take the user from it.
- **Failures deny.** If the plugin does not answer 200 within 5 seconds, the login fails, and a signed-in user's requests are refused until the next check succeeds. A user whose token can no longer be renewed is signed out.
- **New clusters stay hidden until the next check.** A cluster added to KUI's config is not in a signed-in user's session yet; it appears after the next recheck, or the next login with rules.
- **One source.** Set either `rules` or `plugin`. The plugin needs OIDC: LDAP and proxy logins have no token to send.


## Audit log

Every change attempt, allowed or not, is logged as JSON:

```json
{"msg":"audit","user":"alice@example.com","method":"DELETE","path":"/api/v1/clusters/dev/topics/orders","status":204}
```

## Masking

```yaml
masking:
  headers: [token, authorization, "x-api-.*"]  # header names, regular expressions
  fields: [password, "card.*"]                 # JSON field names at any depth
```

Masking happens on the server before anything leaves it: in the list, search, live tail, export and schema-decoded messages. Search sees masked data too, so it cannot be used to probe a hidden value. JSON inside string fields is masked as well. A JWT header keeps its claims and loses its signature. Without a `masking` block, `token` and `authorization` headers are masked. Messages decoded from Avro, Protobuf or any [[message format|Message formats]] are masked after decoding, and a message whose fields are masked cannot be resent.

ksqlDB is outside this: it reads topics with its own credentials. See [[ksqlDB]] for why running SQL needs an explicit opt-in.
