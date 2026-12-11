# Roles, audit and masking

## Roles

| Role | May |
| --- | --- |
| `viewer` | browse topics, messages, groups, brokers, schemas, connectors, ACLs and users |
| `producer` | also produce, resend and copy messages |
| `admin` | also change topics, offsets, schemas, connectors, ACLs and SCRAM users |

```yaml
access:
  defaultRole: viewer           # users matching no rule, and everyone without SSO
  rules:                        # need SSO; a user gets the highest matching role
    - { role: admin, groups: [kafka-admins] }
    - { role: producer, clusters: ["dev-*", "staging"], emailDomains: [example.com] }
```

The default role is `producer`, so admin actions stay off until you opt in. Roles are resolved at login. `readOnly: true` on a cluster makes everyone a viewer there. The UI hides what a role may not do, and the server refuses it.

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

Masking happens on the server before anything leaves it: in the list, search, live tail, export and schema-decoded messages. Search sees masked data too, so it cannot be used to probe a hidden value. JSON inside string fields is masked as well. A JWT header keeps its claims and loses its signature. Without a `masking` block, `token` and `authorization` headers are masked.
