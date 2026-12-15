# Security

## ACLs

The **Security** page lists every ACL: principal, resource (exact name or prefix), operation, allow or deny, and host. Admins can add and delete ACLs.

![ACLs](../images/acls.png)
![New ACL](../images/acl-create.png)

When the brokers run without an authorizer (`authorizer.class.name`), the page says that ACLs are off.

## SCRAM users

The **SCRAM users** tab lists users with their mechanisms and iterations. Admins can create users, set a new password (SCRAM-SHA-256 or SCRAM-SHA-512) and delete users. Passwords are never shown or logged.

![SCRAM users](../images/scram-users.png)

## Quotas

> New in v0.5.0.

The **Quotas** tab lists the client quotas: limits Kafka puts on what a user, a client ID or both together can send and fetch, how much broker time their requests can take, and how fast they can create topics and partitions. Limits by IP address cap new connections per second. Each one can apply to a named user, client ID or IP, or to the default for all of them that have no quota of their own. Admins can add, change and delete quotas.

![Quotas](../images/quotas.png)
