# Security

## ACLs

The **Security** page lists every ACL: principal, resource (exact name or prefix), operation, allow or deny, and host. Admins can add and delete ACLs.

![ACLs](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/acls.png)
![New ACL](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/acl-create.png)

When the brokers run without an authorizer (`authorizer.class.name`), the page says that ACLs are off.

## SCRAM users

The **SCRAM users** tab lists users with their mechanisms and iterations. Admins can create users, set a new password (SCRAM-SHA-256 or SCRAM-SHA-512) and delete users. Passwords are never shown or logged.

![SCRAM users](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/scram-users.png)
