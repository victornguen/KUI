# Kafka Connect

List any number of Connect clusters under a Kafka cluster's `connect`. The page shows every connector with its class, state and running tasks; failed tasks stand out.

![Connect](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/connect.png)

A connector page shows its state, worker, topics, tasks (with error traces) and settings.

![Connector](https://raw.githubusercontent.com/victornguen/KUI/main/docs/images/connector.png)

Admins can create connectors from the installed plugins, edit settings, pause, resume, restart the connector or a single task, and delete it.

## Secrets

Settings whose names look secret (`password`, `secret`, `token`, `key`, `jaas`, `auth`, …) and passwords inside URLs are shown as `******`, in error traces too. `${provider:path:key}` references are shown as they are.

Saving settings that still contain `******` keeps the stored secret, unless an endpoint setting (a URL, host, server, DSN, region, bucket or the connector class) changed or was removed. In that case the secret must be typed again, so it is never sent to a server it was not meant for.
