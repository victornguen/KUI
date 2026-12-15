# Addons

> New in v0.5.0.

An addon is your own page in KUI's cluster menu: a directory with an `index.html` and its scripts, which KUI serves and shows in a frame next to its own pages. Use addons for tools that belong to your services rather than to Kafka, such as a request and reply client for a service that listens on a topic, a form that produces a message your team often needs, or a dashboard over your own topics. KUI already provides Kafka access, the login and the role checks, so an addon is only a front end.

![An example addon in the cluster menu](../images/addon-ping.png)

## Installing an addon

```yaml
addons:
  - name: ping                # served at /addons/ping/
    title: Ping               # the menu entry
    dir: addons/ping          # holds index.html; relative to the config file
    clusters: [local]         # where it shows; empty or absent: every cluster
    settings: {topic: ping}   # anything; the addon reads it from GET /api/v1/addons
```

`name` is lowercase letters, digits and dashes. KUI refuses to start if a directory has no `index.html` or a cluster is unknown. In the Helm chart, set `addons` in the values and mount the files with `extraVolumes` and `extraVolumeMounts` (for example from a ConfigMap, or an image with the files in an init container).

The try-out stack (`docker compose up`) includes the example above: `compose/addons/ping` sends a message through KUI and finds it again by a header, in about 50 lines of plain JavaScript.

**An addon runs with the signed-in user's session.** It can do everything that user can do in KUI, so install only addons you trust. Addons come from the operator's config only; users cannot upload them.

## Writing an addon

An addon is static files only: HTML, JavaScript and CSS, written by hand or built by any framework (React, Vue, Svelte and so on) into a directory with relative paths. It has no server side of its own; everything goes through KUI's API. WebAssembly does not run, because the Content Security Policy below does not allow it.

The page opens at `/addons/{name}/?cluster={cluster}` in a frame on the same origin as KUI. It calls KUI's API with `fetch`; the session cookie goes along by itself.

| Call | What it gives |
|---|---|
| `GET /api/v1/me` | `email`, `name`, and `loginToken` (whether KUI keeps the user's OIDC token, see below) |
| `GET /api/v1/addons` | every addon with its `name`, `title`, `clusters` and `settings` |
| `GET /api/v1/clusters` | clusters and the user's `role` on each |
| `GET /api/v1/clusters/{c}/topics/{t}/messages` | messages; `from=timestamp&timestamp=…`, `q=` with the [[Messages]] search language, `limit` up to 500 |
| `POST /api/v1/clusters/{c}/topics/{t}/messages` | produce `{key, value, headers: [{key, value}]}`; needs the producer role |

Rules that KUI enforces for every page, addons included:

- Requests that change something need `Content-Type: application/json`. That is KUI's guard against cross-site form posts.
- The Content Security Policy allows scripts and styles from KUI's own origin only: no inline `<script>`, no CDN, and no calls to other hosts. Bundle your dependencies (any bundler with relative paths works, for example Vite with `base: './'`). Inline styles are allowed.
- What a user sees is masked as everywhere else in KUI, and the roles and `readOnly` apply to the addon's calls.

**Request and reply.** To talk to a service through Kafka, produce the request with an id (in a header or the value), note the `timestamp` KUI returns, then poll the reply topic from that time with a search for the id, for example `q=value.data.request_id="…"`. Searches share KUI's search slots (see Limits on [[Configuration]]), so poll every few seconds rather than in a tight loop, and only while a reply is pending.

## The user's own token in a header

Some services want the user's identity on each request, as the user's access token in a header. With OIDC login, KUI can keep the user's tokens and put the access token into a produced message, so the token never reaches the page's JavaScript:

```yaml
auth:
  oidc:
    scopes: [openid, email, profile, offline_access] # a refresh token, so KUI can renew the access token
    keepTokens: true
```

The produce request then names the header without a value:

```json
{"value": "…", "headers": [{"key": "token", "fromLogin": "bearer"}]}
```

`"bearer"` writes `Bearer <access token>`; `"token"` writes the bare token. The header must be one that `masking.headers` hides (by default `token` and `authorization`), otherwise the call answers 400: read back unmasked, the token would reach the page after all. KUI renews an expired access token with the refresh token. If renewal fails, the call answers 401 and the user signs in to KUI again. Without a kept token the call answers 400, and `GET /api/v1/me` says `loginToken: false`, so an addon can offer another way, such as a token the user pastes.

How the tokens are kept: in HttpOnly cookies encrypted with AES-GCM under a key derived from `sessionSecret`, split into parts below the browsers' 4 KB cookie limit. They are tied to the user who signed in, and logging out deletes them. The token is the one issued to KUI's OIDC client, so the service must accept that client's tokens (issuer and audience).

Through KUI a masked header shows a JWT's claims without its signature, and nothing of other tokens. Anyone who reads the topic with another Kafka client sees the whole token, so keep such topics' ACLs tight.

If your IdP rotates refresh tokens (each one works once), let an addon send one message with `fromLogin` at a time: two requests that both find the access token expired renew it twice, and the second renewal fails.
