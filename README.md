# sluice

HTTP tunnel over a gRPC bidirectional stream, built on Spring Boot 4.1 and Spring gRPC.

A tunnel client runs next to your services, behind NAT or a firewall, and connects out to the
server. The server accepts the public traffic and routes it to the client's upstreams by Host
header, TLS SNI or listen port. An upstream is a local service the client forwards to, such as a
web app on `http://127.0.0.1:3000`.

- HTTP/1.1 and h2 routed by `Host` / `:authority` on one port, with WebSocket and keep-alive passthrough
- TLS termination, or TLS passthrough routed by SNI
- raw TCP routes on their own listen ports (ssh, postgres, redis, ...)
- route credentials (Basic, Bearer, API token, OIDC JWT) checked on the data plane
- clustered servers, each with a full copy of the route table
- a management console, and Prometheus metrics

Setup: [Run](#run). How it works: [Architecture](#architecture). Options: [Configuration](#configuration-server).

## Run

Requires JDK 25+ (and Rust to build, see [Build](#build)). Build the executable jars once:

```
./mvnw -DskipTests package
```

Then start the four processes, each in its own terminal:

```
# terminal 1: upstream (sample server speaking http/1.1 and h2c on one port)
java -jar sluice-example-upstream/target/sluice-example-upstream-0.0.1-SNAPSHOT-exec.jar 31080

# terminal 2: server
java -jar sluice-server/target/sluice-server-0.0.1-SNAPSHOT-exec.jar \
  --sluice.token=SECRET

# terminal 3: client
java -jar sluice-client/target/sluice-client-0.0.1-SNAPSHOT-exec.jar \
  --sluice.server-url=grpc://127.0.0.1:8001 \
  '--sluice.client.upstream[0]'.host=demo.local \
  '--sluice.client.upstream[0]'.target=http://127.0.0.1:31080 \
  --sluice.token=SECRET

# terminal 4: request through the tunnel (routed by the Host header / :authority)
curl -H 'Host: demo.local' http://127.0.0.1:8000/
curl --http2-prior-knowledge -H 'Host: demo.local' http://127.0.0.1:8000/
```

`sluice.server-url` schemes: `grpc://` (plaintext) / `grpcs://` (TLS; `--sluice.insecure=true` skips
verification). For mutual TLS see "Mutual TLS (server <-> client)".

### Published Docker images

Multi-arch (amd64 / aarch64) JVM and native images are published to ghcr.io on every push to
`main`: `ghcr.io/making/sluice/sluice-server:{jvm,native}`,
`ghcr.io/making/sluice/sluice-client:{jvm,native}` and
`ghcr.io/making/sluice/sluice-llm-usage-dashboard:{jvm,native}` (immutable
`jvm_<sha>` / `native_<sha>` tags too), the live access log's
`ghcr.io/making/sluice/sluice-flume` and the experimental
`ghcr.io/making/sluice/sluice-wicket-runtime-wasi`, `ghcr.io/making/sluice/sluice-wicket-cf-api`
and `ghcr.io/making/sluice/sluice-wicket-runtime-firecracker` (all `latest` / `<sha>`).
The wicket's example guests go with its image, as wasm OCI artifacts:
`ghcr.io/making/sluice/sluice-wicket-runtime-wasi/examples/<example>` (`latest` / `<sha>`).
The packages under the former names (`sluice-wicket-wasi`, its `examples/<example>`,
`sluice-wicket-firecracker`) are no longer updated.

```
docker run --rm --pull always --name sluice-server -p 8000:8000 -p 8001:8001 -p 8081:8081 \
  ghcr.io/making/sluice/sluice-server:native --sluice.token=SECRET

docker run --rm --pull always --name sluice-client \
  -e SLUICE_SERVER_URL=grpc://host.docker.internal:8001 \
  -e SLUICE_TOKEN=SECRET \
  -e SLUICE_CLIENT_UPSTREAM_0_HOST=demo.local \
  -e SLUICE_CLIENT_UPSTREAM_0_TARGET=http://host.docker.internal:31080 \
  ghcr.io/making/sluice/sluice-client:native

curl -H 'Host: demo.local' http://127.0.0.1:8000/
```

Relaxed binding maps `SLUICE_SERVER_URL` / `SLUICE_TOKEN` /
`SLUICE_CLIENT_UPSTREAM_0_HOST` / `SLUICE_CLIENT_UPSTREAM_0_TARGET` to the properties above
(`host.docker.internal` reaches ports published on the host).

## Architecture

A single gRPC bidi stream multiplexes virtual TCP connections (`conn_id`). The data plane is a raw TCP proxy: the request head is inspected for routing (Host / :authority), so WebSocket upgrades and HTTP keep-alive pass through transparently. Each virtual connection has its own flow control window, so a slow connection does not hold back the others on the stream.

```mermaid
flowchart LR
    browser["browser"]

    subgraph server["sluice-server"]
        direction TB
        dps["DataProxyServer<br/>(raw TCP, Host header route)"]
        ts["TunnelService"]
        router["Router"]
        registry["SessionRegistry"]
    end

    subgraph client["sluice-client"]
        direction TB
        tc["TunnelClient<br/>(reconnect, backoff)"]
        lc["LocalConnector<br/>(strict forwarding)"]
    end

    upstream["upstream :3000 etc."]

    browser -- "HTTP :8000" --> dps
    dps <-- "gRPC bidi stream :8001<br/>Frame: CONNECT / DATA /<br/>CLOSE / ERROR / ADVERTISE" --> tc
    tc --- lc
    lc -- TCP --> upstream

    dps --- ts
    ts --- router
    ts --- registry
    ts <-. "TunnelSession / SessionSender" .-> lc
```

```mermaid
sequenceDiagram
    participant B as browser
    participant S as server (data plane / tunnel)
    participant C as client
    participant U as upstream

    Note over S: accept, read first head, Host -> Router.lookup
    B ->> S: TCP connect + HTTP request
    S ->> C: CONNECT(conn_id) via gRPC bidi stream
    C ->> U: dial Socket(address)
    Note over S,C: VirtualConnection (credit window per direction: 64KiB growing to 1MiB, half-close)
    loop raw relay (one virtual thread per direction)
        S ->> C: DATA(conn_id, 64K)
        C ->> U: bytes
        C -->> S: WINDOW_UPDATE(conn_id) per half window consumed, or once a blocked writer's bytes are read
        U -->> C: bytes
        C ->> S: DATA(conn_id) / CLOSE
    end
    S -->> B: response
```

- one bidi stream per client; each proxied TCP connection becomes a `conn_id` on that stream
- server: accept, route (by `Host` / `:authority`, TLS SNI or listen port), `CONNECT`, then
  raw relay, one virtual thread per direction
- client: on `CONNECT`, dial the configured upstream (strict forwarding) and relay;
  `https://` upstreams are dialed with TLS, verified against the JDK trust store (any
  certificate with `sluice.insecure=true`)
- flow control: each virtual connection has its own credit window per direction (64KiB,
  growing to 1MiB within the node's `tunnel-budget`), so a stalled reader holds back only
  its own connection. One connection moves at most a window per tunnel round trip: about
  50MiB/s at a 20ms round trip at 1MiB, about 3MiB/s at 64KiB
- compatibility: both ends must announce a per-connection window; an older peer is refused

Details: [.kb/tunnel-flow-control.md](.kb/tunnel-flow-control.md).

## Data plane features

### TLS termination

The data port terminates TLS when `sluice.data-tls-bundle` names an SSL bundle: h2 and
http/1.1 are negotiated via ALPN, and plaintext is still served on the same port. With the
upstream / server / client of "Run":

```
# self-signed cert registered as an SSL bundle, then restart the server with
#   --sluice.data-tls-bundle=data-plane
#   --spring.ssl.bundle.pem.data-plane.keystore.certificate=cert.pem
#   --spring.ssl.bundle.pem.data-plane.keystore.private-key=cert-key.pem
openssl req -x509 -newkey rsa:2048 -keyout cert-key.pem -out cert.pem -days 1 -nodes -subj /CN=localhost

# h2 over TLS (ALPN) / http/1.1 fallback / plaintext on the same port
curl --http2 -k -H 'Host: demo.local' https://127.0.0.1:8000/ -v -o /dev/null 2>&1 | grep 'using HTTP/2' -A2
curl --http1.1 -k -H 'Host: demo.local' https://127.0.0.1:8000/
```

TLS passthrough routed by SNI: see "SNI routing".

### TCP port routing

Upstreams with `listen-port` are routed by the listen port instead of the connection
head: the server opens one listener per advertised port and relays every accepted
connection verbatim -- no head parsing, no rewriting -- so any TCP protocol (ssh,
postgres, redis, ...) tunnels through, not just HTTP. Such an upstream is reached only
through its port: its `host` takes no part in Host / SNI routing on the data port, so it
neither captures http traffic for that host nor becomes the catch-all when empty.

```
# terminal 1: any TCP server, e.g. redis
redis-server --port 6379

# terminal 2: server (listeners bind on the data host)
java -jar sluice-server/target/sluice-server-0.0.1-SNAPSHOT-exec.jar \
  --sluice.token=SECRET

# terminal 3: client; the upstream target is a tcp:// URL
java -jar sluice-client/target/sluice-client-0.0.1-SNAPSHOT-exec.jar \
  --sluice.server-url=grpc://127.0.0.1:8001 \
  '--sluice.client.upstream[0]'.host=redis.local \
  '--sluice.client.upstream[0]'.target=tcp://127.0.0.1:6379 \
  '--sluice.client.upstream[0]'.listen-port=16379 \
  --sluice.token=SECRET

# terminal 4: connect to the advertised port
redis-cli -p 16379 ping
# -> PONG
```

The listener is bound when the client advertises and released on disconnect; the
server acknowledges the advertisement and reports back the listen ports it could
not bind (outside `sluice.tcp-port-range`, held by another connected client, or
already taken) -- the client keeps the stream (its other routes stay up) and
re-advertises on it with the same jittered backoff (ceiling 1s..30s) until the ports bind. The listen ports
must be exposed on the host (`docker -p`, firewall) -- the deployment delta against
the single data port.

### SNI routing

Where TCP port routing keys on the listen port, these two variants route a TLS
connection by the server name of its ClientHello:

- **TLS passthrough** (`sluice.client.upstream[n].tls-passthrough=true`): the data
  plane relays the TLS bytes untouched and routes by the ClientHello SNI; the upstream
  terminates TLS and presents its own certificate. The upstream target is a plain
  `tcp://` URL — the tunneled bytes are the already-encrypted TLS records.
- **TLS termination** (the default): the data plane terminates TLS (an SSL bundle via
  `sluice.data-tls-bundle` is required) and falls back to the SNI host name when the
  decrypted stream carries no HTTP `Host` header (any protocol works, e.g. RESP); the
  upstream target is then an everyday plaintext `tcp://` / `http://` URL.

Passthrough example, all four terminals:

```
# terminal 1: a TLS upstream (any TLS server works; here openssl's demo server
#   serving the current directory over HTTPS)
echo 'it-works-sni' > index.html
openssl req -x509 -newkey rsa:2048 -keyout cert-key.pem -out cert.pem -days 1 -nodes -subj /CN=demo.local
openssl s_server -accept 34443 -cert cert.pem -key cert-key.pem -WWW

# terminal 2: server (no TLS configuration on the data port)
java -jar sluice-server/target/sluice-server-0.0.1-SNAPSHOT-exec.jar \
  --sluice.token=SECRET

# terminal 3: client; tls-passthrough relays the TLS records as-is
java -jar sluice-client/target/sluice-client-0.0.1-SNAPSHOT-exec.jar \
  --sluice.server-url=grpc://127.0.0.1:8001 \
  '--sluice.client.upstream[0]'.host=demo.local \
  '--sluice.client.upstream[0]'.target=tcp://127.0.0.1:34443 \
  '--sluice.client.upstream[0]'.tls-passthrough=true \
  --sluice.token=SECRET

# terminal 4: request by SNI; --resolve sends ClientHello server_name=demo.local
#   to the data port
curl -k --resolve demo.local:8000:127.0.0.1 https://demo.local:8000/index.html
# -> it-works-sni
```

### Route authentication

A route can require credentials on the data plane, configured on the server under its route
key -- the key the console shows: the domain, the host pattern as written, `*` for the
catch-all -- or, with a key beginning `*.`, under a host suffix for every host under it:

```properties
# every host under llm.example.com (not the apex), whatever route serves it
sluice.route.auth.[*.llm.example.com].oidc.issuer-uri=https://idp.example.com/realms/main
# the audience of the host the request was routed by (foo.llm.example.com)
sluice.route.auth.[*.llm.example.com].oidc.audiences[0]={host}
# HTTP Basic: user name = password
sluice.route.auth.[admin.example.com].basic.alice={bcrypt}$2a$10$...
# Authorization: Bearer <token>
sluice.route.auth.[api.example.com].bearer[0]={sha256}9f86d081884c7d65...
# an API token header
sluice.route.auth.[api.example.com].api-token[0]={sha256}...
# Authorization: Bearer <JWT> issued by an OpenID Provider
sluice.route.auth.[api.example.com].oidc.issuer-uri=https://idp.example.com/realms/main
sluice.route.auth.[api.example.com].oidc.audiences[0]=api://example
```

The credentials can live in a file of their own, imported at startup
(`spring.config.additional-location` or `spring.config.import`):

```properties
# /etc/sluice/route-auth.properties
sluice.route.auth.[admin.example.com].basic.alice={bcrypt}$2a$10$...
```

```console
docker run --rm --pull always --name sluice-server -p 8000:8000 -p 8001:8001 -p 8081:8081 \
  -v /etc/sluice:/etc/sluice:ro \
  -e sluice.token=SECRET \
  -e spring.config.additional-location=optional:file:/etc/sluice/route-auth.properties \
  ghcr.io/making/sluice/sluice-server:native
```

| Property (under `sluice.route.auth.[<route key>]`) | Default | Description |
|---|---|---|
| `basic.<user>` | - | HTTP Basic users and their passwords |
| `bearer[n]` | - | tokens accepted as `Authorization: Bearer <token>` |
| `api-token[n]` | - | tokens accepted in the API token header |
| `api-token-header` | `X-API-Token` | the header carrying an API token |
| `realm` | the route key | the realm of the challenges |
| `forward-credentials` | `false` | relay the credential headers to the upstream; by default they are removed |
| `allow-preflight` | `false` | let a CORS preflight (`OPTIONS` with `Access-Control-Request-Method`) pass without credentials: browsers send none on it |
| `enabled` | `true` | whether the entry requires credentials; `false` exempts its key instead (also from a broader suffix) and names none |
| `oidc.issuer-uri` | - | the OpenID Provider whose access tokens are accepted as `Authorization: Bearer <JWT>`; its keys are found through `<issuer-uri>/.well-known/openid-configuration`, and a token's `iss` must equal it |
| `oidc.audiences[n]` | - (required without `oidc.client-id`) | a token's `aud` must hold one of them; `{host}` names the host the request was routed by (port dropped, lowercased), so one suffix policy checks each host's own audience; none = no access token accepted (a route signing browsers in only) |
| `oidc.jws-algorithms[n]` | `RS256` | signature algorithms accepted, of access tokens and ID tokens: `RS256/384/512`, `ES256/384/512`, `PS256/384/512` |
| `oidc.claims.<claim>[n]` | - | further claims a token, or a signed-in user's ID token, must carry: one of the values, `*` matching any run of characters (e.g. `oidc.claims.email[0]=*@example.com`); a list claim (`groups`) must hold one of them |
| `oidc.clock-skew` | `60s` | leeway of `exp` / `nbf` |
| `oidc.client-id` | - | sign browsers in as this client of the provider; see "Browser sign-in" |
| `oidc.client-secret` | - | the client's secret; none = a public client (PKCE only) |
| `oidc.scopes[n]` | `openid`, `email`, `profile` | scopes of the sign-in; `openid` among them |
| `oidc.session-max-age` | `8h` | how long a browser stays signed in |
| `oidc.headers.<header>` | - | a header telling the upstream a claim of the signed-in user's ID token (e.g. `oidc.headers.X-Forwarded-Email=email`); what the client sent of it is removed |

- A route can require HTTP Basic, `Bearer` (a static token or an OIDC JWT) or an API token header.
  A request passes with any one credential of its route; otherwise it is answered
  `401` with a `WWW-Authenticate` challenge and never reaches the upstream. The error says
  whether the request carried no credential (`Credentials are required.`) or one the route
  refused (`The credentials presented were refused.`).
- A key beginning `*.` (`*.llm.example.com`) is a host suffix: it applies to every request whose
  routed host ends with that suffix (port dropped, case-insensitive, a trailing dot dropped, one
  label before it at least; the apex is not covered), whatever route -- literal host or
  `host-pattern` -- serves it. The route's literal host and its exact route key come first; `*`
  alone stays the catch-all route's key. A request without a `Host`/`:authority` to a route with
  no literal host is refused when any suffix policy is configured.
- `enabled=false` exempts its key instead: `sluice.route.auth.[console.llm.example.com].enabled=false`
  leaves that host open even when `*.llm.example.com` protects the rest, and a more specific
  exempt suffix (`*.internal.llm.example.com`) beats a broader one. An entry naming both
  credentials and `enabled=false` fails the start.
- `Authorization` and the API token header are removed before relay unless `forward-credentials=true`.
- Secrets carry the id of their encoder (`{bcrypt}`, `{pbkdf2}`, `{noop}`, `{sha256}`). Use `sha256`
  for high-entropy tokens; bcrypt and pbkdf2 are slow by design.
- OIDC keys are loaded from the provider and refreshed in the background. While they are not loaded,
  JWTs are answered `503` and never pass unchecked.
- Only requests the data plane reads are checked: a TLS passthrough or non-HTTP connection to such a
  route is closed unrelayed.
- Refusals are logged with their reason. Full behavior, limits and the logs: [.kb/route-auth.md](.kb/route-auth.md).

#### Browser sign-in (OIDC)

With `oidc.client-id` a route signs browsers in through its OpenID Provider (authorization code
flow with PKCE), as oauth2-proxy or Traefik's OIDC middleware do, per route:

```properties
sluice.route.auth.[app.example.com].oidc.issuer-uri=https://idp.example.com/realms/main
sluice.route.auth.[app.example.com].oidc.client-id=sluice-app
sluice.route.auth.[app.example.com].oidc.client-secret=${APP_CLIENT_SECRET}
# who may pass once signed in
sluice.route.auth.[app.example.com].oidc.claims.email[0]=*@example.com
# tell the upstream who signed in
sluice.route.auth.[app.example.com].oidc.headers.X-Forwarded-Email=email
# the same on every node: the cookies are sealed with it
sluice.route.session-secret=${SLUICE_SESSION_SECRET}
```

- Register `https://<host>/.sluice/oauth2/callback` as a redirect URI of the client, one per host
  the route serves (a host pattern or suffix key: each host), and `https://<host>/` as its post-logout
  redirect URI. `<host>` is the host the browser addresses, with its port when not 443 (e.g.
  `https://app.example.com:8443/.sluice/oauth2/callback`); the path is fixed.
- A browser's navigation (`GET` / `HEAD` accepting `text/html`, no XHR or `fetch`) without a
  session is redirected to the provider and comes back to the page it asked for. Any other request
  without one is answered `401` (`WWW-Authenticate: OIDC realm=...`, plus the route's other
  schemes): APIs behind the same route keep using `Bearer` tokens (`oidc.audiences`).
- The session is an encrypted cookie (`__Host-sluice-session`, `Secure`, `HttpOnly`,
  `SameSite=Lax`) holding the ID token claims the route reads, no store behind it: any node with
  the same `sluice.route.session-secret` accepts it. Past `session-max-age` the browser signs in
  anew; nothing is refreshed in between.
- A signed-in user whose claims do not match `oidc.claims` gets `403`, not another redirect.
- The sign-in's cookies are removed from `Cookie` before relay (the other cookies are kept), and
  the `oidc.headers` the client sent are replaced. A WebSocket opened from the page carries the
  session cookie and passes.
- `/.sluice/oauth2/sign-out` removes the session and ends the provider's session when its
  discovery names an `end_session_endpoint`.
- The sign-in needs https as the client sees it: TLS terminated by the data plane, or a trusted
  proxy (`trusted-proxy-cidrs`) stating `X-Forwarded-Proto: https`. Over plaintext it is answered
  `403`.

### Filters

A route served by `sluice-client` can pass filters, which see and change its HTTP/1.1 requests and responses, bodies included, before they enter the tunnel. Use them to read what passes (the token usage of an LLM API) or to change it (a header, a redacted body), when no gateway is worth running beside the upstream. They are set per route, with settings per use.

```properties
sluice.client.upstream[0].host=llm.example.com
sluice.client.upstream[0].target=https://api.anthropic.com
sluice.client.upstream[0].rewrite-host=true
# a built-in
sluice.client.upstream[0].filters[0].name=llm-usage

# a filter of your own: a proxy-wasm plugin defined once, by name ...
sluice.client.filters.mask.plugin=https://plugins.example.com/mask.wasm
sluice.client.filters.mask.sha256=9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08
sluice.client.filters.mask.configuration={"mask":"****"}
# ... and used by routes, each with its own settings over those
sluice.client.upstream[1].host=app.example.com
sluice.client.upstream[1].target=http://127.0.0.1:3000
sluice.client.upstream[1].filters[0].name=mask
sluice.client.upstream[1].filters[0].paths=/api/*
sluice.client.upstream[1].filters[0].fail-closed=true
```

- A filtered route is `force-http1`, with no need to set it: browsers are served over HTTP/1.1, and an h2-only client (h2c with prior knowledge, gRPC) gets `421`. It cannot be `tls-passthrough`, have a `listen-port` or a `tcp://` target; bytes the server relays verbatim to it are refused.
- `h2c` is removed from `Upgrade` on every request of a filtered route, on paths outside a filter's `paths` too: h2 past the `101` would pass the filters on that connection. The upstream answers an ordinary request, or switches to another upgrade offered beside it. What follows a `101` (a WebSocket) or a `CONNECT`'s 2xx is not filtered.
- Filters run in order on a request, in reverse on its response. Routes sharing a target keep their own filters.
- `llm-usage` counts the tokens of the OpenAI compatible APIs and the Anthropic API from their JSON and SSE responses, by exact path (the `/v1` prefix aside: `/chat/completions` counts as `/v1/chat/completions`), without holding them; `args.include-usage=true` adds `stream_options.include_usage` to OpenAI streaming requests, without which they report nothing. It can also persist a detail record per request and a daily aggregate into a GemFire for gRPC cluster (`sluice.client.llm-usage.sink=gemfire`), through a bounded queue that never delays the tunnel; a `host-pattern` route records the host the request carried, not the pattern. See [.kb/metrics.md](.kb/metrics.md) and [.kb/llm-usage.md](.kb/llm-usage.md).
- `llm-guard` limits the requests of the same APIs: the models in `args.models` (exact, or a prefix ending in `*`), `max_tokens` / `max_completion_tokens` / `max_output_tokens` at most `args.max-output-tokens` (absent is past it). A request past them, streaming or not, is answered `400` in the API's error format and never reaches the upstream; `args.over-max-output-tokens=lower` lowers the value to the ceiling instead. A body it cannot read (encoded, not one JSON object, past `max-body`) is refused, and so is it failing. Other paths pass, `/v1/messages/batches` among them, unless `args.other-paths` lists those that may: the rest get `403`.
- `concurrency` holds a route's requests in flight at `args.max` (required, > 0), answering those past it `429` with `Retry-After: <args.retry-after>` (seconds, `1`) and a short text body in the upstream's place: the refused request never reaches the upstream, and its connection ends as after any local answer. The count is the route's, shared by its upstream entries (weights); two uses on one route naming different `max` stop the client's start. `paths` limits what is counted (unset = every request). It is exact while one client process serves the route: two clients each count their own. The server relays the `429` as an ordinary response, so its access log shows none; the client's meters do. As every filter it makes the route `force-http1`, so an h2-only client gets `421`.
- `headers` sets, adds and removes request and response headers, by args `<request|response>.<set|add|remove>.<header>`: `args[request.set.x-api-key]=${ANTHROPIC_API_KEY}` gives the upstream a credential the tunnel's users never hold, `args[response.remove.server]=true` hides what the upstream sends. An edit of the framing, of `Host` or with a control character stops the start.
- `cors` answers the CORS preflights of the origins in `args.allowed-origins` (exact, or `*`) and gives their responses the CORS headers, the upstream's replaced; another origin's pass as they are. Settings: `allowed-methods` (`GET,HEAD,POST`), `allowed-headers`, `exposed-headers`, `allow-credentials`, `max-age`. Behind route auth, preflights need `allow-preflight=true` on the server to reach it.
- `compression`, placed first, decodes a gzip or deflate response for the filters after it, and compresses what they leave with gzip for a client that takes it; alone, it compresses what an upstream sends uncompressed. It sets `Accept-Encoding` towards the upstream, so `llm-usage` and plugins after it read a compressed upstream's responses. A stream (SSE) is flushed per read. Settings: `types` (text, JSON, XML, JavaScript, SVG, ...), `min-length` (`1KB`), `level` (`6`), `max-ratio` (`100`). Brotli and zstd responses pass undecoded.
- `redact` replaces what text bodies match as they stream: `args.<rule>.literal` (any text) or `args.<rule>.regex` (a Java regex of a bounded match: `{1,64}`, not `+` or `*`; at most 4096 bytes), by `args.<rule>.replacement` (`[REDACTED]`). Settings: `side` (`response`, `request`, `both`), `types` (text, JSON, NDJSON). Only what may begin a match waits for the next read, so a stream (SSE) stays live. A compressed body passes as it came, counted: put `compression` before it.
- Custom filters: a [proxy-wasm plugin](proxy-wasm-plugins.md), compiled by wasmtime inside the client and needing no build of it, or in a custom build a bean implementing `UpstreamFilterFactory`, cheaper still as nothing is copied into a plugin's memory or called through its ABI. Both are used by name as above.
- A plugin can be written in Rust or in Lisp. For Lisp, download the binary or the executable JAR of [rontolisp](https://github.com/making/rontolisp/releases/tag/0.1.0-SNAPSHOT) and build it with that: [the steps](proxy-wasm-plugins.md#in-lisp).

Details: [.kb/client-filters.md](.kb/client-filters.md).

## Cluster

### Scale-out

Run N server nodes: every client keeps one tunnel stream to every node, so each node holds
the full route table locally -- no shared store, no inter-node hop.

Deployment requirements (independent of the front end):

- each node's control plane is reachable from clients at its own address (per-node URL)
- data plane connections may land on any node (plain L4 balancing is enough)

```
# terminal 1/2: two nodes sharing one membership list and token
java -jar sluice-server/target/sluice-server-0.0.1-SNAPSHOT-exec.jar \
  --sluice.token=SECRET --sluice.node.id=node-1 \
  --spring.grpc.server.port=8101 --sluice.data-port=8100 --server.port=18180 \
  --sluice.cluster.nodes=node-1=grpc://127.0.0.1:8101,node-2=grpc://127.0.0.1:8201
java -jar sluice-server/target/sluice-server-0.0.1-SNAPSHOT-exec.jar \
  --sluice.token=SECRET --sluice.node.id=node-2 \
  --spring.grpc.server.port=8201 --sluice.data-port=8200 --server.port=18181 \
  --sluice.cluster.nodes=node-1=grpc://127.0.0.1:8101,node-2=grpc://127.0.0.1:8201

# terminal 3: client -- server-url is only the bootstrap; the node list is learned
# via ListNodes and one stream is opened per node
java -jar sluice-client/target/sluice-client-0.0.1-SNAPSHOT-exec.jar \
  --sluice.server-url=grpc://127.0.0.1:8101 --sluice.client.id=client-1 \
  '--sluice.client.upstream[0]'.host=demo.local \
  '--sluice.client.upstream[0]'.target=http://127.0.0.1:31080 \
  --sluice.token=SECRET

# terminal 4: either node serves the route
curl -H 'Host: demo.local' http://127.0.0.1:8100/
curl -H 'Host: demo.local' http://127.0.0.1:8200/
```

```mermaid
flowchart LR
    browser["browser"]

    subgraph lb["L4 balancer / DNS"]
        vip["data plane :any node"]
    end

    subgraph sa["sluice-server node-1"]
        direction TB
        dpsa["DataProxyServer :8100"]
    end

    subgraph sb["sluice-server node-2"]
        direction TB
        dpsb["DataProxyServer :8200"]
    end

    subgraph client["sluice-client"]
        tc["TunnelClient<br/>(one stream per node,<br/>membership watch)"]
        lc["LocalConnector"]
    end

    upstream["upstream :3000"]

    browser -- "data plane, any node" --> vip
    vip -- ":8100" --> dpsa
    vip -- ":8200" --> dpsb

    tc <-. "stream node-1<br/>CONNECT / DATA / ADVERTISE" .-> sa
    tc <-. "stream node-2" .-> sb
    sa <-. "MEMBERSHIP_UPDATE / DRAIN" .-> tc
    sb <-. "MEMBERSHIP_UPDATE / DRAIN" .-> tc

    dpsa -- "CONNECT via node-1 stream" --> tc
    dpsb -- "CONNECT via node-2 stream" --> tc
    tc --- lc
    lc -- TCP --> upstream
```

Each node routes with its own full copy of the route table (every client advertises to
every node), so the data plane never hops between nodes.

Behavior:

- membership: `sluice.cluster.nodes` lists the members as `nodeId=publicUrl` entries (the
  local node is always included). It is pushed to every client once it advertised and whenever it
  changes (`MEMBERSHIP_UPDATE` frame); the client opens/closes per-node streams accordingly.
  A node with an empty public url is reachable at the address the client bootstrapped with
- bootstrap: the client asks `sluice.server-url` for the node list (`ListNodes`) and opens
  its streams at the public urls only, so the bootstrap may be a load balancer over any
  node. It is asked again while no stream is up. Each public url must reach its own node
  (a client warns when a stream reaches another one)
- routing: a domain (or listen port) claimed by several clients is served by the one with
  the smallest `sluice.client.id` -- deterministically on every node, since every node sees
  every client -- unless `sluice.http-load-balance` / `sluice.tcp-load-balance` say
  otherwise. Clients that each carry a weight for it (an upstream's `weight`; a wicket's
  route, its `instances`) share it by their weights whatever those say: each node sends a
  request to the one with the fewest requests in flight for its weight, those tied taking
  turns by smooth weighted round robin (weights 2 and 1, none in flight: the first, the
  second, the first, and again), every request of an HTTP/1.1 connection and every h2
  stream picked anew (no session affinity). A request is in flight from its pick to its
  response's end, a connection relayed verbatim (an upgrade, TLS passthrough, a tcp route)
  for its life, so a client whose share is full -- its instances busy or held by another
  app -- passes its turn while another has room. One of them carrying none puts the domain
  back to the setting. Details and measurements:
  [.kb/load-balancing.md](.kb/load-balancing.md). A smaller id takes over a bound listen
  port on advertise; a larger id gets the port rejected and retries on the same stream. A
  port whose owner leaves is bound for the next smallest id serving it
- lifecycle: readiness (`/actuator/health/readiness`) is DOWN for `sluice.cluster.warmup`
  after start (clients connect first) and while draining. On shutdown the node sends a
  `DRAIN` frame, waits up to `sluice.cluster.drain-grace` for in-flight virtual connections
  to finish, then closes the streams. Clients keep their other nodes' streams and retry the
  drained node with backoff
- configuration: cluster mode refuses to start without an explicit `sluice.token` /
  `sluice.token-file` (per-node random tokens would break clients connected to every node)
- observability: every server metric carries a `node` common tag; the client health details show
  the per-node stream states

Without `sluice.cluster.nodes` the server runs single-node and nothing above applies
(`ListNodes` returns just the node itself).

### TLS control plane

The control plane can serve TLS (`spring.grpc.server.ssl.bundle`), so a front end routes
per node by SNI without terminating TLS. Compared with the plaintext cluster above, only the
configuration differs:

```
# self-signed cert for the gRPC control plane
openssl req -x509 -newkey rsa:2048 -keyout grpc-key.pem -out grpc-cert.pem -days 1 -nodes -subj /CN=localhost

# terminal 1/2: same cluster as above, plus the TLS bundle on every node
java -jar sluice-server/target/sluice-server-0.0.1-SNAPSHOT-exec.jar \
  --sluice.token=SECRET --sluice.node.id=node-1 \
  --spring.grpc.server.port=8101 --sluice.data-port=8100 --server.port=18180 \
  --sluice.cluster.nodes=node-1=grpcs://127.0.0.1:8101,node-2=grpcs://127.0.0.1:8201 \
  --spring.grpc.server.ssl.bundle=grpc-control \
  --spring.ssl.bundle.pem.grpc-control.keystore.certificate=file:grpc-cert.pem \
  --spring.ssl.bundle.pem.grpc-control.keystore.private-key=file:grpc-key.pem
java -jar sluice-server/target/sluice-server-0.0.1-SNAPSHOT-exec.jar \
  --sluice.token=SECRET --sluice.node.id=node-2 \
  --spring.grpc.server.port=8201 --sluice.data-port=8200 --server.port=18181 \
  --sluice.cluster.nodes=node-1=grpcs://127.0.0.1:8101,node-2=grpcs://127.0.0.1:8201 \
  --spring.grpc.server.ssl.bundle=grpc-control \
  --spring.ssl.bundle.pem.grpc-control.keystore.certificate=file:grpc-cert.pem \
  --spring.ssl.bundle.pem.grpc-control.keystore.private-key=file:grpc-key.pem

# terminal 3: client -- grpcs:// bootstrap, insecure trusts the self-signed cert;
# membership URLs (grpcs://) are dialed with the same setting
java -jar sluice-client/target/sluice-client-0.0.1-SNAPSHOT-exec.jar \
  --sluice.server-url=grpcs://127.0.0.1:8101 --sluice.insecure=true --sluice.client.id=client-1 \
  '--sluice.client.upstream[0]'.host=demo.local \
  '--sluice.client.upstream[0]'.target=http://127.0.0.1:31080 \
  --sluice.token=SECRET

# terminal 4: both nodes serve over their TLS control planes
curl -H 'Host: demo.local' http://127.0.0.1:8100/
curl -H 'Host: demo.local' http://127.0.0.1:8200/

# the control plane negotiates h2 via ALPN
echo | openssl s_client -connect 127.0.0.1:8101 -alpn h2 2>/dev/null | grep 'ALPN protocol'
```

### Mutual TLS (server <-> client)

The server requires a client certificate (`client-auth=REQUIRE`) and the client presents one
from an SSL bundle (`sluice.tls-bundle`); no `sluice.insecure` needed. Client certificates can
also be issued from the console; see "Client certificate issuance". Example with a local CA:

```sh
# a private CA and two leaf certificates signed by it
openssl req -x509 -newkey rsa:2048 -nodes -keyout ca-key.pem -out ca.pem \
  -days 3650 -subj /CN=sluice-ca -addext basicConstraints=critical,CA:TRUE
openssl req -newkey rsa:2048 -nodes -keyout server-key.pem -out server.csr -subj /CN=localhost
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -days 3650 \
  -extfile <(printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n') -out server-cert.pem
openssl req -newkey rsa:2048 -nodes -keyout client-key.pem -out client.csr -subj /CN=sluice-client
openssl x509 -req -in client.csr -CA ca.pem -CAkey ca-key.pem -days 3650 -out client-cert.pem
openssl verify -CAfile ca.pem server-cert.pem client-cert.pem
```

```sh
# server: terminate TLS on the control plane and require client certificates
java -jar sluice-server/target/sluice-server-0.0.1-SNAPSHOT-exec.jar \
  --sluice.token=SECRET --spring.grpc.server.port=8001 --sluice.data-port=8000 \
  --spring.grpc.server.ssl.bundle=grpc-control \
  --spring.grpc.server.ssl.client-auth=REQUIRE \
  --spring.ssl.bundle.pem.grpc-control.keystore.certificate=file:server-cert.pem \
  --spring.ssl.bundle.pem.grpc-control.keystore.private-key=file:server-key.pem \
  --spring.ssl.bundle.pem.grpc-control.truststore.certificate=file:ca.pem

# client: keystore = the client certificate, truststore = the CA that signed the server cert
java -jar sluice-client/target/sluice-client-0.0.1-SNAPSHOT-exec.jar \
  --sluice.server-url=grpcs://127.0.0.1:8001 --sluice.tls-bundle=grpc-client --sluice.client.id=client-1 \
  '--sluice.client.upstream[0]'.host=demo.local \
  '--sluice.client.upstream[0]'.target=http://127.0.0.1:31080 \
  --spring.ssl.bundle.pem.grpc-client.keystore.certificate=file:client-cert.pem \
  --spring.ssl.bundle.pem.grpc-client.keystore.private-key=file:client-key.pem \
  --spring.ssl.bundle.pem.grpc-client.truststore.certificate=file:ca.pem \
  --sluice.token=SECRET
```

The client bundle is applied to every node connection (the bootstrap and the membership
`grpcs://` URLs alike). `client-auth` also accepts `OPTIONAL` / `WANT` / `NONE`.


## Operations

### Connection limits

Everything a peer can hold on the server or the client is bounded. Defaults are derived
from the max heap or fixed; the effective connection limits are logged at startup
(`data plane connection limit` / `upstream connection limit`) and exported as gauges.
Properties are listed under "Configuration (server)" / "Configuration (client)".

- Connections: the data port and every tcp route port share `sluice.limits.max-connections`
  and `sluice.limits.connection-memory`, taken at accept; a connection beyond either is
  closed unread. Each connection reserves 293KiB, an h2 connection 711KiB more, each
  further upstream connection of an h2 connection 552KiB (and a slot). Unset, the limit is
  `max(1, (max heap / 2 - h2 queue budget - tunnel budget - overflow x 256KiB) / 293KiB)`:
  529 connections for a 409MiB heap (or 154 h2 connections with one upstream connection
  each), 5361 for 4GiB. The client: `max(1, (max heap / 2 - tunnel budget) / 293KiB)`;
  a `CONNECT` beyond it gets an ERROR and the server closes the public connection.
- Overflow: up to `sluice.limits.overflow-connections` (8) data port connections past the
  limit are answered `503` with `Retry-After` instead of closed, within
  `overflow-timeout` (5s). tcp route ports and TLS passthrough have no overflow.
- Per source address: `max-connections-per-address` and the per-address tunnel limits are
  off by default, since behind an SNAT front end without the PROXY protocol every
  connection carries the front end's address.
- Head: `head-timeout` (10s) is one deadline for the PROXY header, TLS handshake and
  request head together, so a peer dripping its head is cut too.
- Idle: `idle-timeout` (60s) closes an HTTP connection idle between requests. Behind a front
  end that reuses its connections, set it above the front end's idle timeout.
- Stall: `stall-timeout` (60s) closes an HTTP connection whose client does not read its
  response or send the request body it owes, at less than `stall-min-bytes` (16KB) per
  timeout. Waiting for the upstream never counts. A client streaming small pieces slowly (a
  gRPC client stream) is cut too: set `stall-min-bytes=1B` or raise the timeout.
- Verbatim: TLS passthrough, tcp routes, hostless and upgraded (WebSocket) connections are
  bounded only by the verbatim idle timeout, off by default: set
  `sluice.client.upstream[n].verbatim-idle-timeout` per route, or
  `sluice.limits.verbatim-idle-timeout` for every route without one. Until then a quiet
  peer holds its slot.
- Vanished peers: TCP keepalive on every data plane and upstream socket
  (`tcp-keep-alive`, 60s idle, then 3 probes 10s apart) ends connections whose peer is
  gone without a FIN or reset.
- Half-closed clients: an HTTP client that ended its side while a response is owed is
  probed (`100 Continue` on HTTP/1.1, PING on h2) after `half-close-probe-interval` (1s),
  so a gone client releases its upstream connection.
- Tunnel: a peer that stops reading the tunnel stream is cut after
  `tunnel-stall-timeout` (60s, both sides); streams waiting for their first `Advertise`
  are bounded by `advertise-timeout` (10s) and `max-pending-tunnel-streams` (256),
  registered clients by `max-tunnel-sessions` (1024). A stream past a bound fails with
  `RESOURCE_EXHAUSTED` and the client retries with its backoff.
- Rejected connections are logged as rate-limited `type=conn event=reject` access log
  lines and counted in `sluice_data_connections_rejected_total` by `reason`.

Details (overflow handling, reservations, probes, slot release, log throttles):
[.kb/connection-limits.md](.kb/connection-limits.md). Tunnel and h2 buffering:
[.kb/tunnel-flow-control.md](.kb/tunnel-flow-control.md), [.kb/h2-demux.md](.kb/h2-demux.md).

### Client shutdown (drain)

On SIGTERM / SIGINT the client drains before it closes:

- It withdraws its routes on every server node. From then on the server sends new
  connections, the next request of an HTTP/1.1 keep-alive connection, the next stream of
  an h2 connection and new tcp route connections to the other clients serving the route;
  a listen port it owned is bound for the next smallest id serving it. The console shows
  the client as `Draining`.
- The connections open on it keep relaying until they end. Once none is left on a node,
  the node acknowledges the withdrawal and the client ends that stream.
- After `sluice.client.drain-grace` (20s) the connections still open are closed and logged
  (`drain grace PT20S expired; closing N open connection(s)`). `0` closes at once.
- Connections that hold the drain: in-flight requests and WebSocket / TLS passthrough / tcp
  route connections. An idle keep-alive or h2 connection whose last request went through
  this client does not: the server closes its upstream connection on this client once no
  request is in flight on it, and keeps the client's connection open.
- A route served by this client alone answers `503` from the withdrawal on, rather than
  accepting requests the grace may cut.
- A second SIGTERM / SIGINT during the drain closes at once.
- A server predating the drain keeps routing to the client; the client then closes that
  node's stream at once, as before.

`docker compose stop` (and `up -d` replacing a container) sends SIGKILL 10s after SIGTERM:
set `stop_grace_period` above `drain-grace`, e.g. `30s` for the default. On Kubernetes,
`terminationGracePeriodSeconds` (30s by default) bounds it the same way.

```yaml
services:
  sluice-client:
    image: ghcr.io/making/sluice/sluice-client:native
    stop_grace_period: 30s
```

### gRPC keepalive

The tunnel is one long-lived gRPC stream; NAT / load balancers silently drop idle
connections, so both sides keep it warm with HTTP/2 pings and the server-side values are
set explicitly in `sluice-server/src/main/resources/application.properties`:

| Setting | Value | Reason |
|---|---|---|
| server `spring.grpc.server.keepalive.time` / `spring.grpc.server.keepalive.timeout` | `30s` / `10s` | the server pings clients and reaps dead ones (session and routes released ~40s after silent death) |
| server `spring.grpc.server.keepalive.permit.time` / `spring.grpc.server.keepalive.permit.without-calls` | `10s` / `true` | client pings every 30s; grpc's default permit (5m) risks `GOAWAY TOO_MANY_PINGS` |
| client `sluice.keep-alive-time` / `sluice.keep-alive-timeout` | `30s` / `10s` | pings keep NAT mappings alive; an unanswered ping tears the channel down and the reconnect backoff (ceiling 1s..30s, jittered) takes over |

Application-level `KEEPALIVE` frames are not sent: the gRPC (HTTP/2) ping already
provides liveness. The frame type stays in the proto for future use and is handled as a
no-op on both sides.

### Health / metrics

- server `GET /actuator/health` - liveness, UP while the process lives; details `clients`
  (connected tunnel clients) and `draining`. `/actuator/health/readiness` is DOWN during the
  cluster warmup window and while draining (see "Cluster")
- client `GET /actuator/health` (port 9001) - UP while at least one per-node tunnel stream is
  established; the `tunnel` detail shows the connection state and `nodes` each node's stream state
- `GET /actuator/prometheus` - JVM metrics plus the `sluice_*` meters (the server's tagged with `node`):
  - tunnel: `sluice_tunnel_bytes_total` (by route), `sluice_tunnel_sessions`, window / credit / budget / stall meters (`sluice_tunnel_window_updates_total`, `sluice_tunnel_budget_used_bytes`, `sluice_tunnel_stall_seconds`, ...), refused streams (`sluice_tunnel_streams_refused_total`)
  - client: `sluice_connections_active`, `sluice_reconnect_total`, `sluice_advertise_rejected_total`, `sluice_connections_limit` / `_admitted` / `_rejected_total`
  - data plane (server): `sluice_data_connections_limit` / `_admitted` / `_rejected_total` (`reason`), memory, overflow and timeout counters
  - h2 demux (server): `sluice_h2demux_*` (bytes held, budget, withheld windows, refused / reset streams by `reason`)

  Every meter with its tags: [.kb/metrics.md](.kb/metrics.md).

#### Grafana dashboard

`dashboards/sluice.json` is a Grafana dashboard over these metrics, one JSON for the
server and the clients: rows for the tunnel, the data plane and the h2 demux (server), the
client's upstream connections, and JVM / process basics; a panel of the other app shows no
data. Variables, each narrowed by the ones before it: `datasource` (Prometheus), `app`
(the apps exposing `sluice_tunnel_window_updates_total`) and `cluster`, then `instance`,
`namespace`, `pod` and `route`, multi-select. Every query selects
`{app=~"$app", cluster=~"$cluster", instance=~"$instance", namespace=~"$namespace", pod=~"$pod"}`,
so the series must carry `app`, `cluster`, `namespace` and `pod` (`instance` is the scrape
target's). The apps do not add them (the server tags its meters with `node` only): attach
them in the scrape configuration, e.g. statically:

```yaml
scrape_configs:
- job_name: sluice
  metrics_path: /actuator/prometheus
  static_configs:
  - targets: [ "sluice-server:8081" ]
    labels: { app: sluice-server, cluster: prod, namespace: sluice, pod: sluice-server-0 }
  - targets: [ "sluice-client:9001" ]
    labels: { app: sluice-client, cluster: prod, namespace: demo, pod: sluice-client-0 }
```

Import it from the Grafana UI (Dashboards > New > Import), or provision it with a file
provider pointing at a directory holding the JSON. The native server image
exports no GC pause timer, so its GC panel shows only the overhead.

### Console

`http://<server>:8081/console` (the actuator port) shows the live state of one node: the
public listeners, connected clients with their build, upstreams and traffic, the http / tcp route
tables with the client each route resolves to, the cluster membership and the effective
settings. A "Find a route" box tells which client serves a given Host header without
touching load balancing state. The page refreshes every 2s.

Each client row shows the build the client (Java client or wicket) announced in its
`Advertise`: implementation, version and short commit, with the full commit and build time on
hover. A client that predates build reporting shows `Unknown (older build)`; the gauge
`sluice_tunnel_sessions_build_unknown` counts them per node.
The server logs each client's build at its first `Advertise`; the Java client logs the server's
build when its stream comes up.

#### Live access log

`/console/access-log` shows the access log lines of every node of the cluster as they are
logged, filtered by route, kind and node, with pause and follow. Behind a load balancer each
request is logged by one node only; the nodes feed their lines to `sluice-flume`, a small
gRPC server collecting them in memory while someone watches, and the console of any node
shows them all, with the flume's build (version and commit). Without a viewer the nodes send
nothing, unless the flume exports them over OTLP/HTTP (`--otlp-endpoint`, the same `.kb`
file); without `sluice.live-log.url` the feature is off.

```text
cargo build --release --manifest-path sluice-flume/Cargo.toml   # needs protoc
sluice-flume/target/release/sluice-flume --token FLUME_SECRET   # grpc://0.0.0.0:8002

# every node
java -jar sluice-server/target/sluice-server-0.0.1-SNAPSHOT-exec.jar --sluice.token=SECRET \
  --sluice.live-log.url=grpc://127.0.0.1:8002 --sluice.live-log.token=FLUME_SECRET
```

A node queues at most 4096 lines for the flume and drops (and counts) the rest, never
holding a request back; the page shows the lines missed and the nodes disconnected (for an hour: the flume's `--forget-after`). A
browser reconnecting, to any node, resumes after the last line it showed. The server starts
and serves with the flume down. A wicket feeds the flume too (`--flume`): the requests it
answered (`response`) and its guests' output (`stdout`, `stderr`), each naming its
instance, which the cf-api turns into the apps' `cf logs` by the wicket that fed each (its own lines go round the flume too, so its instances hold one log); a Firecracker wicket its VMs'
output, each line naming its VM. Topology, drops, ordering, wickets, OTLP export
(`--otlp-endpoint`: every line to a collector as OTLP/HTTP logs; `--otlp-format
traefik-json` writes Traefik's JSON access log for the HTTP lines) and proxy settings:
[.kb/live-access-log.md](.kb/live-access-log.md).

#### Client certificate issuance

With a CA configured, the console issues client certificates for the mTLS control plane:
the `Client certificate` panel links to `/console/certificates`, where a common name and
validity produce a zip download with three PEM files -- `<name>.crt.pem`,
`<name>.key.pem` (PKCS#8) and `ca.crt.pem` -- mapping one to one onto the
`sluice.tls-bundle` keystore / private-key / truststore properties. No server restart is
needed -- the control plane truststore already pins the CA:

```properties
# sluice.ca-bundle=console-ca
# spring.ssl.bundle.pem.console-ca.keystore.private-key=file:ca-key.pem
# spring.ssl.bundle.pem.console-ca.keystore.certificate=ca.pem
```

The panel and the page are read-only until `sluice.ca-bundle` is set. Keys are created on
the server at issuance time (no CSR handling); revocation and renewal are out of scope.

#### Console authentication

The console requires a signed-in user; the actuator endpoints and the console static
assets stay open. The mechanism is `sluice.console.auth.type`:

- `simple` (default): form login with `spring.security.user.name` /
  `spring.security.user.password` (prefixed with the `{id}` of its encoder, e.g. `{noop}` /
  `{bcrypt}`; see "Route authentication" for the ids), e.g.
  `docker run ... -e SPRING_SECURITY_USER_NAME=admin -e SPRING_SECURITY_USER_PASSWORD='{noop}secret'`
- `oidc`: sign in through an OpenID Provider, configured with the standard
  `spring.security.oauth2.client.*` properties

```properties
# Enable OIDC authentication
sluice.console.auth.type=oidc

# Configure Google as the identity provider
spring.security.oauth2.client.provider.google.issuer-uri=https://accounts.google.com
spring.security.oauth2.client.provider.google.user-name-attribute=email
spring.security.oauth2.client.registration.google.client-id=your-google-client-id
spring.security.oauth2.client.registration.google.client-secret=your-google-client-secret
spring.security.oauth2.client.registration.google.client-name=Google
spring.security.oauth2.client.registration.google.scope=openid,email

# Configure Microsoft Entra ID (formerly Azure AD) as another provider
spring.security.oauth2.client.provider.microsoft-entra-id.issuer-uri=https://sts.windows.net/{tenant-id}/
spring.security.oauth2.client.provider.microsoft-entra-id.user-name-attribute=email
spring.security.oauth2.client.registration.microsoft-entra-id.client-id=your-client-id
spring.security.oauth2.client.registration.microsoft-entra-id.client-secret=your-client-secret
spring.security.oauth2.client.registration.microsoft-entra-id.client-name=Microsoft Entra ID
spring.security.oauth2.client.registration.microsoft-entra-id.scope=openid,email
```

Multiple providers can be configured simultaneously; the login page shows one button per
provider. Register the redirect URI `http://<server>:8081/login/oauth2/code/<registration-id>`
at the provider (e.g. `.../login/oauth2/code/google` for the configuration above).

Signing out of the console also ends the session at the provider (RP-initiated logout) when
its discovery document advertises an `end_session_endpoint`; register
`http://<server>:8081/login?logout` as the post-logout redirect URI. Providers without one
(e.g. Google) end only the console session.

## Behavior notes

- The data plane relays raw bytes. With `rewrite-host=true` (a client upstream option, see [Configuration (client)](#configuration-client)) the authority (`Host` / `:authority`) is rewritten on every request of the connection, both HTTP/1.1 and h2; upgraded connections (WebSocket, h2c upgrade, CONNECT) are rewritten up to the protocol switch.
- Every HTTP request relayed (HTTP/1.1 and h2, plaintext and TLS-terminated) carries the forwarding headers, so an upstream reached in plaintext builds redirects to the URL the client used: `X-Forwarded-Proto` (`https` when the data plane terminated TLS, else `http`), `X-Forwarded-Host` (the `Host` / `:authority` the client sent, before `rewrite-host`), `X-Forwarded-Port` (the port of that host, else 443 / 80) and `X-Forwarded-For` (the peer appended). From a peer outside `trusted-proxy-cidrs`, what the client sent of `X-Forwarded-Proto` / `-Host` / `-Port` / `-Prefix` and `Forwarded` is dropped; a trusted proxy's values are kept and only the missing ones added. A TLS-terminating load balancer in front of a plaintext data plane must therefore be listed in `trusted-proxy-cidrs`. Spring Boot upstreams read them with `server.forward-headers-strategy=native` (or `framework`).
- A client's advertisement replaces its routes: a host it advertises no more (a wicket's route with no instance ready, see [its readiness](sluice-wicket-runtime-firecracker/README.md#readiness)) goes to another client serving it, else falls through as a host no client advertises: to a host pattern route, the catch-all, else `503` (no tunnel for the host).
- h2 (plaintext and TLS-terminated) is demultiplexed, not relayed verbatim: every stream is routed by its own `:authority`, access-checked and logged, and flow control, settings and errors are per hop. An upstream's failure ends only the streams it covers, never the client's connection. Details: [.kb/h2-demux.md](.kb/h2-demux.md).
- Malformed HTTP/1.1 requests (request smuggling vectors such as a duplicated `Host`, an invalid `Content-Length` or chunked framing) are not relayed: nothing from the malformed bytes on reaches the upstream, the client gets `400` (unless the upstream already began answering) and the connection is closed. Details: [.kb/http1-relay.md](.kb/http1-relay.md).
- An HTTP/1.1 request whose upstream cannot be reached, or closes the connection before answering, gets `502 Bad Gateway` -- on the first request of an upstream connection; a later one ends the connection unanswered, as the reused upstream connection did, so the client may retry it. Details: [.kb/http1-relay.md](.kb/http1-relay.md).
- Upstream without HTTP/2 support: set `force-http1=true` on the upstream. The data plane's TLS termination then prefers http/1.1 in ALPN for the route, and an h2 stream that still reaches it (a browser coalescing the host onto another host's h2 connection, an h2-only or h2c client) is answered `421 Misdirected Request`, which Chrome and Firefox retry on a new connection. Without it, an `https://` upstream that does not negotiate h2 fails the route's h2 streams with `502` and the client logs a warning naming `force-http1`.

## Configuration (server)

### Ports and token

| Property | Default | Description |
|---|---|---|
| `sluice.data-host` | `0.0.0.0` | bind address of the data plane |
| `sluice.data-port` | `8000` | data plane port |
| `spring.grpc.server.port` | `8001` | gRPC control plane port |
| `server.port` | `8081` | actuator (health / info / prometheus) and the management console (`/console`) |
| `sluice.token` | (unset = auto-generated; the generated token is written to a temporary file whose path is logged) | bearer tokens tunnel clients may carry (`Authorization: Bearer <token>`, constant-time compare): `sluice.token[0..]` or comma separated. A token holding a comma needs the indexed form |
| `sluice.token-file` | - | read the tokens from a file, one per line; used instead of `sluice.token` |

### TLS and PROXY protocol

| Property | Default | Description |
|---|---|---|
| `sluice.data-tls-bundle` | - | SSL bundle name for data plane TLS termination (h2 / http/1.1 via ALPN, `force-http1` flips the preference); unset = plaintext only (TLS connections are served by upstreams with `tls-passthrough=true`) |
| `sluice.ca-bundle` | - | SSL bundle whose keystore holds the CA private key + certificate; enables client certificate issuance in the console (the signed certificates authenticate against the gRPC `client-auth=REQUIRE` truststore, no restart) |
| `sluice.data-proxy-protocol` | `false` | parse the PROXY protocol (v1 / v2) header an SNAT front end prepends on the data port and tcp route ports; its source address is used for access control and the access log. Headerless connections are served, but a tcp route whose server speaks first needs the header. The header is taken from any peer: expose the ports only to the front end. Details: [.kb/proxy-protocol.md](.kb/proxy-protocol.md) |
| `sluice.control-proxy-protocol` | `false` | the same on the gRPC control plane, ahead of its TLS: the source becomes the tunnel session's remote address and the address of the per-address tunnel limits |

### Routing and access control

| Property | Default | Description |
|---|---|---|
| `sluice.http-load-balance` | `smallest-client-id` | target picked when several clients serve the same domain: `smallest-client-id` (deterministic across nodes) / `round-robin` (per node) / `random`; clients each carrying a weight share it by their requests in flight for their weights instead (see [Scale-out](#scale-out)) |
| `sluice.tcp-load-balance` | `smallest-client-id` | target picked for tcp routes when several clients serve the same listen port (same values, weights alike); the listen port bind itself always follows the smallest client id |
| `sluice.tcp-port-range` | (unset = any port) | listen ports a client may claim for tcp routes, comma separated single ports or `min-max` ranges (e.g. `9000-9010,8080`); a port outside the range is not bound |
| `sluice.access-control.allow-cidrs` | (empty = every address) | data plane IP allow list, literal IPv4/IPv6 CIDRs or bare addresses; denied connections get 403 (http routes) or a plain close (tcp routes / TLS passthrough) |
| `sluice.access-control.deny-cidrs` | (empty) | data plane IP deny list, evaluated before any allow list and never overridden |
| `sluice.access-control.trusted-proxy-cidrs` | (empty = the peer address is judged) | peers trusted as proxying load balancers: when the connection peer matches, the rightmost `X-Forwarded-For` entry (the one the proxy appended) is judged instead of the peer address; the LB must be configured to append to the header, client-sent entries stay part of the chain. Its `X-Forwarded-Proto` / `-Host` / `-Port` / `-Prefix` and `Forwarded` also reach the upstream, dropped from any other peer |
| `sluice.route.auth.[<route key>].*` | (none) | credentials the requests of a route must carry; see "Route authentication" |
| `sluice.route.session-secret` | (unset = a random one per start) | the secret the browser sign-in's cookies (session, sign-in state) are encrypted with, a key derived from it per route, at least 32 characters (e.g. `openssl rand -base64 32`). The same on every node: required in cluster mode when a route signs browsers in. Unset on a single node, every restart signs every browser out (WARN at start); changing it does too. Unused without `oidc.client-id` |

### LLM usage storage

`llm-usage` records only with `sluice.client.llm-usage.sink=gemfire`; see
[.kb/llm-usage.md](.kb/llm-usage.md).

| Property | Default | Description |
|---|---|---|
| `sluice.client.llm-usage.sink` | `none` | `none` (the counters only) or `gemfire` |
| `sluice.client.llm-usage.queue-size` | `4096` | records held waiting; a full queue drops and counts |
| `sluice.client.llm-usage.max-age` | `60s` | the oldest a failed batch is retried |
| `sluice.client.llm-usage.max-attempts` | `10` | the most times a failed batch is retried |
| `sluice.client.llm-usage.grace` | `5s` | how long stopping waits for the queue |
| `sluice.client.llm-usage.detail-region` | `sluice_llm_usage` | per-request records |
| `sluice.client.llm-usage.daily-region` | `sluice_llm_usage_daily` | daily aggregates |
| `sluice.client.llm-usage.detail` | `true` | keep the per-request records (the aggregates are always kept) |
| `sluice.client.llm-usage.gemfire.locators` | - | `host:port` locators, tried in order; the servers found by xDS |
| `sluice.client.llm-usage.gemfire.servers` | - | `host:port` servers, when no locator is given |
| `sluice.client.llm-usage.gemfire.ca-pem` / `cert-pem` / `key-pem` / `server-name` | - | TLS: the CA, the client certificate and key (mTLS); `server-name` only when the certificates do not name the addresses (each address is verified as itself otherwise) |
| `sluice.client.llm-usage.gemfire.token` | - | sent as `authorization: Bearer <token>` |
| `sluice.client.llm-usage.gemfire.timeout` | `5s` | the bound on each call, and on a discovery's first answer |

### Limits

| Property | Default | Description |
|---|---|---|
| `sluice.limits.max-connections` | `0` = derived from `connection-memory` | connections open at once over the data port and every tcp route port; see "Connection limits" |
| `sluice.limits.max-connections-per-address` | `0` = no limit beyond `max-connections` | connections open at once from one source address (the PROXY protocol source with `data-proxy-protocol=true`, the socket peer otherwise) |
| `sluice.limits.connection-memory` | `0` = derived from the max heap; unbounded when `max-connections` is set | bytes the data plane's connections may reserve for their worst-case buffering; see "Connection limits" |
| `sluice.limits.overflow-connections` | `8` | data port connections past the connection limit answered `503` at once instead of closed at accept; `0` = every one closed at accept; see "Connection limits" |
| `sluice.limits.overflow-timeout` | `5s` | one deadline from accept for all of an overflow connection (TLS handshake, request head, answer); see "Connection limits" |
| `sluice.limits.overflow-retry-after` | `5s` | the `Retry-After` of the `503` answering an overflow connection, in whole seconds |
| `sluice.limits.head-timeout` | `10s` | one deadline for the whole head phase of a data plane connection (PROXY header, TLS handshake, request head); on plaintext and TLS-terminated HTTP/1.1 it also bounds a later request head left incomplete between requests. With `control-proxy-protocol=true` also the deadline for a control plane connection's PROXY header |
| `sluice.limits.idle-timeout` | `60s` | how long a plaintext or TLS-terminated HTTP connection may idle between requests (h2: with no stream open) before it is closed; see "Connection limits" |
| `sluice.limits.stall-timeout` | `60s` | how long a request or response in flight on a plaintext or TLS-terminated HTTP connection (HTTP/1.1 or h2) may wait on its client without progress before the connection is closed; see "Connection limits" |
| `sluice.limits.stall-min-bytes` | `16KB` | the bytes moved to or from the client that count as progress against `stall-timeout` (`1B`: every byte counts) |
| `sluice.limits.verbatim-idle-timeout` | `0` = off | how long a connection relayed verbatim (TLS passthrough, tcp route, hostless, upgraded HTTP/1.1) may relay no byte in either direction before it is closed, for the routes whose upstream sets no `verbatim-idle-timeout`; see "Connection limits" |
| `sluice.limits.tcp-keep-alive` | `60s` | TCP keepalive idle time of every accepted data plane connection: once it carried nothing for so long, the kernel probes the client every 10s and fails the connection after 3 probes unanswered; whole seconds; `0` = off; see "Connection limits" |
| `sluice.limits.half-close-probe-interval` | `1s` | quiet after which a plaintext or TLS-terminated HTTP connection whose client ended its side, a response owed, gets a probe to learn whether the client is gone: HTTP/1.1 a `100 Continue`, h2 a PING; `0` = off; see "Connection limits" |
| `sluice.limits.h2-queue-budget` | `0` = an eighth of half the max heap | bytes the h2 demux relays may hold, and grant as window, beyond each connection's allowance, shared by all of them; see [.kb/h2-demux.md](.kb/h2-demux.md) |
| `sluice.limits.h2-stream-wait-timeout` | `30s` | how long an h2 stream may wait for a place within its upstream's `SETTINGS_MAX_CONCURRENT_STREAMS`, or for its route's credential check, before it is refused with `REFUSED_STREAM`; `0` = off; see "Connection limits" |
| `sluice.limits.tunnel-budget` | `0` = an eighth of half the max heap | bytes the tunnel connections may buffer past 64KiB each (grown receive windows, queued frames), shared by all of them; twice it (at least 1MiB) is the gRPC flow control window |
| `sluice.limits.tunnel-stall-timeout` | `60s` | how long a tunnel stream may hold frames queued for its client while not ready, the client taking none of them, before the session is failed; `0` = off; see "Connection limits" |
| `sluice.limits.advertise-timeout` | `10s` | how long a tunnel stream may go without the client's first `Advertise` before it is failed with `DEADLINE_EXCEEDED`; see "Connection limits" |
| `sluice.limits.max-pending-tunnel-streams` | `256` | tunnel streams whose client has not sent its first `Advertise` yet, at once; a stream beyond it is failed at once with `RESOURCE_EXHAUSTED`; see "Connection limits" |
| `sluice.limits.max-pending-tunnel-streams-per-address` | `0` = no limit beyond `max-pending-tunnel-streams` | the same from one source address (the gRPC peer; the PROXY protocol source with `control-proxy-protocol=true`) |
| `sluice.limits.max-tunnel-sessions` | `1024` | tunnel clients registered at once on the node (sessions whose client advertised); a stream of a new client id beyond it is failed with `RESOURCE_EXHAUSTED`; see "Connection limits" |
| `sluice.limits.max-tunnel-sessions-per-address` | `0` = no limit beyond `max-tunnel-sessions` | the same from one source address (the gRPC peer; the PROXY protocol source with `control-proxy-protocol=true`) |

### Access log

| Property | Default | Description |
|---|---|---|
| `sluice.access-log.enabled` | `true` | emit access logs to the `sluice.access` logger (logfmt, INFO) |
| `sluice.access-log.types` | `accept,close,reject,request` | comma separated event types: `accept` (connection accept) / `close` (connection close with route, transport, bytes, duration) / `reject` (a connection rejected before it was served, with its reason, in place of its close line) / `request` (every request head -- method, path, HTTP version, the route it resolved to (a host pattern route by the host that matched it, not the pattern), and `userAgent`: the first `User-Agent` value in double quotes, `"` and `\` backslash-escaped and control characters as `\u00XX`, `-` when absent; on plaintext HTTP/1.1 keep-alive connections each request is parsed and routed, so a connection hopping hosts logs one `request` line per request); `connection` is short for `accept,close,reject` |
| `sluice.route.access-log.[<route key>].enabled` | `sluice.access-log.enabled` | emit the lines of the route (route key as for `sluice.route.auth`: the domain, the host pattern as written, `tcp:<port>`, `*` for the catch-all) |
| `sluice.route.access-log.[<route key>].types` | `sluice.access-log.types` | the event types of the route. A `request` line follows its request's route (a keep-alive request rerouted to another host follows that one), a `close` / `reject` line its connection's route once resolved. A data port `accept` line is emitted before routing and follows the server-wide settings, as do its rejects but `reason=h2-limit`; a tcp route port's lines all follow its route's. The console tags a route with such settings `Log: <types>` (`off` for none) |
| `sluice.access-log.rate-limit.enabled` | `true` | rate limit access log lines per line kind, syslog style (as in `rate-limited-logger`) |
| `sluice.access-log.rate-limit.max-rate` | `10` | max lines emitted per line kind (`conn-accept` / `conn-close` / `conn-reject` / `request`) within one period; the line that reaches the limit is still emitted |
| `sluice.access-log.rate-limit.period` | `10s` | rate limit window; lines beyond the limit are counted and one `type=ratelimit` summary line reports the suppressed count when the period rolls over |

### Live access log

| Property | Default | Description |
|---|---|---|
| `sluice.live-log.url` | (empty = off) | the `sluice-flume` the node feeds its access log lines to while someone watches, and the console watches: `grpc://host:port` / `grpcs://host:port`; see "Live access log" |
| `sluice.live-log.token` | - | the flume's bearer token (`--token` of `sluice-flume`) |
| `sluice.live-log.tls-bundle` | - | SSL bundle verifying a `grpcs://` flume (truststore; a keystore is presented for mTLS) |
| `sluice.live-log.insecure` | `false` | skip the verification of a `grpcs://` flume's certificate; `tls-bundle` takes precedence |

### Cluster

| Property | Default | Description |
|---|---|---|
| `sluice.node.id` | hostname | cluster node id (logs, metrics, membership) |
| `sluice.node.public-url` | - | control plane address clients use for this node (e.g. `grpcs://sluice-0.example.com`); empty = reachable at the bootstrap address only |
| `sluice.cluster.nodes` | (empty = single-node) | cluster members, `nodeId=publicUrl` entries; see "Cluster" |
| `sluice.cluster.warmup` | `10s` | readiness stays down this long after start |
| `sluice.cluster.drain-grace` | `10s` | wait for in-flight virtual connections during drain |
| `sluice.cluster.membership-poll` | `10s` | membership re-read interval (pushed to clients on change) |

### Console

| Property | Default | Description |
|---|---|---|
| `sluice.console.auth.type` | `simple` | console authentication: `simple` (form login with `spring.security.user.name` / `spring.security.user.password`) / `oidc` (OpenID Connect via `spring.security.oauth2.client.*`; see "Console authentication") |

## Configuration (client)

### Server connection

| Property | Default | Description |
|---|---|---|
| `sluice.server-url` | - | tunnel server endpoint (`grpc://host:port` / `grpcs://host:port`) |
| `sluice.token` / `sluice.token-file` | - | authentication token |
| `sluice.insecure` | `false` | skip TLS verification of the `grpcs://` control plane and of `https://` upstreams |
| `sluice.tls-bundle` | - | SSL bundle for the `grpcs://` control plane connection: keystore = client certificate (mutual TLS), truststore = CAs to verify the server; takes precedence over `sluice.insecure` |
| `sluice.client.id` | random, once per process | stable client identity sent as `x-sluice-id` on every stream; breaks route / listen-port ties in cluster mode |
| `sluice.keep-alive-time` | `30s` | interval of the gRPC keepalive ping towards the server |
| `sluice.keep-alive-timeout` | `10s` | how long a keepalive ping answer may take before the channel is torn down |
| `sluice.client.drain-grace` | `20s` | on shutdown, how long the connections open keep relaying after the routes were withdrawn; the ones left are closed; `0` = no drain; see "Client shutdown (drain)" |

### Upstreams

| Property | Default | Description |
|---|---|---|
| `sluice.client.upstream[n].host` | - | public domain routed by the server (empty = catch-all) |
| `sluice.client.upstream[n].host-pattern` | - | regular expression the request host (without its port) is matched against, whole match; tried after the exact matches, before the catch-all, in natural order; overrides `host` when set |
| `sluice.client.upstream[n].target` | - | upstream URL: `http://` (default when the scheme is omitted), `https://` (TLS terminated by the client; an h2 stream reaches it over h2 negotiated by ALPN, so an upstream without h2 over TLS needs `force-http1`), or `tcp://` (raw relay, e.g. a TLS endpoint in passthrough mode) |
| `sluice.client.upstream[n].rewrite-host` | `false` | rewrites the request Host / `:authority` to the target's `host[:port]` |
| `sluice.client.upstream[n].tls-passthrough` | `false` | TLS connections for the upstream are relayed untouched (routed by ClientHello SNI, the upstream terminates TLS) instead of terminated on the data plane |
| `sluice.client.upstream[n].force-http1` | `false` | the upstream speaks HTTP/1.1 only: the data plane's TLS termination prefers http/1.1 in ALPN for the route, and an h2 stream for it (a browser coalescing the host onto an h2 connection of another host, an h2-only or h2c client) gets `421 Misdirected Request`; `tls-passthrough` routes are unaffected |
| `sluice.client.upstream[n].listen-port` | `0` | public port the server listens on for this upstream; connections are relayed as raw TCP routed by the listen port -- no head parsing, no rewriting -- so any protocol (ssh, postgres, redis, ...) tunnels through. The listener is bound on advertise and released on disconnect or drain (then bound for another client serving the port); bind it on the host (`docker -p`, firewall) to expose it |
| `sluice.client.upstream[n].allowed-cidrs` | (empty = the server-wide `sluice.access-control.allow-cidrs` applies) | CIDRs / bare addresses allowed to connect to this upstream on the data plane; replaces the server-wide allow list for the route (the deny list still applies) |
| `sluice.client.upstream[n].verbatim-idle-timeout` | `0` = the server's `sluice.limits.verbatim-idle-timeout` applies | how long a connection of this upstream relayed verbatim (TLS passthrough, tcp route, hostless, upgraded HTTP/1.1) may relay no byte in either direction before the server closes it; replaces the server's default for the route; see "Connection limits" |
| `sluice.client.upstream[n].filters[m]` | - | the filters of the route, in request order; see [Filters](#filters-1) |
| `sluice.client.upstream[n].weight` | `0` = none | the upstream's share of its route among the clients serving it, e.g. its capacity: when every one carries one, the server sends each request to the one with the fewest in flight for its weight, whatever `sluice.http-load-balance` / `sluice.tcp-load-balance` say; see [Scale-out](#scale-out) |
| `sluice.strict-forwarding` | `true` | only dial upstreams present in the map |
| `sluice.client.connect-timeout` | `10s` | how long dialing an upstream may wait: for the TCP connect, then for each read of the TLS handshake of an `https` upstream; the `CONNECT` is answered with an ERROR past it |

### Filters

Under `sluice.client.upstream[n].filters[m]` they are a route's use of a filter, under `sluice.client.filters.<name>` its definition and defaults; a use's settings go over the defaults. `plugin` and `sha256` are the definition's only, `name` the use's.

| Property | Default | Description |
|---|---|---|
| `name` | - | the filter: `llm-usage`, `llm-guard`, `concurrency`, `headers`, `cors`, `compression`, `redact`, one defined under `sluice.client.filters`, or a factory's |
| `plugin` | - | where a [proxy-wasm plugin](proxy-wasm-plugins.md) is read from at the start: `file:`, `classpath:`, `https:` (a Spring resource location), or a file path |
| `sha256` | - | the plugin's SHA-256 in hex; the client does not start on a mismatch. Required unless it comes from a file or the class path |
| `paths` | every path | the request paths the filter sees: exact, or a prefix ending in `*`, compared as sent |
| `fail-closed` | `false` (`llm-guard`: `true`) | a request or response fails with the filter failing on it; otherwise it goes on as if the filter were not there |
| `args.<key>` | - | a built-in's or a factory's settings; `llm-usage`: `include-usage`; `llm-guard`: `models`, `max-output-tokens`, `over-max-output-tokens`, `other-paths`; `concurrency`: `max`, `retry-after`; `headers`: `<request\|response>.<set\|add\|remove>.<header>`, in brackets (`args[request.set.x-api-key]`); `cors`: `allowed-origins`, `allowed-methods`, `allowed-headers`, `exposed-headers`, `allow-credentials`, `max-age`; `compression`: `types`, `min-length`, `level`, `max-ratio`; `redact`: `<rule>.literal`, `<rule>.regex`, `<rule>.replacement`, `side`, `types` |
| `configuration` | - | what a plugin reads as its configuration |
| `vms` | processors, at most 4 | instances of a plugin |
| `max-memory` | `16MB` | the memory one instance may hold: its linear memory, GC heap and tables together |
| `call-timeout` | `1s` | how long one call into a plugin may run |
| `max-body` | `16MB` | the bytes of a body a plugin, `include-usage` or `llm-guard` may hold, within the tunnel budget |
| `max-meters` | `1024` | the counters a plugin may define |

### LLM usage storage

`llm-usage` records only with `sluice.client.llm-usage.sink=gemfire`; see
[.kb/llm-usage.md](.kb/llm-usage.md).

| Property | Default | Description |
|---|---|---|
| `sluice.client.llm-usage.sink` | `none` | `none` (the counters only) or `gemfire` |
| `sluice.client.llm-usage.queue-size` | `4096` | records held waiting; a full queue drops and counts |
| `sluice.client.llm-usage.max-age` | `60s` | the oldest a failed batch is retried |
| `sluice.client.llm-usage.max-attempts` | `10` | the most times a failed batch is retried |
| `sluice.client.llm-usage.grace` | `5s` | how long stopping waits for the queue |
| `sluice.client.llm-usage.detail-region` | `sluice_llm_usage` | per-request records |
| `sluice.client.llm-usage.daily-region` | `sluice_llm_usage_daily` | daily aggregates |
| `sluice.client.llm-usage.detail` | `true` | keep the per-request records (the aggregates are always kept) |
| `sluice.client.llm-usage.gemfire.locators` | - | `host:port` locators, tried in order; the servers found by xDS |
| `sluice.client.llm-usage.gemfire.servers` | - | `host:port` servers, when no locator is given |
| `sluice.client.llm-usage.gemfire.ca-pem` / `cert-pem` / `key-pem` / `server-name` | - | TLS: the CA, the client certificate and key (mTLS); `server-name` only when the certificates do not name the addresses (each address is verified as itself otherwise) |
| `sluice.client.llm-usage.gemfire.token` | - | sent as `authorization: Bearer <token>` |
| `sluice.client.llm-usage.gemfire.timeout` | `5s` | the bound on each call, and on a discovery's first answer |

### Limits

| Property | Default | Description |
|---|---|---|
| `sluice.client.max-connections` | `0` = (half the max heap - `tunnel-budget`) / 293KiB, less what [filters](.kb/client-filters.md) hold | upstream connections open at once over every server node; a `CONNECT` beyond it is answered with an ERROR without dialing |
| `sluice.client.tunnel-budget` | `0` = an eighth of half the max heap | bytes the client's connections may buffer beyond each connection's allowance, shared by all of them, as `sluice.limits.tunnel-budget` on the server (twice it, at least 1MiB, is the gRPC flow control window) |
| `sluice.client.tcp-keep-alive` | `60s` | TCP keepalive idle time of every upstream connection, as `sluice.limits.tcp-keep-alive` on the server; `0` = off |
| `sluice.client.tunnel-stall-timeout` | `60s` | how long a tunnel stream may hold frames queued for the server while not ready, the server taking none of them, before the stream is cancelled and reconnected; `0` = off; see "Connection limits" |

### Actuator

| Property | Default | Description |
|---|---|---|
| `server.port` | `9001` | actuator (health / info / prometheus) |

## Development

### Modules

- `sluice-proto` - `.proto` contract, generated stubs, and the shared tunnel primitives (`VirtualConnection`, `SessionSender`, `StreamRelay`) and HTTP/1.1 parsers
- `sluice-gemfire` - Tanzu GemFire for gRPC client: locator xDS discovery, TLS / mTLS / token, the data-plane calls and OQL; used by `sluice-client`'s `llm-usage` sink and by the usage dashboard, with its in-process mock service and locator published as a test-jar
- `sluice-server` - exit node: gRPC control plane (`spring.grpc.server.port`, default 8001) + raw TCP data plane (`sluice.data-port`, default 8000) + actuator and management console (`server.port`, default 8081)
- `sluice-client` - tunnel client: connects to the server, advertises upstreams, dials local upstreams on CONNECT, reconnects with jittered exponential backoff (ceiling 1s..30s, each wait drawn from its upper half), actuator on `server.port` (default 9001)
- `sluice-llm-usage-dashboard` - read-only web UI over the `llm-usage` GemFire regions: totals, latency and trends by route, model and client, queried directly (no tunnel); see [.kb/llm-usage-dashboard.md](.kb/llm-usage-dashboard.md)
- `sluice-wicket-runtime-wasi` - experimental Rust client: like `sluice-client` on the tunnel side, but terminates HTTP and hands each request to a `wasi:http` component (wasmtime) instead of dialing a TCP upstream (also without a server: `--listen`; state in `wasi:keyvalue`; components deployed from its console by drag and drop, or as apps of several hosts by a controller through its API: `--console`, its browsers signing in through an OpenID Provider); see its README
- `sluice-wicket-runtime-firecracker` - experimental Rust client serving each route with Firecracker microVMs over vsock, the tunnel's connections relayed verbatim to the process in the VM: VMs booted, a VM per connection cloned from a snapshot (a JVM's startup turned into a restore), a clone reused across connections, or a pool of clones, Cloud Native Buildpacks images as rootfs, source built by a builder's buildpacks in a VM; see its README
- `sluice-wicket-cf-api` - experimental Rust Cloud Foundry API facade for wickets, one or several an app's instances spread over: the subset of Cloud Controller v3, UAA and log-cache the stock `cf` CLI (OSS v8) uses, so `cf push` deploys a wasm component (its bits, or an image in an OCI registry), or a static site (a directory with an `index.html`, served read-only by a sandboxed component), to the wickets through their app API (routes, scaling, rolling updates, stop / start, `cf logs`, `cf set-env` with `VCAP_*`), the wickets' keyvalue stores and capabilities are services (`cf create-service`, `bind-service`), and users log in through an OpenID Provider (`cf login --sso`); see its README
- `sluice-it` - full stack integration tests running the real server and client applications in one JVM (proxying, reconnect after server restart, wrong-token rejection)
- `sluice-example-upstream` - minimal sample upstream for manual checks (`It works` over http/1.1 and h2c)

### Build

```
./mvnw verify
```

Requires JDK 25+ and a Rust toolchain (rustup; `sluice-client` builds `sluice-client-wasm`, the
library its plugins run on, for the platform it is built on, Linux or macOS on x86_64 or
aarch64). The `sluice-it` classes run in 6 JVMs at once (`-Dsluice.it.forks=N` to change), a
class at a time in each.

Build the executable jars (the `-exec.jar` files used in "Run"):

```
./mvnw -DskipTests package
```

#### Native image (client / server)

GraalVM native images (require a GraalVM JDK; AOT processing and `native-image` run in
the `package` phase):

```
./mvnw -pl sluice-client -am -Pnative -DskipTests package
./mvnw -pl sluice-server -am -Pnative -DskipTests package
sluice-client/target/sluice-client --sluice.server-url=grpc://127.0.0.1:8001 ...
sluice-server/target/sluice-server --sluice.token=SECRET ...
```

#### Docker images

Images are built with Cloud Native Buildpacks (Spring Boot plugin, no Dockerfile). Build deps
first, then the app module only -- running `build-image` on the reactor also hits the library
modules. Append `-Pnative` for GraalVM native images:

```
./mvnw -pl sluice-server -am package spring-boot:build-image -DskipTests
./mvnw -pl sluice-client -am package spring-boot:build-image -DskipTests
./mvnw -pl sluice-llm-usage-dashboard -am package spring-boot:build-image -DskipTests

# native image: package with -Pnative first (as in "Native image"), then
./mvnw -pl sluice-server -Pnative -DskipTests spring-boot:build-image
./mvnw -pl sluice-client -Pnative -DskipTests spring-boot:build-image
./mvnw -pl sluice-llm-usage-dashboard -Pnative -DskipTests spring-boot:build-image
```

This produces `sluice-server:latest` and `sluice-client:latest`. Run:

```
docker run -p 8000:8000 -p 8001:8001 sluice-server --sluice.token=SECRET
docker run sluice-client --sluice.server-url=grpc://host.docker.internal:8001 \
  '--sluice.client.upstream[0]'.host=demo.local '--sluice.client.upstream[0]'.target=http://host.docker.internal:31080 --sluice.token=SECRET
```
