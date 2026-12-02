Difficulty: High

# A standalone LLM usage dashboard over GemFire for gRPC

`llm-usage` persists a detail record per request and a daily aggregate per client, boot,
day, route, API and model (`.kb/llm-usage.md`). The sluice server's console shows the tunnel,
not the usage; the numbers are only reachable through `gfsh` or a query. A standalone,
read-only web UI answers "how much, by whom, over time": totals and trends, per route (a
route is a user today), per model and per client. It reads the cluster directly through
Tanzu GemFire for gRPC (`GemFire/Query`), not through a sluice client or server: it needs no
tunnel and no route.

## Views

- **Overview**: a range (today, 7 days, 30 days, custom): requests, errors and error rate,
  input / output / cache_read / cache_creation tokens; a per-day trend; the top routes and
  models for the range.
- **Routes**: a table of every route with its requests, errors, tokens and last activity;
  each route's page: per day, per model, per client, and its share of the total.
- **Models**: per model across routes (and per route within a model).
- **Clients**: per client id (the tunnel identity), its routes and trend.
- **Recent requests** (optional): the latest N from the detail region, filtered by route,
  model or outcome, `LIMIT`ed; it needs an index on `started_at` (see Indexes).

Every view is a range + a grouping; one query shape serves them (below). Empty ranges and a
cluster that is down are states of their own, never an error page.

## Data

- `sluice_llm_usage_daily` is the source: `GROUP BY` day/route/api/model with `SUM`, the OQL
  in `.kb/llm-usage.md` and `scripts/llm-usage-queries.gfsh`. A clustered aggregate comes
  back as `int32` while it fits and `int64` past that: read the `QueryValue`'s case.
- `sluice_llm_usage` only for the recent-requests view (a 60-day TTL): a time window from
  `started_at` (epoch millis) and a `LIMIT`.
- `day` is UTC (`YYYY-MM-DD`, sorts as a string); the UI shows local time but the day
  boundary is UTC — say so where it can mislead.
- Parameters are positional `$1`, `$2`, ... as `Value`s; never interpolate a user string
  into the OQL.
- Indexes already created: `day`, `client_id`, `route`, `model` on the daily region,
  `model` on the detail one. Add `started_at` on the detail region if the recent view is
  included.

## Shape (to settle)

- A new Maven module `sluice-llm-usage-dashboard`: Spring Boot 4.1, Mustache + htmx 4 as
  the console (`.kb` notes, `WebConfig`'s content-hashed assets, compression), the page's
  chart as server-rendered SVG or a small vendored script — no SPA, no CDN. A Rust wicket
  is the other option, but the GemFire client is Java here.
- **Reuse the GemFire client**: `am.ik.sluice.client.gemfire` is in `sluice-client` today,
  and depending on `sluice-client` would drag the tunnel and the wasm runtime in. Extract
  it to a library module (`sluice-gemfire`: `grpc-netty`, netty, protobuf only) that
  `sluice-client` and the dashboard both use; the xDS follower, the retry classes and the
  `Query` come along unchanged. The tests' mock service and locator move with it to a test
  JAR the dashboard's tests reuse.
- Configuration: locators (or servers), PEM `ca`/`cert`/`key` (mTLS), region names, listen
  port, and an optional gate (a token or basic auth; the console's patterns) — the cluster
  identity needs `DATA:READ` only. Nothing writes.
- Native image: `-Pnative` like the client, optional; the dashboard is a small app.

## Acceptance

- One image + config shows the production regions' overview and route pages; no sluice
  client or server is involved.
- Read-only: the queries are `SELECT`s; a write is impossible by construction (no method
  that writes is used) and by the identity's authorization.
- Tests against an in-process GemFire mock (canned aggregate rows), pinning each OQL string
  and the int32/int64 reading of a sum; no real cluster. The rendering is tested on the
  view model → HTML, not on pixels; no timing assertions.
- The cluster being down shows a plain "the cluster is unreachable: why" state and the rest
  of the UI keeps working.
- Docs: a README section, `.kb/llm-usage-dashboard.md`, and a read-only identity in
  `.kb/llm-usage-gemfire-setup.md`.

## Open

- Stack and chart: htmx + server SVG (favoured) vs a small client chart library.
- Range and timezone display; whether "today" is UTC or local.
- A short in-memory cache of the daily aggregates (the region is small) and its invalidation.
- Whether the recent-requests view is worth the detail-region read and the extra index.
- Where it runs: beside the cf-api on the Synology, or its own host; the image is small.
