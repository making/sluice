# LLM usage dashboard

`sluice-llm-usage-dashboard` is a standalone, read-only web UI over the two `llm-usage`
regions ([.kb/llm-usage.md](llm-usage.md)). It queries the cluster directly through
Tanzu GemFire for gRPC (`GemFire/Query`): no tunnel, no sluice server, no route. The
GemFire client is the shared `sluice-gemfire` library (`am.ik.sluice.gemfire`), extracted
from `sluice-client`, whose `llm-usage` sink uses it too.

## Views

- **Overview** (`/`): the range's total tokens and requests, errors and error rate, the
  four token kinds (input, output, cache read, cache creation), a daily requests strip
  chart, a stacked daily token chart (the four kinds), an outcome breakdown (complete,
  cut, error, status_<code>, ...), an API breakdown (anthropic, openai, ...), ranked
  top-route and top-model bar charts, and the tables.
- **Routes** (`/routes`): every route of the range with its requests, errors, the four
  token kinds, total tokens, share and last active UTC day; `/routes?route=<name>` adds
  the route's two trend charts, its outcome breakdown, share, and its models, clients and
  APIs.
- **Models** (`/models`, `/models?model=<name>`): the same across routes.
- **Clients** (`/clients`, `/clients?client=<id>`): the table, and the tunnel identity's
  routes, models and outcomes.
- **Every tab has a Daily / Hourly switch.** Daily reads the daily aggregates over a UTC
  day range; hourly reads the detail region over the last 6, 24, 48 or 168 hours (default
  24). Overview hourly shows the hourly totals, requests per hour (errors and cuts in a
  strip beneath), tokens per hour stacked by kind, and the window's outcomes. Every other
  page has the same content in both modes: the Routes, Models and Clients tables over
  the window (hourly lists add each name's mean duration and output tokens a second of
  wall time), and a name's own page with the readings,
  the hourly charts, the outcome breakdown and a crumb back to the list. There are no
  filter inputs; a name is reached by its table row. Hours and labels are local time; the
  window itself is epoch hours of `started_at`.
- **Latency** (hourly only): the window's mean request duration per hour, the cumulative
  distribution of every request's `duration_ms` (log time axis) with p50 / p95 / p99, and
  each outcome's mean and slowest request in the outcomes table. The daily aggregates
  carry no duration, so daily mode has none of this; the outcomes table there still shows
  durations, because that query reads the detail region.
- **Recent requests** (`/requests`): the newest detail records, filterable by route,
  model and outcome. It is served by default and efficient once the detail region has
  an index on `started_at` (see below); `sluice.llm-usage.recent-requests=false` stops
  serving it.

Every page takes the range as query parameters, so a URL is shareable and the page works
without JavaScript. htmx (vendored) only makes the navigation and the range form swap
the body; a plain GET does the same. Each page's masthead has a **Refresh** control that
re-requests its own URL and swaps only `#main` (`hx-select`), so a reload keeps the
scroll position.

## Charts

All three are server-rendered inline SVG; no script draws them, and the tables beside
them carry the same numbers.

- **Requests per day**: a line trace with the daily errors in a thin strip beneath (a
  small multiple, never a second y-axis on the same plot). Per-point tooltips show the
  exact counts; a collapsible daily table carries every figure.
- **Tokens per day, stacked**: input, output, cache read and cache creation as bands of
  one bar a day, with a legend that names each band (identity is never colour alone). The
  palette is validated for colour-vision deficiency in light and dark. Each legend item
  is a link: it narrows the chart to that kind alone (`?tokens=input`, ...), the current
  kind links back to the stack. The same holds for the hourly token chart. htmx swaps
  only the `#token-trend` section (`hx-select`) and pushes the URL, so the click keeps
  the scroll position; without JavaScript the link is a plain navigation.
- **Ranked bars**: top routes and models by tokens on the overview. One measure, direct
  value labels, the exact value in the tooltip; the table below is the accessible view.
- **Hourly**: the same trace and stacked-token forms per hour over a recent window; the
  issues strip stacks errors (fault) and cuts (amber) per hour. Every hour has a tooltip
  with all of them. Daily and hourly share the tab (a switch in the masthead), not a
  separate page, and both take the same route / model / client parameter for their
  detail pages.
- **Outcomes**: the range's requests per outcome as ranked bars, from the detail region
  (optionally narrowed to the route, model or client of the page). The bars are toned by
  health — complete/the rest in the measure colour, `cut` in amber, `error` and
  `status_<code>` in the fault colour — and every bar names its outcome and count.
- **APIs**: the range's (or window's) requests per API, from the same aggregates as the
  page, as ranked bars beside the outcomes; every bar names its API and count.
- **Latency per hour**: the mean duration of each hour as a trace; each point's tooltip
  carries that hour's slowest request and its count. Hours without requests leave a gap.
- **Latency distribution**: the cumulative share of requests at or under each duration,
  drawn on a base-10 time axis, with p50 / p95 / p99 marked and labelled in place. The
  band table beneath names each band's requests and share. Bands are one second under a
  minute and widen past it (up to twelve bands), so a ten-minute `cut` does not flatten
  the plot; a percentile is the middle of the band it falls in, and its resolution is that
  band's.

## Range and time

A daily aggregate's `day` is **UTC** (`YYYY-MM-DD`). Daily presets are `today`, `7d` (the
default) and `30d`, plus a custom `from`/`to`; the days are UTC, whatever the reader's
local date. The period label says `(UTC)`. The hourly mode's window ends now and its
hours and labels are local time; the window is the last 6/24/48/168 hours. Recent-request
times are shown in the reader's local zone and the column says so. A custom daily range
is clamped to 366 days.

## Query shape

One aggregate query serves every view; the views group its rows in Java. The select list
is fixed and read by column position (an empty answer carries no field names):

```sql
SELECT d.day AS day, d.route AS route, d.api AS api, d.model AS model,
       d.client_id AS client, SUM(d.requests) AS requests, SUM(d.errors) AS errors,
       SUM(d.input_tokens) AS input, SUM(d.output_tokens) AS output,
       SUM(d.cache_read_tokens) AS cache_read,
       SUM(d.cache_creation_tokens) AS cache_creation
FROM /sluice_llm_usage_daily d
WHERE d.day >= $1 AND d.day <= $2
GROUP BY d.day, d.route, d.api, d.model, d.client_id
```

A clustered aggregate arrives as `int32` while it fits and `int64` past that; the code
reads the `QueryValue` oneof case, never `getInt64()` blindly.

The optional recent view:

```sql
SELECT r.started_at AS started_at, r.route AS route, r.api AS api, r.model AS model,
       r.outcome AS outcome, r.status AS status, r.duration_ms AS duration_ms,
       r.input_tokens AS input, r.output_tokens AS output,
       r.cache_read_tokens AS cache_read, r.cache_creation_tokens AS cache_creation,
       r.path AS path
FROM /sluice_llm_usage r
WHERE r.started_at >= $1 AND r.started_at < $2
  [AND r.route = $n] [AND r.model = $n] [AND r.outcome = $n]
ORDER BY r.started_at DESC LIMIT 51
```

The window is the range's UTC days as epoch millis; the filters are fixed fragments and
every value is a positional `Value`. The query asks for 51 rows and the page shows 50, so
"more" needs no second count. Without a `started_at` index this scans the detail region;
create the index below, or set `sluice.llm-usage.recent-requests=false` to skip it.

The outcome breakdown (on by default) is one aggregate over the same window, optionally
narrowed to a route, model or client; it also sums the durations (its mean) and keeps
their maximum (its slowest):

```sql
SELECT r.outcome AS outcome, COUNT(*) AS requests,
       SUM(r.input_tokens) AS input, SUM(r.output_tokens) AS output,
       SUM(r.cache_read_tokens) AS cache_read,
       SUM(r.cache_creation_tokens) AS cache_creation,
       SUM(r.duration_ms) AS duration_ms, MAX(r.duration_ms) AS max_duration_ms
FROM /sluice_llm_usage r
WHERE r.started_at >= $1 AND r.started_at < $2
  [AND r.route = $n] [AND r.model = $n] [AND r.client_id = $n]
GROUP BY r.outcome
```

The hourly view groups the same region by the epoch hour and outcome, with the same
duration sums and maxima:

```sql
SELECT r.started_at / 3600000 AS hour, r.outcome AS outcome, r.api AS api,
       COUNT(*) AS requests,
       SUM(r.input_tokens) AS input, SUM(r.output_tokens) AS output,
       SUM(r.cache_read_tokens) AS cache_read,
       SUM(r.cache_creation_tokens) AS cache_creation,
       SUM(r.duration_ms) AS duration_ms, MAX(r.duration_ms) AS max_duration_ms
FROM /sluice_llm_usage r
WHERE r.started_at >= $1 AND r.started_at < $2
  [AND r.route = $n] [AND r.model = $n] [AND r.client_id = $n]
GROUP BY r.started_at / 3600000, r.outcome, r.api
```

The hourly lists add `SUM(r.duration_ms) AS duration_ms` to the same grouping by route,
model or client; the mean is that over the requests and the rate is its output tokens
over it.

The latency distribution is one-second buckets over the window, optionally narrowed the
same way:

```sql
SELECT r.duration_ms / 1000 AS bucket_s, COUNT(*) AS requests,
       SUM(r.duration_ms) AS duration_ms, MAX(r.duration_ms) AS max_duration_ms
FROM /sluice_llm_usage r
WHERE r.started_at >= $1 AND r.started_at < $2
  [AND r.route = $n] [AND r.model = $n] [AND r.client_id = $n]
GROUP BY r.duration_ms / 1000
```

The buckets are folded in Java: the counts give the percentiles, the sums the mean, the
maxima the slowest. A clustered `SUM` arrives as `int32` while it fits and `int64` past
that, as for the other aggregates.

The API breakdown is folded from those same rows (daily: the `api` column of the daily
aggregates), so it never costs another query.

Outcomes and hours are not part of the daily aggregates (they carry `requests` and
`errors` only), so both read the detail region, like the recent view. The `started_at`
index makes them cheap and is created on the cluster; if a detail query fails (for
example, the region is missing), the page says so and the daily views still render.

## Configuration

`sluice.llm-usage.*` (keys alphabetical in `application.properties`):

| property | default | |
|---|---|---|
| `gemfire.locators` | - | `host:port` of the locators (the gRPC/xDS port, usually 50051), tried in order |
| `gemfire.servers` | - | `host:port` of the servers, when no locator is given |
| `gemfire.ca-pem` | - | the CA of the cluster's certificates (PEM); unset = the system's roots |
| `gemfire.cert-pem`, `gemfire.key-pem` | - | the client certificate and key: mTLS |
| `gemfire.server-name` | - | the name verified in the certificates and sent as SNI |
| `gemfire.token` | - | sent as `authorization: Bearer <token>` |
| `gemfire.timeout` | `5s` | the bound on each call |
| `daily-region` | `sluice_llm_usage_daily` | the daily aggregates |
| `detail-region` | `sluice_llm_usage` | the per-request records |
| `recent-requests` | `true` | the recent-requests view |
| `outcomes` | `true` | serve the detail-region views: the outcome breakdown and the latency distribution |

The latency distribution and the outcome breakdown both read the detail region, so both
are off with `outcomes=false` (the per-hour mean, like the tables' mean and rate, comes
with queries that run anyway). The daily aggregates carry no duration, which is why
daily mode shows no latency.

The cluster identity needs `DATA:READ` only ([.kb/llm-usage-gemfire-setup.md](llm-usage-gemfire-setup.md)).
There is no authentication gate in the application; put it where only the intended
readers can reach it.

The image is built as the client's is:

```text
./mvnw -pl sluice-llm-usage-dashboard -am package spring-boot:build-image -DskipTests
```

CI publishes both variants for amd64 and aarch64 as
`ghcr.io/making/sluice/sluice-llm-usage-dashboard:{jvm,native}` (and `jvm_<sha>` /
`native_<sha>`), as it does the server's and client's; nothing deploys it yet.

A native image is built with `-Pnative`. Mustache reads the view records reflectively, so
every record of `DashboardView` is listed in
`src/main/resources/META-INF/native-image/am.ik.sluice/sluice-llm-usage-dashboard/reflect-config.json`;
`NativeReflectionMetadataTest` keeps that list complete, and `sluice-gemfire` carries the
protobuf reflection metadata the client needs. Server-rendered pages, assets and queries
are identical between the two builds.

## Running

As a jar:

```text
java -jar sluice-llm-usage-dashboard/target/sluice-llm-usage-dashboard-0.0.1-SNAPSHOT-exec.jar \
  --sluice.llm-usage.gemfire.locators=gf-locator-1.example.com:50051 \
  --sluice.llm-usage.gemfire.ca-pem=ca.pem \
  --sluice.llm-usage.gemfire.cert-pem=client.pem \
  --sluice.llm-usage.gemfire.key-pem=client.key \
  --server.port=8082
```

Or with Docker Compose, the read-only identity mounted into the container:

```yaml
services:
  sluice-llm-usage-dashboard:
    image: ghcr.io/making/sluice/sluice-llm-usage-dashboard:native_amd64
    ports:
      - "8082:8082"
    volumes:
      - ./certs:/certs:ro
    command:
      - --sluice.llm-usage.gemfire.locators=gf-locator-1.example.com:50051,gf-locator-2.example.com:50051
      - --sluice.llm-usage.gemfire.ca-pem=/certs/ca.pem
      - --sluice.llm-usage.gemfire.cert-pem=/certs/cert.pem
      - --sluice.llm-usage.gemfire.key-pem=/certs/key.pem
      # only when the certificates do not name the server
      # - --sluice.llm-usage.gemfire.server-name=gf-server-1.example.com
    restart: unless-stopped
```

On an Ampere host use `native_aarch64`; the `native` and `jvm` tags are multi-arch and
work on either. A token, if the cluster uses one, comes from the environment
(`SLUICE_LLM_USAGE_GEMFIRE_TOKEN`) rather than the argument list.

It serves on `server.port` (default 8082). Days and ranges are UTC. The masthead shows
whether the last query reached the cluster; a navigation that waits on a down cluster
shows a progress bar instead of appearing frozen. The detail-region views, the
recent-requests view among them, are cheap with the index on `started_at`.

## States

- **A cluster that is down** is a state, never an error page: the page keeps its
  navigation and range and shows "The cluster is unreachable" with the client's reason.
  Opening the client waits for nothing; each view's query bounds itself by `timeout`.
- The masthead carries a **cluster status**: the last query's outcome ("Cluster
  reachable", or a full-width fault band with the reason and the time of the last
  attempt) is polled from `/status` every 10s. The state is cached, so the poll itself
  never waits on the cluster; a Retry link runs a fresh query.
- A **thin progress bar** at the top of the page appears as soon as an htmx navigation
  starts and clears when it finishes, so a query waiting on the cluster does not look
  frozen. If the server itself does not answer, the status band says so.
- **An empty range** says so, with the chart's zero baseline where it helps.
- A hand-edited range (`from`/`to` not dates, or `from` after `to`) falls back to the
  default or swaps the bounds.

## Tests

`sluice-gemfire`'s tests run a GemFire service and a locator's xDS in process. The
dashboard's `GemfireUsageReaderTest` reuses that service (the module depends on the
`sluice-gemfire` test-jar) and pins the OQL strings of the queries, their parameters, the
int32/int64 sum reading, an empty answer and an unavailable cluster. `DashboardRenderingTest` renders
the view model to HTML with Mustache and asserts the figures, the tables, the charts' SVG
(including the latency distribution's percentiles) and the unreachable state; there are
no pixel or timing assertions.
