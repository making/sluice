# LLM usage persistence

The cluster's production setup (extension, mTLS, regions, descriptor, indexes, checks) is
[.kb/llm-usage-gemfire-setup.md](llm-usage-gemfire-setup.md); the read-only dashboard that
reads the same regions is [.kb/llm-usage-dashboard.md](llm-usage-dashboard.md).

`llm-usage` counts tokens in Micrometer; with a sink it also persists what it read: one
detail record per request and one daily aggregate per client, boot, day, route, API and
model, in a Tanzu GemFire for gRPC cluster. The queue between the relay and the cluster is
the point: a cluster that is down delays no connection.

## Records

Detail (`LlmUsageRecord`; no prompts, no API keys):

| field | meaning |
|---|---|
| `client_id` | `sluice.client.id` as sent on the tunnel streams (a random id when unset) |
| `request_id` | `X-Request-Id` (else `X-Correlation-Id`) of the request, else a UUID per exchange |
| `started_at`, `ended_at`, `duration_ms` | when the request head passed, when the response ended |
| `route`, `api`, `model` | the route; `openai` or `anthropic`; the raw model string, not folded to a tag |
| `stream` | server-sent events |
| `outcome` | `complete`, `cut`, `no_usage`, `error`, `status_<code>`, `encoded`, `other_type`, `abandoned` |
| `status`, `path` | the response's status (0 when none was offered) and the request's path |
| `input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_creation_tokens` | as the counters count them (input excludes the cache types) |
| `credential` | reserved: a salted hash of the API key if keys ever identify consumers; empty for now. Attribution is by `route` (one route per user) and `client_id` |

A `host-pattern` route records the host the request carried, without its port
(`foo.llm.example.com`), not the pattern: one pattern serves many hosts, and the record's
consumer is the one the request named. The server's `X-Forwarded-Host` names it when it
rewrote the Host (`rewrite-host`); the Host otherwise. The counters keep the pattern
(bounded tags); the records and the daily aggregates use the host, so a pattern route's
usage is per host rather than one lump. Records written before this split stay under the
pattern.

`abandoned` is an exchange whose response never came (the connection ended, or left HTTP).
`status_<code>`, `encoded` and `other_type` are the responses whose body was not read.

Daily (`DailyUsage`): `client_id`, `boot_id`, `day` (UTC, `YYYY-MM-DD`), `route`, `api`,
`model`, `requests`, `errors` (`error` or `status_*`), the four token sums, `last_seq`,
`updated_at`.

## Configuration

```properties
sluice.client.llm-usage.sink=gemfire
sluice.client.llm-usage.gemfire.locators=gf-locator-1.example.com:50051,gf-locator-2.example.com:50051
# or, without locators:
# sluice.client.llm-usage.gemfire.servers=10.0.0.1:50052,10.0.0.2:50052
sluice.client.llm-usage.gemfire.ca-pem=/etc/sluice/ca.pem
sluice.client.llm-usage.gemfire.cert-pem=/etc/sluice/client.pem
sluice.client.llm-usage.gemfire.key-pem=/etc/sluice/client.key
sluice.client.llm-usage.gemfire.server-name=gf-server-2.example.com
```

| property | default | |
|---|---|---|
| `sink` | `none` | `none` (counters only) or `gemfire` |
| `queue-size` | `4096` | records held waiting; a full queue drops and counts |
| `max-age` | `60s` | the oldest a failed batch is retried |
| `max-attempts` | `10` | the most times a failed batch is retried |
| `grace` | `5s` | how long stopping waits for the queue |
| `detail-region` | `sluice_llm_usage` | per-request records |
| `daily-region` | `sluice_llm_usage_daily` | daily aggregates |
| `detail` | `true` | keep the per-request records (the daily aggregates are always kept) |
| `gemfire.locators` | - | `host:port`, tried in order; the servers found by xDS |
| `gemfire.servers` | - | `host:port`, when no locator is given |
| `gemfire.ca-pem` | - | the CA of the cluster's certificates (PEM); unset = the system's roots |
| `gemfire.cert-pem`, `gemfire.key-pem` | - | the client certificate and key: mTLS |
| `gemfire.server-name` | - | the name verified in the certificates and sent as SNI, for every address (one name common to the certificates). Unset: each address is verified as itself (a host name, or an IP against the certificate's IP SAN) |
| `gemfire.token` | - | sent as `authorization: Bearer <token>` |
| `gemfire.timeout` | `5s` | the bound on each call, and on a discovery's first answer |

## Isolation from the tunnel

`record()` only offers to a bounded queue; never blocks, never throws, no I/O. Everything
else runs on one daemon thread: dialing, TLS, xDS, retries and queries never run on a relay
or admission thread, and the client starts without waiting for the cluster. While the
cluster is down the queue fills, further records drop (`sluice.client.llm.usage.dropped`),
the sender backs off 1s doubling to 30s, and a batch is given up after `max-attempts` or
`max-age`, so nothing is replayed unboundedly. Failures are logged at most once every 30s.
`stop()` waits at most `grace`; the thread is a daemon.

## Regions

Two regions, never mixed: OQL resolves a field path across a whole region, so `r.model`
matches both message types and the sums double. Create them in `gfsh` (no restart needed):

```text
gfsh> create region --name=sluice_llm_usage \
        --type=PARTITION_PERSISTENT --redundant-copies=1 \
        --enable-statistics=true \
        --entry-time-to-live-expiration=5184000 \
        --entry-time-to-live-expiration-action=destroy
gfsh> create region --name=sluice_llm_usage_daily \
        --type=PARTITION_PERSISTENT --redundant-copies=1 \
        --enable-statistics=true
```

`--enable-statistics` is a **region** attribute; without it expiration fails ("Statistics
must be enabled for expiration"). The default action is `invalidate`, which leaves a
tombstone the entry count still counts; `destroy` is what retention means. `5184000` is 60
days. Without a TTL, sweep with `KeySetStream` + `RemoveStream`, or use period regions.

Keys:

- detail: `v1|<clientId>|<bootId>|<seq>` — `bootId` is a UUID per process, `seq` monotonic
  per boot; a resend is the same `Put`.
- daily: `v1|<clientId>|<bootId>|<day>|<route>|<api>|<model>` — `|` and `\` in a part are
  escaped. The day query sums across boots with `GROUP BY`.

A batch writes the detail `PutStream` first, then the daily aggregates: `Get`, then
`PutIfAbsent` or `ReplaceIf(expected)` with the `Any` the `Get` returned, applying only
while the batch's maximum sequence moves `last_seq` forward. A retried batch (detail
idempotent, daily guarded by `last_seq`) is applied once. Each client writes only its own
keys, so there is no cross-client contention.

## Descriptor and indexes

OQL reads the `Any` values' fields only after the descriptor is deployed cluster-wide. The
build makes `sluice-proto-<version>-gemfire-types.jar` (the `.desc` under
`META-INF/gemfire/protobuf/`):

```text
gfsh> deploy --jar=sluice-proto-<version>-gemfire-types.jar
gfsh> list protobuf-types
```

Type URLs are `type.googleapis.com/am.ik.sluice.usage.v1.LlmUsageRecord` and `...DailyUsage`.
`SELECT *` works without a descriptor; field access does not.

```text
gfsh> create index --name=usage_daily_day --region=/sluice_llm_usage_daily --type=range --expression=day
gfsh> create index --name=usage_daily_client --region=/sluice_llm_usage_daily --type=range --expression=client_id
gfsh> create index --name=usage_model --region=/sluice_llm_usage --type=range --expression=model
```

## Queries

Alias every aggregate. A `COUNT(*)` projected alone comes back with no field name (with other
projections its alias is there); read it positionally. Never project a field that may be
unset: a projected OQL `UNDEFINED` fails the whole query with `UNIMPLEMENTED` (the records
store `0`/empty instead of nulls).

```sql
SELECT d.day AS day, d.route AS route, d.api AS api, d.model AS model,
       SUM(d.requests) AS requests, SUM(d.errors) AS errors,
       SUM(d.input_tokens) AS input, SUM(d.output_tokens) AS output,
       SUM(d.cache_read_tokens) AS cache_read,
       SUM(d.cache_creation_tokens) AS cache_creation
FROM /sluice_llm_usage_daily d
WHERE d.day = $1
GROUP BY d.day, d.route, d.api, d.model
```

Add `d.client_id` per client. Consumers are routes today (one route per user), so add
`d.route`; `d.credential` is reserved for the day keys identify consumers. Run it through the
service: `GemFire/Query` takes the OQL and its parameters as `Value`s and streams rows
(`GemfireCluster.query`). A clustered aggregate comes back as the narrowest integer
`QueryValue` for its value: `int32` while it fits, `int64` once it is past the int32 range
(verified with sums of 6,000,000,000 and 7,000,000,000; nothing overflows). Read the column's
oneof case, not `getInt64()` blindly.

Samples (each run on the real cluster on 2026-12-02). Parameters are positional: `$1`, `$2`,
... are the `parameters` list of `QueryRequest`, in order.

```sql
-- one day's totals per model
SELECT d.model AS model, SUM(d.requests) AS requests, SUM(d.errors) AS errors,
       SUM(d.input_tokens) AS input, SUM(d.output_tokens) AS output
FROM /sluice_llm_usage_daily d WHERE d.day = $1 GROUP BY d.model;

-- per route and API and model (a route per user today)
SELECT d.route AS route, d.api AS api, d.model AS model,
       SUM(d.requests) AS requests, SUM(d.errors) AS errors
FROM /sluice_llm_usage_daily d WHERE d.day = $1
GROUP BY d.route, d.api, d.model;

-- per client
SELECT d.client_id AS client, SUM(d.requests) AS requests,
       SUM(d.input_tokens) AS input, SUM(d.output_tokens) AS output
FROM /sluice_llm_usage_daily d WHERE d.day = $1 GROUP BY d.client_id;

-- the days there are, or a range (day sorts as YYYY-MM-DD)
SELECT d.day AS day, SUM(d.requests) AS requests, SUM(d.errors) AS errors
FROM /sluice_llm_usage_daily d GROUP BY d.day;
-- WHERE d.day >= $1 AND d.day <= $2 GROUP BY d.day

-- top models of a day (ORDER BY and LIMIT work)
SELECT d.model AS model, SUM(d.requests) AS requests
FROM /sluice_llm_usage_daily d WHERE d.day = $1
GROUP BY d.model ORDER BY requests DESC LIMIT 3;

-- one request (detail)
SELECT r.model AS model, r.outcome AS outcome, r.input_tokens AS input
FROM /sluice_llm_usage r WHERE r.request_id = $1;

-- a day's failures: started_at is epoch millis, so the window is [start, start + 86400000)
SELECT r.model AS model, r.outcome AS outcome, COUNT(*) AS requests
FROM /sluice_llm_usage r
WHERE r.started_at >= $1 AND r.started_at < $2 AND r.outcome = $3
GROUP BY r.model, r.outcome;

-- slow requests
SELECT r.path AS path, r.duration_ms AS duration, r.model AS model
FROM /sluice_llm_usage r WHERE r.duration_ms >= $1;

-- how many, however the aggregates are read positionally
SELECT COUNT(*) AS requests FROM /sluice_llm_usage r
WHERE r.started_at >= $1 AND r.started_at < $2;
```

`LIKE` works too (`r.outcome LIKE 'status_%'`, `d.model LIKE 'deepseek%'`). Aggregate
arithmetic does not: `SUM(x) * 1.0 / SUM(y)` fails ("projected column not present in group by
clause"); project the sums and compute the ratio outside.

`gfsh` runs the same OQL with literals (`query --query="... WHERE d.day = '2026-12-02' ..."`):
it takes no positional parameters, caps a result at 100 rows by default (`--limit`), and
aggregates a partitioned region cluster-wide. A `.gfsh` script avoids the shell quoting;
[scripts/llm-usage-queries.gfsh](../scripts/llm-usage-queries.gfsh) is a ready collection
(connect first, then `run --file=...`).

## Metrics

| metric | |
|---|---|
| `sluice_client_llm_usage_queued` | records waiting for the sink |
| `sluice_client_llm_usage_written_total` | records written |
| `sluice_client_llm_usage_dropped_total` | records dropped, the queue full |
| `sluice_client_llm_usage_failed_total` | records a batch gave up on |

## Verification

The client's tests run a GemFire service and a locator's xDS in process (plaintext and a
self-signed mTLS case): the calls round the servers, failover, swaps, streams, queries, the
xDS ACK/NACK, locator order and backoff, an answer naming none, an unreachable cluster, a
stream failing midway, and an unusable answer. The real cluster path (the locators' TLS xDS,
the service's mTLS, the descriptor, the OQL) is a manual check: the same wire format as
`sluice-wicket-keyvalue-gemfire`, whose client the Java one ports.

On a native image the sink is off by default; enabling it brings the Netty channel and TLS
code into the image (no reflection: the records are generated protobuf classes). Verified on
an image against a real cluster through `-PnativeTest` (the env-gated test skips in CI).
