Difficulty: High

# LLM usage persistence: a GemFire for gRPC sink for `llm-usage`

`LlmUsageFilter` reads the token usage of the OpenAI-compatible APIs and Anthropic from the
responses as they pass, and only increments Micrometer counters
(`sluice_client_filter_llm_tokens_total`). The numbers are lost on restart, cannot be attributed
to a consumer, and cannot be queried per day. Persistence is a per-request detail record plus a
daily aggregate, written through an asynchronous queue, not a SQLite file on the client: the
client tier scales out, so a per-client file cannot be aggregated.

The store considered here is Tanzu GemFire for gRPC, the same API the wicket's `gemfire`
keyvalue store uses. Its `Query` RPC runs OQL; verified on the real cluster on 2026-12-02.

## Design

```
client (LlmUsageFilter)
  └ LlmUsageSink (bounded queue, drop + metric, one batch in flight)
      └ GemfireCluster (server list, round-robin, set-aside, backoff)
          ├ LocatorFollower (xDS ADS/EDS for gemfire_grpc, ACK/NACK)
          └ GemfireClient (Put/PutStream/Get/GetStream/RemoveStream/ReplaceIf/Query)
              ├ region sluice_llm_usage        detail (audit, optional)
              └ region sluice_llm_usage_daily  per-client daily aggregates
```

- `LlmUsageSink` is an interface; `none` (default) and `gemfire`. The filter records into it at
  `Reading.onEnd` and `abandon`; the call only offers to a bounded `ArrayBlockingQueue`
  (4096), never blocking the relay thread. A full queue drops and counts.
- One batch in flight (stop-and-wait, as the flume's OTLP exporter): batches stay ordered, which
  is what makes the monotonic `last_seq` idempotency below correct.
- GemFire being down must have no effect on the tunnel. See "Isolation from the tunnel" below.

### Isolation from the tunnel

The relay path never talks to GemFire. `LlmUsageFilter` calls `sink.record(record)`, which only
offers to the bounded queue and returns; it holds no lock the tunnel waits on, does no I/O and
cannot throw. Everything else runs on the sink's own daemon thread(s):

- Dialing, TLS/mTLS handshakes, xDS discovery, retries, CAS loops and queries never run on a
  relay or connection-admission thread. The sink starts independently of the tunnel; the client
  does not wait for GemFire at startup, and a GemFire that is down delays no connection.
- With GemFire down, the queue fills and further records are dropped and counted
  (`llm_usage_dropped_total`); memory stays at the queue bound. The sender backs off (1s -> 30s)
  and drops a batch after a bounded age (or attempts), so a stale batch cannot block delivery
  forever; nothing is replayed unboundedly.
- A failing sink is logged at a throttled rate; it is never surfaced as a filter failure, so the
  exchange and the connection go on as if the sink were not there.
- Shutdown flushes what it can within a short grace (a few seconds) and never delays the tunnel's
  own shutdown.
- Acceptance (no benchmarks): with an unreachable GemFire endpoint, the same requests and
  responses relay exactly as without the sink; the queue stays at its bound; the drop counter
  increases; the client starts and relays with GemFire absent; `stop()` returns within the
  grace.
- Direct client -> GemFire, like the wicket keyvalue store, mTLS. The xDS follower is a port of
  `sluice-wicket-keyvalue-gemfire/src/discovery.rs` (276 lines: ADS stream, `gemfire_grpc` EDS,
  ACK/NACK, locator order with 1s -> 30s backoff, keep known servers when a locator names none)
  and the server selection of `client.rs` (`Servers`, `call`, `Retry`: round-robin, failing
  server set aside). Server addresses may also be given directly (no locator).
- Proto: add `gemfire/v1/gemfire.proto` (`Query` included) and the xDS protos
  (`envoy/config/core/v3/base.proto`, `envoy/config/endpoint/v3/endpoint.proto`,
  `envoy/service/discovery/v3/discovery.proto`, `google/rpc/status.proto`,
  `google/protobuf/any.proto`) to `sluice-proto`; generate the Java stubs. Wire format stays
  identical to the Rust client.

### Records

Fields of `LlmUsageRecord` (detail; no prompts, no API keys):

```
client_id, request_id, started_at, ended_at, duration_ms,
route, api, model, stream, outcome, status, path,
input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens,
credential   // optional: salted hash of the API key, never the key
```

`DailyUsage` (aggregate):

```
client_id, boot_id, day, route, api, model,
requests, errors,
input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens,
last_seq, updated_at
```

Day is UTC. Beyond 256 models per use the metric tag folds to `other`; the stored model is the
raw string.

### Regions

Two regions. Never mix the two message types in one region: OQL field paths resolve across the
whole region, so `r.model` / `r.input_tokens` match both types and the aggregates are wrong
(observed: a mixed test region doubled the sums).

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

- Detail key: `v1|<clientId>|<bootId>|<seq>`; `bootId` is a UUID per process start, `seq` a
  monotonic counter per boot. A resend is the same Put, so it is idempotent.
- Daily key: `v1|<clientId>|<bootId>|<day>|<route>|<api>|<model>` (escape `|` in values).
  `bootId` in the key means a restart with `seq` back at 0 never collides; the day query sums
  across boots with GROUP BY.
- Daily update: `Get` then `ReplaceIf(expected)` CAS loop (`PutIfAbsent` first); apply only when
  `batchMaxSeq > last_seq`. Each client writes only its own keys, so there is no cross-client
  CAS contention.
- Batch order: detail `PutStream` first (idempotent), then the daily CAS updates; retry the same
  batch until both succeed.
- TTL: `--enable-statistics=true` is a **region** attribute (not `start server`'s
  `--enable-time-statistics`). Without it, expiration fails with "Statistics must be enabled
  for expiration". The default expiration action is `invalidate`, which leaves the key (a
  tombstone: the value is gone, `EntryCount` still counts it); use
  `--entry-time-to-live-expiration-action=destroy` for retention. No restart is needed.
- Retention alternative if TTL is not wanted: period regions (e.g. monthly detail) destroyed by
  ops, or an app sweep with `KeySetStream` + `RemoveStream` (both verified).

### Descriptors

Values are `google.protobuf.Any`. OQL can read fields only after the descriptor is registered
cluster-wide:

```text
protoc -I . --descriptor_set_out=usage.desc --include_imports usage.proto
mkdir -p jar/META-INF/gemfire/protobuf && cp usage.desc jar/META-INF/gemfire/protobuf/
(cd jar && jar cf ../usage-types.jar META-INF)
gfsh> deploy --jar=usage-types.jar
gfsh> list protobuf-types       # type.googleapis.com/<package>.<Message>
gfsh> undeploy --jar=usage-types.jar
```

Type URLs are `type.googleapis.com/<fully.qualified.Message>` by default and must match exactly.
`SELECT *` works without a descriptor, field access does not.

### Indexes

Indexes on `Any` fields work even though the API reference does not document indexability:

```text
gfsh> create index --name=usage_daily_day --region=/sluice_llm_usage_daily \
        --type=range --expression=day
gfsh> create index --name=usage_daily_client --region=/sluice_llm_usage_daily \
        --type=range --expression=client_id
gfsh> list indexes --with-stats
```

`Valid Index = true` and the usage statistics showed the index used. Composite and nested
expressions are untested.

### Queries

Alias every aggregate: `COUNT(*)` without an alias comes back with field name `"0"`.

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

Per client add `d.client_id`; per consumer add `d.credential`. A projection that yields OQL
`UNDEFINED` fails the whole query with `UNIMPLEMENTED` (verified), so do not project fields that
may be unset: store 0/empty instead of nulls.

## Verified on the real cluster (2026-12-02)

GemFire 10.3.5, GemFire for gRPC 1.0.1, 6 members. Online, no restart. All test regions,
indexes and the descriptor JAR were removed afterwards; the cluster was back to its original
regions and no registered protobuf types.

| Check | Result |
|---|---|
| `PARTITION_PERSISTENT` + `redundant-copies=1` create/destroy | OK |
| descriptor `deploy` / `list protobuf-types` / `undeploy` | OK, cluster-wide, online |
| `Any` Put / PutStream / Get / GetStream / RemoveStream | OK |
| `ReplaceIf` with `Any` expected value | OK (true; a stale expected value is false) |
| OQL field projection, `WHERE $1`, `GROUP BY` + `SUM`/`COUNT` | OK, exact sums on separate detail/daily regions |
| `create index` on `model` / `day` of `Any` values | OK, `Valid Index=true`, usage stats present |
| mixed `LlmUsageRecord` + `DailyUsage` in one region | aggregates wrong (fields resolve across types) |
| `UNDEFINED` projection | `UNIMPLEMENTED` |
| `entry-time-to-live-expiration` without `--enable-statistics` | fails: "Statistics must be enabled for expiration" |
| TTL with `--enable-statistics=true` | value gone after 30s; `EntryCount` still 1 (invalidate tombstone) |
| `KeySetStream` + `RemoveStream` | OK (retention sweep alternative) |

Note: the check used direct server connections; the locator xDS path was not exercised here (it
is the Rust port's target and should be covered by the port's own test, as the Rust demo does).

## Verification sources and scripts

Placeholders: `GF_LOCATOR`, `GF_SERVER`, `GF_SERVER_NAME`, `GFSH_SECURITY_PROPERTIES`, `CA_PEM`,
`CLIENT_CERT`, `CLIENT_KEY`, `PROTO_DIR` (the gemfire proto), `WORK`. Never commit real values.

### gfsh helper

```bash
gf() {
  local args=()
  for c in "$@"; do args+=(-e "$c"); done
  gfsh -e "connect --locator=$GF_LOCATOR --use-ssl \
    --security-properties-file=$GFSH_SECURITY_PROPERTIES" "${args[@]}"
}
```

### grpcurl helper

```bash
g() {
  local method=$1; shift
  grpcurl -max-time 20 -import-path "$PROTO_DIR" -import-path "$WORK" \
    -proto gemfire/v1/gemfire.proto -proto usage.proto \
    -cacert "$CA_PEM" -cert "$CLIENT_CERT" -key "$CLIENT_KEY" \
    -servername "$GF_SERVER_NAME" "$@" "$GF_SERVER" "$method"
}
```

### Verification proto (`usage.proto`)

```proto
syntax = "proto3";
package am.ik.sluice.usage.verify;

message LlmUsageRecord {
  string client_id = 1;
  string request_id = 2;
  int64 started_at = 3;
  int64 ended_at = 4;
  int64 duration_ms = 5;
  string route = 6;
  string api = 7;
  string model = 8;
  bool stream = 9;
  string outcome = 10;
  int32 status = 11;
  string path = 12;
  int64 input_tokens = 13;
  int64 output_tokens = 14;
  int64 cache_read_tokens = 15;
  int64 cache_creation_tokens = 16;
  string credential = 17;
}

message DailyUsage {
  string client_id = 1;
  string boot_id = 2;
  string day = 3;
  string route = 4;
  string api = 5;
  string model = 6;
  int64 requests = 7;
  int64 errors = 8;
  int64 input_tokens = 9;
  int64 output_tokens = 10;
  int64 cache_read_tokens = 11;
  int64 cache_creation_tokens = 12;
  int64 last_seq = 13;
  int64 updated_at = 14;
}
```

### Region, descriptor, index

```bash
gf 'create region --name=sluice-llm-verify --type=PARTITION_PERSISTENT --redundant-copies=1'
gf 'create region --name=sluice-llm-verify-daily --type=PARTITION_PERSISTENT --redundant-copies=1'
gf 'create region --name=sluice-llm-verify-ttl --type=PARTITION_PERSISTENT \
    --redundant-copies=1 --enable-statistics=true \
    --entry-time-to-live-expiration=30'

protoc -I . --descriptor_set_out=usage.desc --include_imports usage.proto
mkdir -p jar/META-INF/gemfire/protobuf && cp usage.desc jar/META-INF/gemfire/protobuf/
(cd jar && jar cf ../usage-types.jar META-INF)
gf 'deploy --jar=usage-types.jar'
gf 'list protobuf-types'
gf 'create index --name=verify_model --region=/sluice-llm-verify \
    --type=range --expression=model'
gf 'create index --name=verify_day --region=/sluice-llm-verify \
    --type=range --expression=day'
gf 'list indexes --with-stats'
```

### Writes and queries

```bash
# detail Put (Any)
g gemfire.v1.GemFire/Put -d '{"region_name":"sluice-llm-verify",
  "key":{"string":"v1|c1|b1|1"},
  "value":{"any":{"@type":"type.googleapis.com/am.ik.sluice.usage.verify.LlmUsageRecord",
    "client_id":"c1","model":"gpt","input_tokens":"10","output_tokens":"5"}}}'

# batched PutStream: first message config, then entries
g gemfire.v1.GemFire/PutStream -d @ <<'EOF'
{"config":{"region_name":"sluice-llm-verify-daily"}}
{"entries":[{"key":{"string":"v1|c1|b1|2026-12-02|llm.example.com|openai|gpt"},
  "value":{"any":{"@type":"type.googleapis.com/am.ik.sluice.usage.verify.DailyUsage",
    "client_id":"c1","boot_id":"b1","day":"2026-12-02","model":"gpt",
    "requests":"1","input_tokens":"10","output_tokens":"5","last_seq":"1"}}}]}
EOF

# GetStream: first config, then keys
g gemfire.v1.GemFire/GetStream -d @ <<'EOF'
{"config":{"region_name":"sluice-llm-verify-daily"}}
{"keys":[{"string":"v1|c1|b1|2026-12-02|llm.example.com|openai|gpt"}]}
EOF

# RemoveStream (sweep)
g gemfire.v1.GemFire/RemoveStream -d @ <<'EOF'
{"config":{"region_name":"sluice-llm-verify"}}
{"keys":[{"string":"v1|c1|b1|2026-12-02|llm.example.com|openai|gpt"}]}
EOF

# CAS: expected_value is the previous Any value
g gemfire.v1.GemFire/ReplaceIf -d '{"region_name":"sluice-llm-verify-daily",
  "key":{"string":"v1|c1|b1|2026-12-02|llm.example.com|openai|gpt"},
  "value":{"any":{"@type":"type.googleapis.com/am.ik.sluice.usage.verify.DailyUsage",
    "requests":"2","last_seq":"2"}},
  "expected_value":{"any":{"@type":"type.googleapis.com/am.ik.sluice.usage.verify.DailyUsage",
    "requests":"1","last_seq":"1"}}}'

# aggregates: alias every projection
g gemfire.v1.GemFire/Query -d '{"query":"SELECT d.day AS day, d.route AS route,
  d.api AS api, d.model AS model, SUM(d.requests) AS requests,
  SUM(d.input_tokens) AS input, SUM(d.output_tokens) AS output
  FROM /sluice-llm-verify-daily d WHERE d.day = $1
  GROUP BY d.day, d.route, d.api, d.model","parameters":[{"string":"2026-12-02"}]}'

# count, keys, TTL
g gemfire.v1.GemFire/EntryCount -d '{"region_name":"sluice-llm-verify-ttl"}'
g gemfire.v1.GemFire/KeySetStream -d '{"region_name":"sluice-llm-verify"}'
g gemfire.v1.GemFire/Get -d '{"region_name":"sluice-llm-verify-ttl","key":{"string":"k1"}}'
```

### Cleanup

```bash
gf 'destroy index --name=verify_model --region=/sluice-llm-verify'
gf 'destroy index --name=verify_day --region=/sluice-llm-verify'
gf 'destroy region --name=sluice-llm-verify'
gf 'destroy region --name=sluice-llm-verify-daily'
gf 'destroy region --name=sluice-llm-verify-ttl'
gf 'undeploy --jar=usage-types.jar'
gf 'list regions'          # original regions only
gf 'list protobuf-types'   # none
```

## Implementation steps

1. `LlmUsageSink` + `LlmUsageRecorder` (bounded queue, one in-flight batch, drop/written/failure
   metrics) and the filter's record points: `Reading.onEnd`, non-2xx/encoded/other_type, and
   `Exchange.abandon` (`outcome=abandoned`). Add `started_at`, `status`, `path`, request id,
   raw model, `client_id`.
2. GemFire Java client: proto + stubs in `sluice-proto`; `LocatorFollower`, `GemfireCluster`,
   `GemfireClient` ported from the Rust module; mTLS via Netty `SslContext`.
3. `GemfireUsageSink`: detail `PutStream`, daily CAS with `last_seq`, batch retry, queue drop.
4. Region/index/descriptor deployment docs (gfsh commands above) and the `.desc` build in the
   client build.
5. Tests run against an in-process gRPC mock server, never the production cluster:
   - `LlmUsageFilterTest` with a fake `LlmUsageSink` (one record per outcome; nothing but the
     queue offer on the relay path).
   - A GemFire mock gRPC server (`InProcessServerBuilder`, or a `TestPorts` port where a real
     channel is needed) implementing the subset the sink uses: Put, PutStream, Get, GetStream,
     RemoveStream, ReplaceIf, ContainsKey, EntryCount, KeySetStream, plus Query returning canned
     rows for the read API. Mirror the verified semantics: `Any` round-trip, ReplaceIf on an
     equal expected value, misses in-band (never NOT_FOUND), a missing region
     FAILED_PRECONDITION.
   - An xDS mock (ADS/EDS) naming the mock servers: ACK/NACK, locator order, backoff, and the
     known servers kept when an answer names none. This is the Java counterpart of the Rust
     `mock` feature, not a shared implementation.
   - Failure modes through the mock: UNAVAILABLE, a server stopping mid-batch, a NACKed EDS
     answer, an unreachable endpoint. Assert the relay output is unchanged, the queue stays at
     its bound, drops are counted, and `stop()` returns within the grace.
   - `sluice-it`: the sink pointed at an in-process mock over a real channel (plaintext; one
     self-signed mTLS case). The real cluster stays a manual verification only.
6. Docs: `.kb/llm-usage.md` (new) + README filter bullet + `.kb/metrics.md`.

## Open items

- Validate the xDS port (locator ADS/EDS, ACK/NACK, failover) against a mock and the real
  locators; the Rust demo is the reference.
- Decide whether detail is kept (TTL) or daily only.
- Consumer attribution: routes per user now (`route` + `client_id`); `credential` reserved
  (see "Decided").
- Query performance on a large detail region; indexes verified but composite/nested untested.
- Native image: the sink is optional and off by default; check the client native test if it is
  enabled (new protobuf/gRPC/TLS code is reachable in the image).

## Implemented (2026-12-02)

- `sluice-proto`: `gemfire/v1/gemfire.proto` (with `Query`), the three envoy xDS protos,
  `sluice/usage/v1/llm_usage.proto`; the build writes the descriptor to
  `target/classes/META-INF/gemfire/protobuf/sluice-llm-usage.desc` and attaches
  `sluice-proto-<version>-gemfire-types.jar` for `gfsh deploy`.
- `sluice-client/gemfire`: `GemfireCluster` (servers or locators, round-robin, set-aside,
  retry classes, streams, `Query`), `LocatorFollower` (ADS/EDS, ACK/NACK, order,
  1s -> 30s backoff, known servers kept), PEM TLS/mTLS (`server-name` overrides every
  address; unset verifies each address as itself, an IP against its IP SAN), a PKCS#1 RSA
  key read as PKCS#8.
- `sluice-client/usage`: `LlmUsageSink` (none/gemfire), `LlmUsageRecorder` (bounded queue,
  one batch in flight, 1s -> 30s backoff, drop/give-up counts, daemon, stop within grace),
  `GemfireUsageSink` (detail `PutStream`, daily `Get` -> `PutIfAbsent`/`ReplaceIf` guarded by
  `last_seq`), `LlmUsageProperties`/`LlmUsageConfiguration` (`sluice.client.llm-usage.*`).
- `LlmUsageFilter`: records `client_id`, `request_id` (X-Request-Id/X-Correlation-Id, else
  UUID), `started_at`/`ended_at`/`duration_ms`, `status`, `path`, raw model; at `onEnd`, at
  non-2xx/encoded/other_type, and at `abandon` (once). No record is built when the sink is
  `none`.
- Docs: `.kb/llm-usage.md`, README (filter bullet, "LLM usage storage" table),
  `.kb/metrics.md`.
- Tests (all in `sluice-client`, in-process service + locator): 13 in
  `GemfireClusterTest` (round-robin, failover, closed port, missing region, swaps, streams,
  query, xDS ACK/NACK/empty answer/order, mTLS, PKCS#1), `GemfireUsageSinkTest` (idempotent
  resend, later batch, stale batch, boots, missing region, key escaping),
  `LlmUsageRecorderTest` (drops, retry, give-up, graceful stop, nothing before start),
  `LlmUsageIsolationTest` (unreachable cluster: identical relay, drops counted, start and
  stop bounded), and `LlmUsageFilterTest` recording cases.
- Real cluster (read-only; no region/index/descriptor touched): xDS ADS/EDS through one
  locator's gRPC port with the Vault-issued mTLS pair advertised the three servers;
  `EntryCount`, `KeySetStream` and `Query` all succeeded, calls going round the servers.
  `server-name` must stay unset there: each server's certificate names its own IP, and one
  name cannot match all three.
- The sink's real-channel case lives in `sluice-client` (a Netty channel to an in-process
  service), not duplicated in `sluice-it`: it needs no full stack.

### Verified on the real cluster (2026-12-02, write path)

With permission, two `PARTITION_PERSISTENT` test regions, the descriptor from the build,
and two range indexes were created, then removed (regions, indexes, `undeploy`; the
cluster is back to its original regions and no protobuf types). The sink went through the
locator's xDS with mTLS: a batch of three records and a resend left 3 detail entries
(idempotent) and two daily aggregates with exact sums (`requests=2, errors=1, input=13` and
`1,0,7`), `last_seq` 2 and 3; `Get` parsed both `Any` values; the OQL `GROUP BY` query with
a `$1` parameter returned the exact rows. Aggregates come back as `int32` while they fit
and `int64` past that (checked with 7,000,000,000: no overflow).

### Decided

- Consumer attribution: routes are per user today, so `route` + `client_id` attribute the
  usage; `credential` stays a reserved, always-empty field for a future key-based split
  (a salted hash, never the key).

### Verified on a native image (2026-12-02)

`GemfireUsageNativeTest` (env-gated: `SLUICE_GEMFIRE_VERIFY_*`) ran under `-PnativeTest`
against the real cluster: xDS through the locator, mTLS, detail puts, the idempotent resend,
two daily aggregates with `last_seq`, and an OQL `GROUP BY` aggregate all succeeded on the
image (Netty TLS included, no extra reachability metadata). It skips in CI (no env).

Full stack, manual: the native client image (`-Pnative`) with `sink=gemfire` and the
`llm-usage` filter ran against the JVM sluice server (gRPC 8001, data plane 18000, token),
serving `localhost` to a real OpenAI compatible upstream. Two `POST /v1/chat/completions`
went through the tunnel (200, usage 34/172 and 35/20): the detail region got 2 records
(`route=localhost`, `api=openai`, model `deepseek-v4.1-flash`, outcome `complete`), the daily
aggregate 1 key with `requests=2, input=69, output=192, last_seq=2`; the client's
`sluice_client_filter_llm_tokens_total` (69/192) and the store's numbers agree. No errors in
either log.

Test resources `sluice-llm-native`, `sluice-llm-native-daily`, their indexes and the
deployed descriptor are still in the cluster (and the local server/client running) for a
manual look, to be removed on the maintainer's word.

### Still open

- Nothing blocking.
- Detail retention versus daily only: `detail=false` exists; the default keeps both.
- Native image with `sink=gemfire` is not exercised by CI (the sink is off by default).
