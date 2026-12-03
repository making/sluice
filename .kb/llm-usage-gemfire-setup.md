# GemFire for gRPC: production setup for the `llm-usage` sink

What a cluster needs for `sluice.client.llm-usage.sink=gemfire`: the gRPC extension, mTLS,
two regions, the usage descriptor, indexes, and the checks that they work. The client side
is [.kb/llm-usage.md](llm-usage.md).

Placeholders here (`<locator>`, `<server>`, `<ca.pem>`, ...) stand for your cluster's; keep
the real ones out of the repository.

## 1. Cluster and extension

- Tanzu GemFire 10.3.x with **Tanzu GemFire for gRPC 1.0.x** installed on every locator
  (the xDS control plane) and every server (the data plane).
- The locators serve ADS/EDS on their gRPC port (conventionally `50051`); the servers serve
  `gemfire.v1.GemFire` on theirs (`50052`). The locator's **membership** port (10334, what
  `gfsh connect` uses) is not the xDS port: the client's `gemfire.locators` names the gRPC
  one.
- For xDS, both locators and servers must advertise routable addresses
  (`gemfire.grpc.advertised-address`) so the locator can name the servers. Restart the
  cluster if that property is added.
- The client reaches the servers the locator names; it does not use the locator as a data
  proxy.

## 2. TLS and identities

- The client verifies each address it dials as itself: a host name against the certificate's
  DNS SAN, an IP against its IP SAN. Issue the server certificates with the SANs the client
  will use (every server's IP, or a DNS name).
- If the certificates do not name the addresses, set one `server-name` common to all of
  them (the name is then sent as SNI and verified for every server). A name that matches
  only one member's certificate fails on the others and the calls fail over past them.
- The client certificate is mTLS: signed by a CA the cluster trusts, with `clientAuth` in
  its EKU. Configure the client to present it (`cert-pem`/`key-pem`).
- If the cluster authenticates callers (bearer token via a `SecurityManager`), set
  `gemfire.token`; grant that identity `DATA:READ` and `DATA:WRITE` on both regions.
- The client sends no SNI when the address is an IP; a cluster that rejects an IP as SNI
  still accepts the connection (no SNI is sent).

## 3. Regions

Two regions, never mixed (OQL resolves a field path across a whole region, so one region
holding both message types doubles the sums). Create them once, online:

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

- `--enable-statistics` is a **region** attribute (not `start server
  --enable-time-statistics`). Without it expiration fails: "Statistics must be enabled for
  expiration".
- The default expiration action is `invalidate`, which leaves a tombstone the entry count
  still counts; `destroy` is what retention means. `5184000` seconds is 60 days; choose your
  own, or omit the TTL and sweep (below).
- `redundant-copies=1` survives one member's loss. Sizing: a detail record is a few hundred
  bytes, a daily aggregate about one; the daily region is small, the detail region grows
  with requests × retention.
- If the client's region names differ, set `sluice.client.llm-usage.detail-region` /
  `daily-region` to match.

## 4. Descriptor

OQL reads the `Any` values' fields only after the types are registered cluster-wide. The
build produces a deployable JAR (`sluice-proto-<version>-gemfire-types.jar`, the `.desc`
under `META-INF/gemfire/protobuf/`):

```text
mvn -pl sluice-proto package -DskipTests
gfsh> deploy --jar=sluice-proto-<version>-gemfire-types.jar
gfsh> list protobuf-types
```

Expected:

```text
type.googleapis.com/am.ik.sluice.usage.v1.LlmUsageRecord
type.googleapis.com/am.ik.sluice.usage.v1.DailyUsage
```

- Deploy it **before** the first write with a field-using query, and before any OQL that
  names a field. `SELECT *` works without it; field access does not.
- When `llm_usage.proto` changes, build again and `undeploy` the old JAR then `deploy` the
  new one. Added fields are wire-compatible with the records already stored; values written
  before the change read the new fields as their defaults.

## 5. Indexes

For the `llm-usage` queries (`day`, `model`, and per client):

```text
gfsh> create index --name=usage_daily_day --region=/sluice_llm_usage_daily \
        --type=range --expression=day
gfsh> create index --name=usage_daily_client --region=/sluice_llm_usage_daily \
        --type=range --expression=client_id
gfsh> create index --name=usage_daily_route --region=/sluice_llm_usage_daily \
        --type=range --expression=route
gfsh> create index --name=usage_model --region=/sluice_llm_usage \
        --type=range --expression=model
gfsh> list indexes --with-stats
```

Indexes on `Any` fields work; `Valid Index` should be `true` and the usage statistics show
them used. Composite and nested expressions are untested. Rerunning `create index` for one
that exists reports `IGNORED ... already exists` on that member (not a failure); check the
result with `list indexes`.

## 6. Client configuration

```properties
sluice.client.llm-usage.sink=gemfire
sluice.client.llm-usage.gemfire.locators=<locator-1>:50051,<locator-2>:50051
sluice.client.llm-usage.gemfire.ca-pem=<ca.pem>
sluice.client.llm-usage.gemfire.cert-pem=<client.pem>
sluice.client.llm-usage.gemfire.key-pem=<client.key>
# only when the certificates do not name the addresses:
# sluice.client.llm-usage.gemfire.server-name=<common-name>
# sluice.client.llm-usage.gemfire.token=<bearer-token>
```

Give every locator, comma separated: they are tried in order, the first answering followed
until its subscription fails or ends, then the next; a round of them is retried after 1s,
doubling to 30s while none answers. The servers may be given directly instead
(`gemfire.servers=<server>:50052,...`, no locator). Nothing waits for the cluster at
startup: records queue (bounded) and drop with a counter while it is down.

## 7. Checks

Confirm the regions took their attributes (TTL action `DESTROY`, statistics, redundancy):

```text
gfsh> describe region --name=/sluice_llm_usage
gfsh> describe region --name=/sluice_llm_usage_daily
```

With the descriptor deployed and a few requests recorded:

```text
gfsh> query --query="SELECT COUNT(*) AS keys FROM /sluice_llm_usage_daily d"
gfsh> query --query="SELECT d.day AS day, SUM(d.requests) AS requests, SUM(d.errors) AS errors FROM /sluice_llm_usage_daily d GROUP BY d.day"
gfsh> query --query="SELECT d.model AS model, SUM(d.requests) AS requests FROM /sluice_llm_usage_daily d GROUP BY d.model"
```

[scripts/llm-usage-queries.gfsh](../scripts/llm-usage-queries.gfsh) is a fuller collection
for `gfsh run --file=...` (connect first).

The client's own check against a real cluster is the env-gated
`GemfireUsageNativeTest` (JVM or `-PnativeTest`): set
`SLUICE_GEMFIRE_VERIFY_LOCATOR`, `_CA`, `_CERT`, `_KEY` (and optionally the region names) and
run it; it writes a batch, resends it, reads the aggregates and runs an OQL aggregate. It
creates and removes nothing: the regions and the descriptor must exist.

## 8. Retention and operations

- **TTL (preferred)**: the `entry-time-to-live-expiration` above destroys detail entries
  after 60 days. It changes online:
  `alter region --name=/sluice_llm_usage --entry-time-to-live-expiration=<seconds>
  --entry-time-to-live-expiration-action=destroy` (verified). Entries written before the
  change keep the TTL they were written with; the new one applies to entries written after.
- **Sweep**: without a TTL, periodically read the region's keys (`KeySetStream`) and remove
  the ones past the window (`RemoveStream`). Each client writes its own keys
  (`v1|<client>|<boot>|...`), so a client can sweep only its own.
- **Daily aggregates are kept**: they are small and are the reporting record.
- **Capacity**: watch `EntryCount`, the index usage statistics, and the partition's
  redundancy; a server that leaves loses a `redundant-copies=1` copy only.
- **Descriptor upgrades**: `undeploy` then `deploy`; OQL fails with "type not found" while
  none is deployed.
- **Shutdown**: the client flushes within `sluice.client.llm-usage.grace`; the queue is
  bounded and nothing is replayed unboundedly, so a cluster outage costs the queued and
  dropped records only, never the tunnel.

## 9. Troubleshooting

| Symptom | Cause |
|---|---|
| `UNAVAILABLE: io exception ... No subject alternative DNS name matching` | the dialed address is not in the certificate; fix the SANs, or set one common `server-name` |
| `illegal parameter` during the handshake | SNI that matches no certificate name; set `server-name` to one the certificates carry |
| `Failed ALPN negotiation` | the address is not the gRPC/xDS port (e.g. the locator's membership port), or TLS is not the gRPC one |
| `no servers: no locator answers` | the locator's xDS port, TLS, or `advertised-address` of the servers |
| `FAILED_PRECONDITION: Region not found` | `detail-region`/`daily-region` names, or the regions were not created on every member |
| `Statistics must be enabled for expiration` | the region lacks `--enable-statistics=true` |
| OQL sums are doubled | both message types in one region — use two regions |
| `UNIMPLEMENTED` from a query | a projected field is OQL `UNDEFINED` (null); project only fields always set |
| a field-based query fails without a descriptor | `deploy` the types JAR, `list protobuf-types` |
| a `gfsh run` script stops early | a `;` in a line (even quoted) splits it; a failing command ends the script |
| aggregate values look wrong as `0` | the column is `int32` while small and `int64` past that; read the oneof case |

## 10. The usage dashboard's identity

`sluice-llm-usage-dashboard` reads the same regions through `GemFire/Query` and needs no
write path ([.kb/llm-usage-dashboard.md](llm-usage-dashboard.md)). Issue it its own client
certificate, as for any client, and grant that identity **`DATA:READ` only** on
`/sluice_llm_usage` and `/sluice_llm_usage_daily`. Nothing in the dashboard calls a write
method, and the identity should not be able to.

Its configuration is `sluice.llm-usage.gemfire.*` (the same locator / server / mTLS /
token keys as the sink), plus `sluice.llm-usage.daily-region` and `detail-region`. A
separate certificate per client is the rule; do not reuse the sink's identity.

The recent-requests view, the outcome breakdown, the hourly view and the latency
distribution read the detail region, all windowing it by `started_at` (the hourly view
also groups by `started_at / 3600000`, the distribution by `duration_ms / 1000`). Create
this index on every member once (the daily views do not need it):

```text
gfsh> create index --name=usage_detail_started --region=/sluice_llm_usage \
        --type=range --expression=started_at
gfsh> list indexes --with-stats
```

Indexes on `Any` fields work; check `Valid Index=true` and the usage statistics. Rerunning
`create index` for an existing one reports `IGNORED ... already exists` on that member.
