Difficulty: Medium

# sluice-client: a per-route in-flight limit, answered 429

An upstream LLM API allows 4 requests in flight; the route serving it must hold the
total at 4 over every node, which no server-side point can count: `Router.pick` sees
one node's share, and a cluster-wide counter would need a distributed semaphore (a
lock per request, leaking on a node that dies). The client is the only place that
sees every node's traffic for a route at once: one filter instance per route is
shared by all node streams (`TunnelClient`: "the filters of its routes, shared by
every node stream"), and filters already answer a request in the upstream's place
(`llm-guard` answers 400 / 413).

So the limit is a built-in filter, `concurrency`:

- `args.max` (required, > 0) requests in flight on the route; `args.retry-after`
  (seconds, default 1) on the 429.
- One counter per route key, held by the factory (a `Filters` instance's singleton),
  not by the filter instance: a route with several upstream entries (weights) gets
  one filter per entry, and they must share the route's count. Two uses on one route
  naming different `max` stop the client's start.
- In flight from the request head (the filter's `onRequest`) to the end of the
  response: release at the response body's `onEnd` (complete or cut), at `onResponse`
  when bodiless, and at `abandon()` (no response will come). A request over the limit
  is not counted; it gets `429` with `Retry-After` and a body, in the upstream's
  place, at once.
- `paths` scopes the limit (the chain calls the filter only for matching paths);
  unset = every request. LLM routes usually limit `/v1/*` only.
- Metrics: in flight as a gauge and refusals as a counter, by route, following the
  existing filters' meter names.

Constraints to document (README "Filters", `.kb/client-filters.md`):

- Any filter on a route makes it `force-http1`: the server answers its h2 streams
  `421`, browsers retry over HTTP/1.1, an h2-only client does not. The limit is
  therefore HTTP/1.1 as every filter is.
- The total is exact while one client process serves the route; two clients serving
  it count 4 each (no shared state between processes), as the server's nodes share
  nothing either.
- A refused request ends its connection, as every local answer does.
- The 429 is the client's: the server relays it as an ordinary response, so the
  access log / flume shows no `status=429` line; the client's meters do.

Acceptance: unit tests for the counter across two connections and the release paths
(body end, cut, bodiless, abandon, a later filter's local answer), the 429 and its
`Retry-After`, `paths` scoping, and a conflicting `max` refused at start; one
end-to-end test through the real server (two concurrent requests, `max=1`, the
second answered 429) if the existing filter E2E harness makes it cheap. README and
`.kb/client-filters.md` updated; no benchmark tests.
