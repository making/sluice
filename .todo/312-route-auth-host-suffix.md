Difficulty: Medium

# route auth: one policy for a host suffix (`*.llm.example.com`)

`sluice.route.auth.[<route key>]` resolves only an exact literal host / route key, so several
literal-host routes need one auth block each. A route declared with a client `host-pattern` can be
grouped today only by keying auth with that regex text, which requires the routing itself to be one
pattern route.

- An auth key starting `*.` is a suffix policy: `*.llm.example.com` covers `a.llm.example.com` and
  `a.b.llm.example.com`, not the apex.
- Matched against the host the request was routed by (port stripped, case-insensitive), not the
  route key: a `host-pattern` route's key is its regex, so matching the key would silently leave it
  unprotected.
- Precedence: the route's literal host (exact), its route key (exact), then the most specific suffix.
  `*` alone stays the catch-all route's exact key.
- Unreadable connections (TLS passthrough / non-HTTP) are refused conservatively when the host is
  unknown and suffix policies exist; tcp routes are not affected.
- Console `Auth:` shows a suffix policy for literal route keys only; pattern routes cannot be
  resolved statically.

Docs: README "Route authentication", `.kb/route-auth.md`, `application.properties`.
