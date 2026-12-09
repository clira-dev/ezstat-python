# Changelog

## 0.2.2 (unreleased)

- Fix (review M1): a client made by `pickle.loads`, `copy.copy` or `copy.deepcopy` is fork-safe like
  one made with `EzStat(...)`: it is registered for the fork hook, and the connection pool also
  checks the process id and drops inherited idle connections (without closing them) when it changed.

- Without batching, a client keeps and reuses its connections (up to 8 idle, closed after 15 s
  idle; http.client, with the proxy rules of urllib). `EzStat(..., keepalive=False)` opens a new
  connection per point as 0.2.1 did. `close()` also closes the idle connections.
- A request that fails after it was written is not retried: the point may already be stored. The
  call returns `False` and is counted failed.
- A timeout of 0, a negative number, `None` or a non-number means no request timeout on the
  single-point path too (0.2.1 passed it to the socket, where 0 means non-blocking and fails).
- The redirect opener is built per call, not at import, so proxy variables set after
  `import ezstat` are honoured (the keep-alive path reads them when it opens a connection).
- One rule for an error answer in every SDK: `status` is `"error"`, or `error` is a non-empty
  string or `true`. `{"error":0}`, `[]`, `{}` and `{"Status":"error"}` are not errors. Only the
  first 64 KiB of an answer are read.
- A trailing slash on a base URL ending in `/api/ez` no longer changes the endpoint.
- README: the Connections and Endpoint sections.

## 0.2.1 (unreleased)

- Single points are sent as `POST /ez` with the key in the form body, never in the URL (they were a
  GET with the key in the query string). A base URL ending in `/api/ez` (the default) is swapped
  for `/ez`; any other base URL is used as given.
- An HTTP 200 whose body says `{"status":"error"}` (or has a non-empty `error`) returns `False`.
- Redirects are not followed (urllib re-sent a 301/302 as a GET to the new location).
