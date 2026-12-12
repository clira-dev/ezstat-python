# Changelog

## 0.4.2

- Test wording cleanup.

## 0.4.1

- Retries: a 429 or 503 with a usable `Retry-After` honours it. Without one it is retried with
  the usual backoff and jitter (5 tries in all); if every try fails, the batch is not counted
  failed or lost: its points go back to the front of the buffer (same order, same `t`, cap not
  lowered), the client waits before sending again, and they are dropped only if the buffer
  (10,000 points) overflows. An answer whose body says "do not retry" (first 64 KiB, any case)
  is final whatever its status, even with `Retry-After`. 502, 504, timeouts and lost
  connections are retried as before.
- Adaptive batch size: when a batch of more than 100 points gets a 429 with `Retry-After`, the
  client lowers its cap to 100 points for the rest of its life and puts the points back at the
  front of the buffer (same order, same `t`), to go out as new batches of at most 100. Not
  counted as failed or dropped; the buffer bound still applies. A 429 for 100 points or fewer
  is retried as it is. New read-only `client.batch_points_cap` (1000 at first).
- Flush jitter: a timed flush now waits the flush interval in use (10 s by default, 1 s in fast
  mode, or an explicit `flush_interval`) times a factor drawn uniformly from 0.8 to 1.2, drawn
  again for every flush (not once per process; a forked child draws its own), so clients
  started together no longer flush in lockstep: 8 s to 12 s on the default interval, 0.8 s to
  1.2 s in fast mode. New option `flush_jitter` (default 0.2; `0` turns it off, so the wait is
  exactly the interval; clamped to 0..0.5). The jittered wait is not clamped to 30 s: a 30 s
  interval may wait up to 36 s. Full (1,000-point / 64 KiB) batches still go out at once, and
  `flush()`, `close()`, the exit flush and retries are not delayed; backoff is unchanged.
- New module names `FLUSH_JITTER`, `MAX_FLUSH_JITTER`, `flush_jitter_option()` and
  `flush_wait()`.

## 0.4.0 (unreleased)

- Batching is on by default. `EzStat(..., batch=False)` (or `batching=False`) sends each point at
  once, as 0.2 did by default.
- A batch goes out at 1,000 points or when its oldest point is 10 s old, on `flush()`, on
  `close()` and at a normal exit (atexit). Requests carry at most 1,000 points and 64 KiB of
  JSON; larger sets are split. Typical points are 50-90 bytes, so the 64 KiB cap usually
  triggers first.
- The flush interval is per client: `EzStat(..., flush_interval=<seconds>)`, default 10. Above
  30 s it is clamped to 30 s; zero, a negative number or a non-number means the default 10 s.
  `EzStat(..., fast=True)` uses 1 s instead of 10 s; an explicit `flush_interval` wins over it.
  The scheduled flush wait is that interval times the flush jitter of 0.4.1 (0.8 to 1.2 times
  the interval; `flush_jitter=0` gives exactly the interval). Alert delay can be up to the
  flush interval (plus up to 20% from jitter); use fast mode for alert-critical keys. Flush times are randomized by up to 20% to spread load.
  Points still in the buffer when the process is killed or ends without a normal exit are not sent unless flush or close was called first.
- Batches of 10 points or more are zstd-compressed (level 3) when Python has zstd
  (`compression.zstd` 3.14+, or `zstandard`); single points and small batches go uncompressed.
  A 415, or a 400 to a compressed body, sends the same batch again uncompressed and turns
  compression off for the client. `compress=False` opts out.
- One batch id per request (`"batch": "<sender>:<seq>"` in the body and the `X-Ez-Batch-Id`
  header) and one `ikey` per point derived from it; every point carries the second it was
  recorded (`t`). A retry re-sends the same bytes, so a partly stored batch is not stored twice.
- Retries: 429, 502, 503, 504, timeouts and network errors (also after the request was written),
  with exponential backoff and jitter (0.5 s base, 30 s cap, `Retry-After` honoured), at most 5
  tries (`max_tries`). Other 4xx answers are not retried. A batch put back by a flush or close
  budget keeps its bytes and its tries.
- `on_drop(n, total)` callback and `client.dropped` for points dropped when the 10,000-point
  buffer is full; `stats()["dropped"]` as before. `backoff_seconds()` and `batch_ikey()` are public.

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
