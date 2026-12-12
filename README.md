# EzStat Python SDK

Simple stat tracking for your Python apps.

## Installation

```bash
pip install ezstat-client
```

The package is named `ezstat-client` and imports as `ezstat`. An unrelated PyPI package called `ezstat` also imports as `ezstat`, so keep only one of the two in an environment.

## Usage

```python
from ezstat import EzStat

# Initialize with your API key
client = EzStat("your_api_key_here")

# Track counts (increment by 1)
client.count("page_views")
client.count("api_requests")
client.count("user_signups", increment=5)  # Increment by 5

# Track values
client.value("load_time", 42.5)
client.value("response_size", 1024)
client.value("temperature", 23.7)

# Points are batched (on by default); close() sends what is still waiting (also done at exit)
client.close()
```

## Batching (on by default)

Since 0.4.0, `count()` and `value()` keep points in memory and send them together. Pass
`batch=False` (or `batching=False`) to send each point in its own request, as 0.2 did by
default:

```python
client = EzStat("your_api_key_here", batch=False)
```

The flush interval is per client:

```python
client = EzStat("your_api_key_here")  # 10 s (default)
client = EzStat("your_api_key_here", fast=True)  # 1 s
client = EzStat("your_api_key_here", flush_interval=20)  # 20 s; above 30 s it is clamped to 30 s
client = EzStat("your_api_key_here", flush_jitter=0)  # no jitter: exactly the interval
```

With batching on:

- A batch is sent when it holds 1,000 points or when its oldest point is 10 seconds old,
  whichever comes first. The 10 seconds are spread by `flush_jitter` (default 0.2): each timed
  flush waits the interval in use times a factor drawn between 0.8 and 1.2, drawn again for
  every flush, so processes started together do not all flush at the same moment. A full batch
  never waits. A request never carries more than 1,000 points (the server takes at
  most 1000 points or 1,000,000 bytes per request) or 64 KiB of JSON; more points are split.
  Typical points are 50-90 bytes each, so the 64 KiB cap usually triggers first; that is
  intended.
- The 10 seconds are the `flush_interval` option, per client. An interval above 30 seconds is
  clamped to 30 seconds; zero, a negative number or something that is not a number means the
  default 10 seconds. The scheduled wait is that interval times a factor drawn uniformly from
  0.8 to 1.2 (`flush_jitter`, default 0.2), so a flush waits 8 to 12 seconds by default and
  0.8 to 1.2 seconds in fast mode; `flush_jitter=0` makes a scheduled flush wait exactly the
  interval. The jittered wait is not clamped to 30 seconds: a 30-second interval may wait up
  to 36 seconds.
- `fast=True` sends after 1 second instead of 10, for alert-critical keys. An explicit
  `flush_interval` wins over `fast`; the default stays 10 seconds.
- Alert delay can be up to the flush interval (plus up to 20% from jitter); use fast mode for
  alert-critical keys.
- Flush times are randomized by up to 20% to spread load.
- Points still in the buffer when the process is killed or ends without a normal exit are not sent unless flush or close was called first.
- Points still waiting are sent when your program exits normally. That exit flush has about
  `timeout` seconds (5 when `timeout` is 0 or less), and a request already under way ends at
  its own timeout. Call `client.close()` to send them yourself, for example when a worker
  shuts down, or `client.flush()` to send them now and keep going.
- A batch of 10 points or more is compressed with zstd (level 3) when this Python has zstd
  (`compression.zstd` in Python 3.14+, or the `zstandard` package if installed); smaller
  batches go uncompressed. If the server answers 415, or 400 to a compressed body, the same
  batch is sent again uncompressed and the client stops compressing. `compress=False` turns
  compression off.
- Each point carries the second it was recorded (`t`). Each batch carries one batch id
  (`"batch": "<sender>:<seq>"`, also sent as the `X-Ez-Batch-Id` header), and each point an
  `ikey` derived from it. A retry sends the same bytes, so a batch that was partly stored before
  an error is not stored twice.
- A batch is retried on 502 and 504, on a timeout and on a lost or refused connection, with
  exponential backoff and jitter (0.5 s base, 30 s cap; a `Retry-After` header is honoured, up
  to 300 seconds). A 429 or 503 with a usable `Retry-After`
  (seconds or an HTTP date) waits that long; one without it is retried with the same backoff.
  If every try gets a 429 or 503 without `Retry-After`, the batch is not counted failed: its
  points go back to the front of the buffer in their original order with their original `t`
  (the batch cap is not lowered), the client waits before sending again, and they leave again
  as normal batches. They are dropped (and counted as dropped) only if the 10,000-point buffer
  overflows. An answer whose body says "do not retry" (looked for in the first 64 KiB, any
  case) is final whatever
  its status. Each batch is tried at most five times (`max_tries`). Any other answer, 4xx
  included, is not retried.
- Adaptive batch size: a client starts with at most 1,000 points per batch. When a batch of
  more than 100 points gets a 429 with `Retry-After`, the client lowers its cap to 100 for the
  rest of its life and puts those points back at the front of the buffer, in their original
  order and with their original `t`; they go out again as new batches of at most 100 points
  and are not counted as failed or dropped (the buffer bound still applies). A 429 for a batch
  of 100 points or fewer is retried as it is. `client.batch_points_cap` shows the current cap
  (read-only).
- Batches reuse one open connection.
- Up to 10,000 points can wait. If more arrive, for example while the network is down, the
  oldest are dropped, counted in `client.stats()["dropped"]` (also `client.dropped`), and
  passed to `on_drop(n, total)` when you give one.
- `count()` and `value()` return `True` when the point is queued.
- `client.stats()` returns how many points were sent, failed and dropped. With batching off
  `sent` counts the points the server answered with HTTP 200; with batching on it counts the
  points the server accepted.
- Your API key never appears in an error message or a log line. Batches that could not be
  sent are logged to the `ezstat` logger, which stays silent unless you configure logging.
  When the exit flush could not send points and you set up no logger, it writes one line to
  standard error with the number of points only.

Good to know:

- The server stores a batch whole or not at all. The client checks each stat name and number
  before queueing it, so one invalid point does not hold back the others; `count()` and
  `value()` return `False` for a point they refuse. Use each stat name for one kind of point:
  counts or values.
- Each point is timed when it is recorded (whole seconds, from this machine's clock).
- Create one client and reuse it. If a process stops without exiting normally, for example
  when it is killed, the points still waiting in it are not sent. The same goes for a process
  that ends with `os._exit()`, which is how `multiprocessing` fork workers end: they never
  flush, so close the client yourself there.
- A client can be pickled or copied; the copy starts empty and sends one point per request.
- With an `https://` proxy set for the API URL the client cannot batch, so it sends one point
  per request instead of ignoring the proxy. A plain `http://` proxy is used for batches, and
  the credentials in its URL are sent to it.

## Connections

Without batching, each client keeps up to 8 idle connections to the API and reuses them, so a
program that records many points does not pay for a new TCP and TLS connection each time. An
idle connection is closed after 15 seconds, before a server's own idle limit, and a connection
the server has closed is never picked. `client.close()` closes the idle ones; the client still
works afterwards. Pass `keepalive=False` for a new connection per point.

Without batching, if a reused connection breaks after the request was written, the point may
already be stored, so it is not sent again: the call returns `False` and is counted in
`stats()["failed"]`. Batches are retried safely (see "Batching").

Proxies come from the environment (`http_proxy`, `https_proxy`, `NO_PROXY`) when the connection
is opened, so variables set after `import ezstat` are honoured. A proxy set in code with
`urllib.request.install_opener()` is not used. With an `https://` proxy the client uses urllib and
a new connection per point.

## Endpoint

The default base URL is the batch endpoint `https://api.ezstat.dev/api/ez` (a trailing slash is
ignored). Without batching a point is posted to `https://api.ezstat.dev/ez`. Any other base URL is
used as given for both; one that only routes `/api/ez` needs a base URL that does not end in it.

## API

### `EzStat(api_key, timeout=5, batch=True, keepalive=True, batching=None, compress=True, max_tries=5, backoff_base=0.5, on_drop=None, flush_interval=None, fast=False, flush_jitter=0.2)`

Create a new EzStat client.

- `api_key` (str): Your EzStat API key
- `timeout` (int, optional): Request timeout in seconds. Defaults to 5. `None` means no
  request timeout. A timeout of 0 or less means no request timeout and a 5 second budget for
  `flush()` and `close()`.
- `batch` (bool, optional): Send points in batches (see above). Defaults to `True`; `False`
  sends each point at once. `batching`, when given, wins over `batch`.
- `compress` (bool, optional): zstd for batches of 10 points or more. Defaults to `True`.
- `max_tries` (int, optional): tries per batch, the first included. Defaults to 5, at most 20.
- `backoff_base` (float, optional): base of the retry backoff in seconds. Defaults to 0.5.
- `on_drop` (callable, optional): `on_drop(n, total)`, called when the buffer is full and its
  oldest point is dropped.
- `flush_interval` (float, optional): seconds a point may wait before its batch goes out.
  Defaults to 10. Above 30 it is clamped to 30; zero, a negative number or a non-number means
  the default 10 (also when `fast=True`). The scheduled wait is this interval times the jitter
  factor. `client.flush_interval` holds the value in use.
- `fast` (bool, optional): send after 1 second instead of 10. Defaults to `False`. An explicit
  `flush_interval` wins over it.
- `flush_jitter` (float, optional): spread of the timed flush. Each timed flush waits the
  interval in use times a factor drawn from `[1 - flush_jitter, 1 + flush_jitter]`, again for
  every flush. Defaults to 0.2 (8 to 12 seconds on the default interval, 0.8 to 1.2 seconds in
  fast mode); `0` turns it off (the wait is exactly the interval); values above 0.5 count as
  0.5. The jittered wait is not clamped to 30 seconds. A full batch, `flush()`, `close()`, the
  exit flush and retries are never delayed by it.
- `keepalive` (bool, optional): Without batching, keep connections open and reuse them for the
  next points (see "Connections"). Defaults to `True`; `False` opens a new connection for every
  point, as 0.2.1 did.

### `client.count(stat, increment=1)`

Increment a stat by a count.

- `stat` (str): Stat name
- `increment` (int, optional): Amount to increment. Defaults to 1.
- Returns: `True` on success, `False` on error

### `client.value(stat, val)`

Record a value for a stat.

- `stat` (str): Stat name
- `val` (int|float): Value to record
- Returns: `True` on success, `False` on error

### `client.flush(timeout=None)`

With batching on: sends every queued point now, for up to `timeout` seconds (defaults to the
client's timeout). It never waits longer: a batch it could not start stays queued, and a batch
it started and could not store is counted failed.

### `client.close(timeout=None)`

With batching on: sends the points still waiting, for up to about `timeout` seconds
(defaults to the client's timeout), then stops. Points recorded after `close()` are refused.

### `client.stats()`

Returns a dict with the number of points `sent`, `failed` and `dropped` so far.
`client.dropped` is the dropped count alone.

## Error Handling

The SDK fails silently by design - tracking errors should never crash your app. All methods return `True` on success and `False` on failure. With batching on, `True` means the point is queued; `client.stats()` shows what happened to it.

```python
success = client.count("page_views")
if not success:
    # Handle error (optional)
    pass
```

## Requirements

- Python 3.7+
- No external dependencies (uses stdlib only). zstd compression uses `compression.zstd`
  (Python 3.14+) or the optional `zstandard` package; without either, batches go uncompressed.

## License

MIT
