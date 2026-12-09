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
```

## Batching (optional)

By default each `count()` and `value()` call sends one request, exactly as before.

Turn on batching to send many points in one request:

```python
client = EzStat("your_api_key_here", batch=True)
```

With batching on:

- Points are kept in memory and sent together. A batch is sent when it holds 100 points,
  when it reaches 7 KB, or when its oldest point is one second old, whichever comes first.
- Points still waiting are sent when your program exits normally. That exit flush has about
  `timeout` seconds (5 when `timeout` is 0 or less), and a request already under way ends at
  its own timeout. Call `client.close()` to send them yourself, for example when a worker
  shuts down, or `client.flush()` to send them now and keep going.
- Batches reuse one open connection.
- Up to 10,000 points can wait. If more arrive, for example while the network is down, the
  oldest are dropped and counted.
- A batch is sent again only when nothing from it was stored: when the server answers 503 or
  429 with a `Retry-After` header (the client waits that long, up to 300 seconds, plus up to
  one second), or when the connection could not be opened. Only a failure to connect is
  retried besides those two answers. Each batch is tried at most three times. A batch that
  timed out or lost its connection is not sent again, because it may already be stored.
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
- Each point is timed when its batch arrives, normally within about a second of the call.
- Create one client and reuse it. If a process stops without exiting normally, for example
  when it is killed, the points still waiting in it are lost. The same goes for a process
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

If a reused connection breaks after the request was written, the point may already be stored, so
it is not sent again: the call returns `False` and is counted in `stats()["failed"]`.

Proxies come from the environment (`http_proxy`, `https_proxy`, `NO_PROXY`) when the connection
is opened, so variables set after `import ezstat` are honoured. A proxy set in code with
`urllib.request.install_opener()` is not used. With an `https://` proxy the client uses urllib and
a new connection per point.

## Endpoint

The default base URL is the batch endpoint `https://api.ezstat.dev/api/ez` (a trailing slash is
ignored). Without batching a point is posted to `https://api.ezstat.dev/ez`. Any other base URL is
used as given for both; one that only routes `/api/ez` needs a base URL that does not end in it.

## API

### `EzStat(api_key, timeout=5, batch=False, keepalive=True)`

Create a new EzStat client.

- `api_key` (str): Your EzStat API key
- `timeout` (int, optional): Request timeout in seconds. Defaults to 5. `None` means no
  request timeout. A timeout of 0 or less means no request timeout and a 5 second budget for
  `flush()` and `close()`.
- `batch` (bool, optional): Send points in batches (see above). Defaults to `False`.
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
- No external dependencies (uses stdlib only)

## License

MIT
