# ezstat-client

A tiny Python client for **[EzStat](https://ezstat.dev/?ref=pypi)**, a simple hosted metrics API that is drop-in StatHat compatible. Standard library only, Python 3.9+.

```bash
pip install git+https://github.com/clira-dev/ezstat-python   # PyPI package coming soon
```
```python
from ezstat_client import EzStat
ez = EzStat("YOUR_API_KEY")

ez.count("signups")                      # +1 (stat is created on first write)
ez.value("checkout latency ms", 142)
ez.batch([
    {"stat": "a", "count": 1},
    {"stat": "b", "value": 1.6, "t": 1700000000, "ikey": "id-1"},
])
ez.list_stats()
ez.get_stat("signups", start="2026-12-01T00:00:00Z")
```
- Single writes use the StatHat-compatible form `POST https://api.ezstat.dev/ez`. `batch` sends JSON `{"ezkey","data":[{stat, count|value, t?, ikey?}]}`. A batch is all-or-nothing.
- By default a rejected write still returns HTTP 200 with `{status:"error", msg:"..."}` (for example past the datapoint quota). The client treats that as a failure and raises `EzStatError` with the `msg`. Pass `strict=True` to send `X-EzStat-Strict: 1`, which turns those rejections into real HTTP errors (429 when the datapoint quota is exceeded).
- There is no alerts API in this client. Manage alerts in the dashboard, or through the MCP server on paid plans.
- Reads use the v1 API with a Bearer key. v1 error bodies are `{error: string}`.
- Sends its own User-Agent, because EzStat's edge blocks the default `Python-urllib` one.
- Stat names: up to 128 characters of letters, numbers, spaces, `.`, `_` and `-`.
- AI agents: MCP is on paid plans — `npx ezstat-mcp-server` or https://mcp.ezstat.dev.

Note: the PyPI name `ezstat` belongs to an unrelated statistics library, so install **`ezstat-client`**.

Plans: Free $0 (no card, limited free spots; 10 stats, 300k datapoints/month, 30-day retention), Indie $19, Pro $49, Scale $99 a month. Docs: https://ezstat.dev/docs · MIT licensed.
