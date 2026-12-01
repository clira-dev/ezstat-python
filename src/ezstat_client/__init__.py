"""EzStat client: standard library only. API reference: https://ezstat.dev/docs"""
from __future__ import annotations

import json
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from typing import Any, Iterable, Mapping, Optional, Union

__all__ = ["EzStat", "EzStatError"]
__version__ = "0.1.0"

_STAT_RE = re.compile(r"^[A-Za-z0-9 ._-]{1,128}$")
# EzStat's edge blocks the default "Python-urllib/x.y" User-Agent, so always send our own.
_UA = f"ezstat-client-python/{__version__} (+https://ezstat.dev)"


class EzStatError(Exception):
    def __init__(self, message: str, status: Optional[int] = None, body: Any = None, msg: Optional[str] = None):
        super().__init__(message)
        self.status, self.body = status, body
        self.msg = msg if msg is not None else _message_from(body)


def _message_from(body: Any) -> Optional[str]:
    if isinstance(body, dict):
        value = body.get("msg", body.get("error"))
        return value if isinstance(value, str) else None
    return None


class EzStat:
    def __init__(
        self,
        api_key: str,
        *,
        base_url: str = "https://api.ezstat.dev",
        timeout: float = 5.0,
        strict: bool = False,
    ):
        """If strict is True, writes send X-EzStat-Strict: 1 (429 when the datapoint quota is exceeded).

        Either way, a 200 body with status 'error' raises EzStatError carrying msg.
        """
        if not api_key:
            raise ValueError("api_key is required (get one at https://ezstat.dev)")
        self.api_key, self.base_url, self.timeout, self.strict = api_key, base_url.rstrip("/"), timeout, bool(strict)

    # writes: StatHat-compatible /ez
    def count(self, stat: str, count: int = 1, *, timestamp: Union[int, float, datetime, None] = None, ikey: Optional[str] = None) -> Any:
        return self._ez(stat, {"count": str(int(count))}, timestamp, ikey)

    def value(self, stat: str, value: float, *, timestamp: Union[int, float, datetime, None] = None, ikey: Optional[str] = None) -> Any:
        return self._ez(stat, {"value": repr(float(value))}, timestamp, ikey)

    def batch(self, items: Iterable[Mapping[str, Any]]) -> Any:
        """POST JSON {ezkey, data:[{stat, count|value, t?, ikey?}]}. The batch is all-or-nothing."""
        data = [self._batch_item(item) for item in items]
        body = json.dumps({"ezkey": self.api_key, "data": data}, separators=(",", ":")).encode()
        headers = {"User-Agent": _UA, "Content-Type": "application/json"}
        headers.update(self._strict_headers())
        return self._send(urllib.request.Request(self.base_url + "/ez", data=body, method="POST", headers=headers))

    # reads: v1 API with Bearer auth
    def list_stats(self) -> Any:
        return self._v1("/api/v1/stats")

    def get_stat(self, name: str, *, start: Union[str, datetime, None] = None, end: Union[str, datetime, None] = None) -> Any:
        qs = {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in (("from", start), ("to", end)) if v}
        path = "/api/v1/stats/" + urllib.parse.quote(name, safe="")
        return self._v1(path + ("?" + urllib.parse.urlencode(qs) if qs else ""))

    def _batch_item(self, item: Mapping[str, Any]) -> dict:
        stat = item.get("stat")
        if not isinstance(stat, str) or not _STAT_RE.match(stat):
            raise EzStatError(f'Invalid stat name "{stat}": max 128 chars of letters, numbers, spaces, . _ -')
        if item.get("count") is None and item.get("value") is None:
            raise EzStatError(f'Batch item "{stat}" needs count or value')
        out: dict[str, Any] = {"stat": stat}
        if item.get("count") is not None:
            out["count"] = int(item["count"])
        if item.get("value") is not None:
            out["value"] = float(item["value"])
        ts = item["t"] if item.get("t") is not None else item.get("timestamp")
        if ts is not None:
            out["t"] = int(ts.timestamp() if isinstance(ts, datetime) else ts)
        if item.get("ikey") is not None:
            out["ikey"] = str(item["ikey"])
        return out

    def _strict_headers(self) -> dict:
        return {"X-EzStat-Strict": "1"} if self.strict else {}

    def _ez(self, stat: str, fields: dict, timestamp, ikey) -> Any:
        if not _STAT_RE.match(stat):
            raise EzStatError(f'Invalid stat name "{stat}": max 128 chars of letters, numbers, spaces, . _ -')
        data = {"ezkey": self.api_key, "stat": stat, **fields}
        if timestamp is not None:
            data["t"] = str(int(timestamp.timestamp() if isinstance(timestamp, datetime) else timestamp))
        if ikey is not None:
            data["ikey"] = str(ikey)
        body = urllib.parse.urlencode(data).encode()
        headers = {"User-Agent": _UA, **self._strict_headers()}
        return self._send(urllib.request.Request(self.base_url + "/ez", data=body, method="POST", headers=headers))

    def _v1(self, path: str) -> Any:
        return self._send(urllib.request.Request(self.base_url + path, method="GET", headers={
            "User-Agent": _UA, "Authorization": f"Bearer {self.api_key}", "Accept": "application/json"}))

    def _send(self, req: urllib.request.Request) -> Any:
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return self._ok(r.status, _parse(r.read()))
        except urllib.error.HTTPError as e:
            raw = e.read()
            body = _parse(raw)
            msg = _message_from(body)
            raise EzStatError(f"EzStat {e.code}: {msg or raw[:200].decode(errors='replace')}", e.code, body, msg) from None

    def _ok(self, status: int, data: Any) -> Any:
        if isinstance(data, dict) and data.get("status") == "error":
            msg = _message_from(data)
            raise EzStatError(f"EzStat {status}: {msg or data}", status, data, msg)
        return data


def _parse(raw: bytes) -> Any:
    try:
        return json.loads(raw)
    except ValueError:
        return raw.decode(errors="replace")
