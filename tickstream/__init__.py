"""tickstream — CME futures, options and dealer-gamma data.

    from tickstream import Tickstream

    ts = Tickstream("sk_live_…")          # or TICKSTREAM_API_KEY in the environment
    print(ts.quote("NQ"))
    for tick in ts.stream("NQ", "ES"):
        print(tick["symbol"], tick["price"])

Every REST endpoint is a method and every WebSocket channel is a generator. The method
list is checked against `sdk/api-manifest.json`, which is generated from the gateway's own
router — the previous release covered six endpoints out of twenty and nothing said so.

Two conventions worth knowing before you build:

* **Timestamps.** REST range arguments (`start`, `end`) are unix SECONDS or ISO-8601, and
  accept `datetime` here. Tick rows come back stamped in MICROSECONDS (`ts`), because that
  is what the store holds. They are not the same unit and comparing them silently returns
  nothing — `as_datetime()` is provided so you never have to guess which you are holding.
* **Open interest is daily.** OCC publishes it once per day, industry-wide. Intraday gamma
  moves because spot and implied vol move over a fixed strike ladder, not because OI ticks.
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Iterator, Sequence
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

__version__ = "1.0.0"

REST_BASE = "https://api.tick-stream.xyz/v1"
WS_BASE = "wss://stream.tick-stream.xyz/v1"

#: The `/v1/options/{request}` family, ThetaData-backed. Kept as a tuple so a typo raises
#: here instead of arriving as an opaque upstream error.
OPTION_REQUESTS = (
    "eod", "greeks", "greeks_first_order", "greeks_history", "greeks_second_order",
    "greeks_third_order", "ohlc", "oi", "quote", "trade", "trade_greeks", "trade_quote",
)

#: WebSocket channels the gateway accepts.
CHANNELS = ("ticks", "book", "l3", "options")


class TickstreamError(Exception):
    """An error the API returned, with its machine-readable code kept intact.

    `code` is stable and worth branching on; `message` is written for humans and may be
    reworded. A 403 carries `requires`, naming the entitlement that was missing, so you
    can tell "you did not buy this" apart from "your key is wrong" without parsing prose.
    """

    def __init__(self, status: int, code: str, message: str, requires: str | None = None):
        super().__init__(f"{code}: {message}" if code else message)
        self.status, self.code, self.message, self.requires = status, code, message, requires


def as_datetime(ts: int | float) -> datetime:
    """Timestamp from this API to an aware UTC datetime, in whichever unit it arrived.

    Tick rows are microseconds, REST envelopes are seconds, and the WebSocket sends both
    (`ts` seconds, `tsu` microseconds). Guessing wrong puts you off by a factor of a
    million, which does not look like a unit bug — it looks like an empty result.
    """
    v = float(ts)
    if v > 1e14:      # microseconds
        v /= 1_000_000
    elif v > 1e11:    # milliseconds
        v /= 1_000
    return datetime.fromtimestamp(v, tz=timezone.utc)


def _stamp(v: Any) -> Any:
    if isinstance(v, datetime):
        return int(v.timestamp())
    return v


class _Namespace:
    def __init__(self, client: "Tickstream"):
        self._c = client


class _History(_Namespace):
    """Deep archive. Depth is your plan's window; a request past it is clamped, not refused,
    and the response says so in `history_clamped`."""

    def ticks(self, symbol: str, start=None, end=None, limit: int | None = None) -> dict:
        return self._c._get("/history/ticks", symbol=symbol, start=_stamp(start), end=_stamp(end), limit=limit)

    def book(self, symbol: str, start=None, end=None, limit: int | None = None) -> dict:
        return self._c._get("/history/book", symbol=symbol, start=_stamp(start), end=_stamp(end), limit=limit)

    def options(self, underlying: str, start=None, end=None, limit: int | None = None,
                source: str | None = None) -> dict:
        """Legacy chain archive. Equity and index underlyings are served by the options
        package instead and answer `301` here — pass `source="archive"` to read the old
        store deliberately."""
        return self._c._get("/history/options", underlying=underlying, start=_stamp(start),
                            end=_stamp(end), limit=limit, source=source)


class _Options(_Namespace):
    """Live chains plus the twelve historical request types."""

    def chain(self, underlying: str) -> list[dict]:
        """Live full-chain snapshot with greeks."""
        return self._c._get("/options", underlying=underlying)

    def request(self, kind: str, **params) -> dict:
        """Any of `OPTION_REQUESTS`, e.g. `request("eod", underlying="QQQ", date="2026-07-15")`."""
        if kind not in OPTION_REQUESTS:
            raise ValueError(f"unknown option request {kind!r}; expected one of {', '.join(OPTION_REQUESTS)}")
        return self._c._get(f"/options/{kind}", **params)

    def __getattr__(self, kind: str):
        if kind in OPTION_REQUESTS:
            return lambda **params: self.request(kind, **params)
        raise AttributeError(kind)


class _Algos(_Namespace):
    def list(self) -> Any:
        return self._c._get("/algos")

    def track(self, algo_id: str) -> Any:
        return self._c._get(f"/algos/{algo_id}/track")

    def signal(self, algo_id: str) -> Any:
        return self._c._get(f"/algos/{algo_id}/signal")

    def events(self, algo_id: str) -> Any:
        return self._c._get(f"/algos/{algo_id}/events")


class _Exec(_Namespace):
    """Order routing. The read side is safe to poll; the write side moves real money.

    `close` and `protect` act on positions the API opened. They are deliberately unable to
    flatten a position your own platform or an algo sleeve opened.
    """

    def orders(self) -> Any:
        return self._c._get("/exec/orders")

    def positions(self) -> Any:
        return self._c._get("/exec/positions")

    def fills(self) -> Any:
        return self._c._get("/exec/fills")

    def order(self, **body) -> Any:
        return self._c._post("/exec/order", body)

    def close(self, **body) -> Any:
        return self._c._post("/exec/close", body)

    def protect(self, **body) -> Any:
        return self._c._post("/exec/protect", body)


class Tickstream:
    """A client. One instance is safe to share across threads for REST; give each stream
    its own instance or its own `stream()` call."""

    def __init__(self, api_key: str | None = None, *, rest_base: str = REST_BASE,
                 ws_base: str = WS_BASE, timeout: float = 30.0, retries: int = 2):
        key = api_key or os.environ.get("TICKSTREAM_API_KEY")
        if not key:
            raise ValueError("tickstream: pass an API key or set TICKSTREAM_API_KEY")
        if key.startswith("sk_live_") is False and key.startswith("sk_test_") is False:
            # Not fatal — keys may change shape — but a placeholder left in an env var is
            # the single most common cause of a support thread about "free tier".
            print(f"tickstream: warning — key {key[:12]!r} does not look like an API key")
        self.api_key, self.rest_base, self.ws_base = key, rest_base.rstrip("/"), ws_base
        self.timeout, self.retries = timeout, retries
        self.history = _History(self)
        self.options = _Options(self)
        self.algos = _Algos(self)
        self.exec = _Exec(self)

    # ── REST ──
    def _request(self, method: str, path: str, params: dict | None = None, body: Any = None):
        q = {k: v for k, v in (params or {}).items() if v is not None}
        url = f"{self.rest_base}{path}" + (f"?{urlencode(q)}" if q else "")
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Authorization": f"Bearer {self.api_key}", "User-Agent": f"tickstream-python/{__version__}"}
        if data:
            headers["Content-Type"] = "application/json"

        last: Exception | None = None
        for attempt in range(self.retries + 1):
            try:
                with urlopen(Request(url, data=data, headers=headers, method=method), timeout=self.timeout) as r:
                    return json.loads(r.read() or b"null")
            except HTTPError as e:
                raw = e.read()
                try:
                    err = (json.loads(raw) or {}).get("error", {})
                except Exception:
                    err = {}
                # 5xx is worth retrying; a 4xx is an answer and retrying it is rude.
                if e.code >= 500 and attempt < self.retries:
                    last = e
                    time.sleep(0.5 * (attempt + 1))
                    continue
                raise TickstreamError(e.code, err.get("code", f"http_{e.code}"),
                                      err.get("message", raw.decode(errors="replace")[:300]),
                                      err.get("requires")) from None
            except URLError as e:
                last = e
                if attempt < self.retries:
                    time.sleep(0.5 * (attempt + 1))
                    continue
                raise TickstreamError(0, "network_error", str(e)) from None
        raise TickstreamError(0, "network_error", str(last))

    def _get(self, path: str, **params):
        return self._request("GET", path, params)

    def _post(self, path: str, body: Any):
        return self._request("POST", path, None, body)

    # ── snapshots ──
    def quote(self, symbol: str) -> dict:
        """Last price with bid/ask where the feed carries them. Index levels (SPX, VIX)
        arrive without bid/ask and update on change, roughly every two seconds."""
        return self._get("/quote", symbol=symbol)

    def symbols(self) -> Any:
        """Streamable roots. Anything absent from this list will not deliver ticks."""
        return self._get("/symbols")

    def ticks(self, symbol: str, start=None, end=None, limit: int | None = None) -> dict:
        """Recent ticks. **Without `start` this returns ONE HOUR** — the default that has
        cost more than one integration a day of debugging. The window reaches back seven
        days; deeper history is `history.ticks()`."""
        return self._get("/ticks", symbol=symbol, start=_stamp(start), end=_stamp(end), limit=limit)

    # ── dealer gamma ──
    def gex(self, underlying: str, *, weight: str = "oi", dte: str = "all",
            at=None, date: str | None = None) -> dict:
        """Dealer gamma: walls, zero-gamma flip, per-strike exposure, DEX/vanna/charm.

        `at` (instant) or `date` (session, resolved to 15:59 ET) evaluate a PAST surface
        with the same computation as live. Historical reads are open-interest weighted —
        `weight="vol"` is refused there rather than answered with the day's total volume,
        which would be lookahead. Check `spotAgeSecs` on historical responses.
        """
        return self._get("/gex", underlying=underlying, weight=weight, dte=dte,
                         at=_stamp(at), date=date)

    def participants(self, underlying: str) -> dict:
        """Who traded: customer versus market-maker flow, sweeps kept in their own bucket."""
        return self._get("/participants", underlying=underlying)

    def cot(self, symbol: str, weeks: int | None = None) -> dict:
        """CFTC Commitments of Traders, weekly."""
        return self._get("/cot", symbol=symbol, weeks=weeks)

    # ── streaming ──
    def stream(self, *symbols: str, channel: str = "ticks",
               reconnect: bool = True, control: bool = False) -> Iterator[dict]:
        """Yield live messages. Blocks; iterate it.

            for tick in ts.stream("NQ", "ES"):
                ...

        Reconnects with backoff by default and re-subscribes on the way back, because the
        alternative is a loop that looks alive and delivers nothing. The welcome frame
        carries `subscribed` — anything you asked for that is missing from it also arrives
        as an `unknown_symbol` error frame, and those are yielded too rather than hidden,
        so a typo surfaces immediately instead of as silence.
        """
        try:
            from websocket import create_connection  # websocket-client
        except ImportError as e:  # pragma: no cover
            raise ImportError("streaming needs `pip install websocket-client`") from e

        if channel not in CHANNELS:
            raise ValueError(f"unknown channel {channel!r}; expected one of {', '.join(CHANNELS)}")
        syms = [s.upper() for s in _flatten(symbols)]
        delay = 1.0
        while True:
            url = f"{self.ws_base}?key={self.api_key}"
            if channel == "ticks" and syms:
                url += "&symbols=" + ",".join(syms)
            ws = None
            try:
                ws = create_connection(url, timeout=self.timeout)
                if channel != "ticks" and syms:
                    ws.send(json.dumps({"action": "subscribe", "channel": channel, "symbols": syms}))
                delay = 1.0
                while True:
                    msg = ws.recv()
                    if not msg:
                        break
                    payload = json.loads(msg)
                    for item in payload if isinstance(payload, list) else [payload]:
                        kind = item.get("type")
                        # Every frame carries `type`, ticks included — so a naive
                        # "skip anything with a type" filter drops the data and the
                        # stream looks silent. That is a trap worth absorbing here.
                        if kind == "ping":
                            continue
                        if kind == "error":
                            # Never swallowed. A refused symbol is precisely the failure
                            # that presents as a quiet market, and one customer lost days
                            # to it. Warn always; yield it when the caller wants frames.
                            e = item.get("error", item)
                            print(f"tickstream: stream error {e.get('code','?')}: {e.get('message','')}")
                            if control:
                                yield item
                            continue
                        if kind in ("welcome", "subscribed", "pong") and not control:
                            continue
                        yield item
            except Exception:
                if not reconnect:
                    raise
                time.sleep(delay)
                delay = min(delay * 2, 30.0)
            finally:
                if ws is not None:
                    try:
                        ws.close()
                    except Exception:
                        pass


def _flatten(items: Sequence) -> list:
    out: list = []
    for x in items:
        out.extend(_flatten(x)) if isinstance(x, (list, tuple, set)) else out.append(x)
    return out


__all__ = ["Tickstream", "TickstreamError", "as_datetime", "OPTION_REQUESTS", "CHANNELS", "__version__"]
