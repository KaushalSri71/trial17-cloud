"""Trial 17 passive recorder: safety guards (owner's approval of 2026-11-29). Standard library only.

- URL allow-list: GET only, HTTPS only, three hosts, fixed path patterns, no query string. Anything else raises.
- Header check: no Authorization, token, API-key or cookie header is ever sent.
- Write guard: every write must resolve inside `india/data/trial17/` and outside the forbidden areas.
- Rate limiter: at most 100 Upstox calls in any rolling 30-minute window (owner's hard limit), plus a minimum
  spacing; it never sleeps past the limit and is tested with a fake clock.
No trading, no orders, no broker login: this module has no code that could build such a request.
"""
from __future__ import annotations

import os
import re
import tempfile
from collections import deque
from pathlib import Path
from urllib.parse import urlsplit

TRIAL17 = Path(__file__).resolve().parents[1]                 # india/data/trial17
INDIA = TRIAL17.parents[1]                                     # india
FORBIDDEN_DIRS = [INDIA / "algo", INDIA / "data" / "paper_accounts", INDIA / "data" / "historical",
                  INDIA / "data" / "instruments", INDIA / "data" / "corporate", INDIA / "data" / "universe",
                  INDIA / "data" / "secrets", INDIA / "tests", INDIA / "reports"]
USER_AGENT = "indian-algo-research/0.1"

UPSTOX_HOSTS = {"api.upstox.com", "assets.upstox.com"}
ALLOWED = [
    ("api.upstox.com", re.compile(r"^/v3/historical-candle/intraday/NSE_EQ%7C[A-Z0-9]{12}/minutes/5$")),
    ("api.upstox.com", re.compile(r"^/v3/historical-candle/NSE_INDEX%7CIndia%20VIX/days/1/\d{4}-\d\d-\d\d/\d{4}-\d\d-\d\d$")),
    ("assets.upstox.com", re.compile(r"^/market-quote/instruments/exchange/NSE\.json\.gz$")),
    ("nsearchives.nseindia.com", re.compile(r"^/content/indices/ind_nifty100list\.csv$")),
    ("nsearchives.nseindia.com", re.compile(r"^/archives/equities/bhavcopy/pr/PR\d{6}\.zip$")),
    ("nsearchives.nseindia.com", re.compile(r"^/content/equities/sec_list_\d{8}\.csv$")),
    ("nsearchives.nseindia.com", re.compile(r"^/archives/nsccl/var/C_VAR1_\d{8}_6\.DAT$")),
]
FORBIDDEN_HEADERS = {"authorization", "api-key", "x-api-key", "cookie", "token", "access-token", "x-access-token"}


class GuardError(RuntimeError):
    """A request or a write that the approved design does not allow."""


def check_url(url: str, method: str = "GET") -> str:
    if method != "GET":
        raise GuardError(f"method {method} not allowed")
    u = urlsplit(url)
    if u.scheme != "https" or u.username or u.password or u.query or u.fragment or u.port:
        raise GuardError(f"URL form not allowed: {url}")
    for host, rx in ALLOWED:
        if u.hostname == host and rx.match(u.path):
            return url
    raise GuardError(f"URL not on the allow-list: {url}")


def check_headers(headers: dict) -> dict:
    bad = [k for k in headers if k.lower() in FORBIDDEN_HEADERS or "auth" in k.lower() or "token" in k.lower()]
    if bad:
        raise GuardError(f"forbidden header(s): {bad}")
    return headers


def is_upstox(url: str) -> bool:
    return urlsplit(url).hostname in UPSTOX_HOSTS


def check_write_path(p: Path, root: Path = TRIAL17) -> Path:
    r = Path(p).resolve()
    if root.resolve() not in r.parents:
        raise GuardError(f"write outside {root}: {r}")
    for f in FORBIDDEN_DIRS:
        if f.resolve() == r or f.resolve() in r.parents:
            raise GuardError(f"write into a forbidden area: {r}")
    return r


def write_new(p: Path, data: bytes, root: Path = TRIAL17) -> Path:
    """Atomic write of a NEW file: refuses to overwrite; temp file in the same folder, then rename."""
    r = check_write_path(p, root)
    if r.exists():
        raise GuardError(f"refusing to overwrite {r}")
    r.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=r.parent, prefix=".tmp_", suffix=r.suffix)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        if r.exists():
            raise GuardError(f"appeared during write: {r}")
        os.replace(tmp, r)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)
    return r


def replace_status(p: Path, data: bytes, root: Path = TRIAL17) -> Path:
    """Atomic replace, used ONLY for the recorder's own status.json heartbeat."""
    r = check_write_path(p, root)
    if r.name != "status.json":
        raise GuardError("replace_status is only for status.json")
    r.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=r.parent, prefix=".tmp_", suffix=".json")
    with os.fdopen(fd, "wb") as fh:
        fh.write(data)
    os.replace(tmp, r)
    return r


class RateLimiter:
    """At most `limit` calls in any rolling `window_s` seconds, and at least `min_gap_s` between calls.
    `wait_time(now)` says how long to wait before the next call may be sent; `record(now)` registers a sent call."""

    def __init__(self, limit: int = 100, window_s: float = 1800.0, min_gap_s: float = 3.0):
        if limit > 100:
            raise GuardError("the owner's hard limit is 100 calls per rolling 30 minutes")
        self.limit, self.window_s, self.min_gap_s = limit, window_s, min_gap_s
        self.calls: deque[float] = deque()

    def _trim(self, now: float) -> None:
        while self.calls and now - self.calls[0] >= self.window_s:
            self.calls.popleft()

    def wait_time(self, now: float) -> float:
        self._trim(now)
        w = 0.0
        if self.calls:
            w = max(w, self.calls[-1] + self.min_gap_s - now)
        if len(self.calls) >= self.limit:
            w = max(w, self.calls[0] + self.window_s - now)
        return max(0.0, w)

    def record(self, now: float) -> None:
        self._trim(now)
        if len(self.calls) >= self.limit or (self.calls and now - self.calls[-1] < self.min_gap_s - 1e-9):
            raise GuardError("rate limit would be exceeded")
        self.calls.append(now)

    def in_window(self, now: float) -> int:
        self._trim(now)
        return len(self.calls)
