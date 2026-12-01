"""Offline tests of the Trial 17 passive recorder: no network (a fake transport), no real clock (a fake clock),
outputs only in pytest's temporary folder. Run from the india folder:

    .venv\\Scripts\\python.exe -I -B -m pytest data\\trial17\\recorder\\test_recorder.py -c data\\trial17\\recorder\\pytest.ini -p no:cacheprovider -q
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import guards                                                   # noqa: E402
import recorder as rec                                          # noqa: E402

SESSION = "2026-11-30"
PIT = pd.read_parquet(rec.PIT, columns=["date", "symbol_on_day"])
PIT["date"] = pd.to_datetime(PIT["date"]).dt.strftime("%Y-%m-%d")
SYMS = sorted(set(PIT[PIT.date == PIT[PIT.date <= SESSION].date.max()].symbol_on_day.dropna()))
ISIN = {s: f"INETEST{i:05d}" for i, s in enumerate(SYMS)}


class FakeClock:
    def __init__(self, start="09:00:00"):
        self.t0 = datetime.fromisoformat(f"{SESSION}T{start}+05:30")
        self.t = 0.0
        self.jumps = {}                                          # seconds offset -> extra seconds (simulated PC sleep)

    def now(self):
        return self.t0 + timedelta(seconds=self.t)

    def mono(self):
        return self.t

    def sleep(self, s):
        self.t += max(0.0, s)
        for at, extra in list(self.jumps.items()):
            if self.t >= at:
                self.t += extra
                del self.jumps[at]


class FakeTransport:
    def __init__(self, clock, csv_syms=None, master_skip=(), fail_on=None, status_on=None, drop_bar=None, revise=None, on_call=None):
        self.clock, self.calls, self.served = clock, [], {}
        self.csv_syms = csv_syms if csv_syms is not None else SYMS
        self.master_skip, self.fail_on, self.status_on = set(master_skip), fail_on, status_on or {}
        self.drop_bar, self.revise, self.on_call = drop_bar, revise, on_call

    def bars(self, sym, now, n_call):
        out = []
        t = datetime.fromisoformat(f"{SESSION}T09:15:00+05:30")
        k = 0
        while t <= now and t.strftime("%H:%M") <= "15:25":
            if not (self.drop_bar and self.drop_bar == (sym, t.strftime("%H:%M"))):
                px = 100 + k + (0.5 if self.revise and self.revise[0] == sym and self.revise[1] == t.strftime("%H:%M") and n_call > self.revise[2] else 0)
                out.append([t.isoformat(), px, px + 1, px - 1, px + 0.5, 1000 + k, 0])
            t += timedelta(minutes=5)
            k += 1
        return list(reversed(out))                               # Upstox returns newest first

    def get(self, url, timeout=15.0):
        guards.check_url(url)
        n = len(self.calls) + 1
        self.calls.append((self.clock.now(), url))
        if self.on_call:
            self.on_call(n, url)
        if n in self.status_on:
            return self.status_on[n], {}, b""
        if self.fail_on == n:
            raise OSError("simulated network failure")
        hdr = {"Date": self.clock.now().strftime("%a, %d %b %Y %H:%M:%S +0530")}
        if url == rec.CONSTITUENTS_URL:
            b = io.StringIO()
            w = csv.writer(b)
            w.writerow(["Company Name", "Industry", "Symbol", "Series", "ISIN Code"])
            for s in self.csv_syms:
                w.writerow([f"{s} Ltd.", "X", s, "EQ", ISIN.get(s, "INETEST99999")])
            body = b.getvalue().encode()
        elif url == rec.MASTER_URL:
            body = gzip.compress(json.dumps([{"segment": "NSE_EQ", "instrument_type": "EQ", "trading_symbol": s, "isin": i,
                                              "instrument_key": f"NSE_EQ|{i}"} for s, i in ISIN.items() if s not in self.master_skip]).encode())
        else:
            isin = url.split("%7C")[1].split("/")[0]
            sym = next(s for s, i in ISIN.items() if i == isin)
            body = json.dumps({"status": "success", "data": {"candles": self.bars(sym, self.clock.now(), n)}}).encode()
        self.served[n] = body
        return 200, hdr, body


def go(tmp_path, clock=None, **kw):
    clock = clock or FakeClock()
    tr = FakeTransport(clock, **kw)
    v = rec.run(SESSION, clock=clock, transport=tr, out_root=tmp_path / "recorded_5m", root=tmp_path)
    return v, tr, tmp_path / "recorded_5m" / SESSION


def max_rolling(times, window=1800):
    ts = sorted(times)
    j, best = 0, 0
    for i, t in enumerate(ts):
        while t - ts[j] >= window:
            j += 1
        best = max(best, i - j + 1)
    return best


# ---------------------------------------------------------------- isolation and guards
def test_guard_selftest_and_import_scan():
    assert rec.guard_selftest() == []
    assert rec.import_scan() == []
    assert not any(m == "algo" or m.startswith("algo.") for m in sys.modules)


@pytest.mark.parametrize("url", [rec.CONSTITUENTS_URL, rec.MASTER_URL, rec.INTRADAY.format(isin="INE117A01022"),
                                 "https://nsearchives.nseindia.com/archives/equities/bhavcopy/pr/PR271126.zip",
                                 "https://nsearchives.nseindia.com/content/equities/sec_list_27112026.csv",
                                 "https://nsearchives.nseindia.com/archives/nsccl/var/C_VAR1_27112026_6.DAT",
                                 "https://api.upstox.com/v3/historical-candle/NSE_INDEX%7CIndia%20VIX/days/1/2026-11-27/2026-11-27"])
def test_allowed_urls(url):
    assert guards.check_url(url) == url


@pytest.mark.parametrize("url,method", [
    ("https://api.upstox.com/v2/order/place", "GET"), ("https://api.upstox.com/v3/order/place", "GET"),
    ("https://api.upstox.com/v2/login/authorization/token", "GET"), ("https://api.upstox.com/v2/user/profile", "GET"),
    ("https://api.upstox.com/v2/portfolio/short-term-positions", "GET"),
    (rec.INTRADAY.format(isin="INE117A01022"), "POST"), (rec.INTRADAY.format(isin="INE117A01022") + "?access_token=x", "GET"),
    ("http://api.upstox.com/v3/historical-candle/intraday/NSE_EQ%7CINE117A01022/minutes/5", "GET"),
    ("https://api.upstox.com/v3/historical-candle/intraday/NSE_EQ%7CINE117A01022/minutes/1", "GET"),
    ("https://www.nseindia.com/api/quote-equity?symbol=SBIN", "GET"), ("https://gw-napi.kotaksecurities.com/x", "GET"),
    ("https://user:pw@api.upstox.com/v3/historical-candle/intraday/NSE_EQ%7CINE117A01022/minutes/5", "GET")])
def test_forbidden_urls(url, method):
    with pytest.raises(guards.GuardError):
        guards.check_url(url, method)


def test_no_credentials_in_requests(monkeypatch):
    seen = []

    class R:
        status = 200
        headers = {}

        def read(self):
            return b"{}"

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    monkeypatch.setattr(rec.urllib.request, "urlopen", lambda req, timeout: (seen.append(req), R())[1])
    rec.UrllibTransport().get(rec.INTRADAY.format(isin="INE117A01022"))
    h = {k.lower() for k in seen[0].headers}
    assert seen[0].get_method() == "GET" and not h & {"authorization", "api-key", "cookie", "x-api-key"}
    for bad in ({"Authorization": "Bearer x"}, {"Api-Key": "x"}, {"X-Access-Token": "x"}, {"Cookie": "a=b"}):
        with pytest.raises(guards.GuardError):
            guards.check_headers(bad)


def test_write_guard(tmp_path):
    for p in (guards.INDIA / "algo" / "x", guards.INDIA / "data" / "paper_accounts" / "paper.db", guards.INDIA / "data" / "historical" / "5m" / "x",
              guards.INDIA / "data" / "instruments" / "x", guards.INDIA / "x.txt", Path("C:/Windows/x")):
        with pytest.raises(guards.GuardError):
            guards.check_write_path(p)
    f = guards.write_new(tmp_path / "a" / "b.txt", b"x", tmp_path)
    with pytest.raises(guards.GuardError):
        guards.write_new(f, b"y", tmp_path)                       # never overwrites
    assert f.read_bytes() == b"x"
    with pytest.raises(guards.GuardError):
        guards.replace_status(tmp_path / "other.json", b"{}", tmp_path)


def test_rate_limiter_rolling_window():
    with pytest.raises(guards.GuardError):
        guards.RateLimiter(limit=101)
    lim, t, sent = guards.RateLimiter(100, 1800, 3.0), 0.0, []
    for _ in range(1000):
        t += lim.wait_time(t)
        lim.record(t)
        sent.append(t)
    assert max_rolling(sent) == 100
    assert min(b - a for a, b in zip(sent, sent[1:])) >= 3.0 - 1e-9
    with pytest.raises(guards.GuardError):
        lim.record(t)                                             # a call without waiting is refused


# ---------------------------------------------------------------- start-up (fail closed)
def test_preflight_pass_makes_no_intraday_call(tmp_path):
    clock = FakeClock()
    tr = FakeTransport(clock)
    v = rec.run(SESSION, clock=clock, transport=tr, out_root=tmp_path / "r", root=tmp_path, preflight=True)
    assert v == "PREFLIGHT_PASS"
    assert not any("intraday" in u for _, u in tr.calls)


def test_constituent_mismatch_halts(tmp_path):
    v, tr, d = go(tmp_path, csv_syms=SYMS[:-1] + ["NOTAMEMBER"])
    assert v == "INCOMPLETE" and "differ from the PIT list" in (d / "RESULT.md").read_text()
    assert not any("intraday" in u for _, u in tr.calls)


def test_constituent_count_halts(tmp_path):
    v, tr, d = go(tmp_path, csv_syms=SYMS[:-1])
    assert v == "INCOMPLETE" and not any("intraday" in u for _, u in tr.calls)


def test_mapping_missing_halts(tmp_path):
    v, tr, d = go(tmp_path, master_skip={SYMS[3]})
    assert v == "INCOMPLETE" and "instrument mapping failed" in (d / "RESULT.md").read_text()
    assert not any("intraday" in u for _, u in tr.calls)


def test_rerun_of_a_session_refused(tmp_path):
    go(tmp_path, csv_syms=SYMS[:-1])
    with pytest.raises(rec.HaltError):
        go(tmp_path)


# ---------------------------------------------------------------- a full simulated session
def test_full_session_complete(tmp_path):
    v, tr, d = go(tmp_path)
    assert v == "COMPLETE", (d / "RESULT.md").read_text()[:2000]
    up = [(t - tr.clock.t0).total_seconds() for t, u in tr.calls if guards.is_upstox(u)]
    assert max_rolling(up) <= 100                                 # the owner's hard limit
    req = list(csv.DictReader((d / "requests.csv").open()))
    assert len(req) == len(tr.calls)
    for r in req:                                                 # raw bodies preserved byte for byte
        if "intraday" in r["url"]:
            sym = next(s for s, i in ISIN.items() if i in r["url"])
            body = (d / "raw" / sym / f"{int(r['seq']):05d}.json").read_bytes()
            assert hashlib.sha256(body).hexdigest() == r["sha256"] == hashlib.sha256(tr.served[int(r["seq"])]).hexdigest()
    for s in SYMS:
        b = pd.read_csv(d / "bars" / f"{s}.csv")
        assert len(b) == 75 and b.ts.iloc[0].endswith("09:15:00+05:30") and b.ts.iloc[-1].endswith("15:25:00+05:30")
    man = list(csv.DictReader((d / "MANIFEST_sha256.csv").open()))
    assert all(hashlib.sha256((d / m["file"]).read_bytes()).hexdigest() == m["sha256"] for m in man)
    assert "NOT verified" in (d / "RESULT.md").read_text()        # the shared-limit uncertainty is recorded
    assert json.loads((d / "status.json").read_text())["state"] == "DONE_COMPLETE"
    assert not (d / "recorder.lock").exists()


def test_forming_bar_not_written(tmp_path):
    v, tr, d = go(tmp_path)
    raw_last = max((d / "raw" / SYMS[0]).glob("*.json"))
    b = pd.read_csv(d / "bars" / f"{SYMS[0]}.csv")
    recv = datetime.fromisoformat(next(r for r in csv.DictReader((d / "requests.csv").open()) if int(r["seq"]) == int(raw_last.stem))["received_at"])
    assert all(datetime.fromisoformat(t) + timedelta(minutes=5) <= recv for t in b.ts)
    day = [p for p in (d / "raw" / SYMS[0]).glob("*.json")][0]
    first = json.loads(day.read_bytes())["data"]["candles"]
    assert first, "day snapshots include the forming bar in raw form"


def test_first_429_halts_with_no_retry(tmp_path):
    v, tr, d = go(tmp_path, status_on={40: 429})
    assert v == "INCOMPLETE" and len(tr.calls) == 40
    assert "HTTP 429" in (d / "RESULT.md").read_text()


def test_one_failed_request_makes_incomplete(tmp_path):
    v, tr, d = go(tmp_path, status_on={60: 500})
    assert v == "INCOMPLETE" and "HTTP 500" in (d / "RESULT.md").read_text()


def test_network_error_makes_incomplete(tmp_path):
    v, tr, d = go(tmp_path, fail_on=75)
    assert v == "INCOMPLETE" and "simulated network failure" in (d / "requests.csv").read_text()


def test_missing_bar_makes_incomplete(tmp_path):
    v, tr, d = go(tmp_path, drop_bar=(SYMS[5], "11:00"))
    assert v == "INCOMPLETE" and f"{SYMS[5]}: 1 bars missing" in (d / "RESULT.md").read_text()


def test_stop_file_makes_incomplete(tmp_path):
    def stop(n, url):
        if n == 200:
            (tmp_path / "recorded_5m" / SESSION / "STOP").write_text("stop")
    v, tr, d = go(tmp_path, on_call=stop)
    assert v == "INCOMPLETE" and "STOP file" in (d / "RESULT.md").read_text() and len(tr.calls) <= 201


def test_interruption_makes_incomplete(tmp_path):
    clock = FakeClock()
    clock.jumps[3 * 3600] = 600                                   # a 10-minute PC sleep at about 12:00
    v, tr, d = go(tmp_path, clock=clock)
    assert v == "INCOMPLETE" and "interruption" in (d / "RESULT.md").read_text()


def test_revision_between_snapshots_flagged(tmp_path):
    v, tr, d = go(tmp_path, revise=(SYMS[2], "10:00", 300))
    b = pd.read_csv(d / "bars" / f"{SYMS[2]}.csv")
    assert bool(b[b.ts.str.contains("T10:00:00")].revised_between_snapshots.iloc[0])
    assert v == "COMPLETE"                                        # a revision is flagged, not a failure


def test_late_start_makes_incomplete(tmp_path):
    v, tr, d = go(tmp_path, clock=FakeClock("15:10:00"))
    assert v == "INCOMPLETE"
