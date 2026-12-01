"""Trial 17 cloud connectivity test (GitHub-hosted runner). Standard library only.

Checks, from the runner, whether the official sources the passive recorder needs answer: NSE archive files and the
Upstox public (no-login) endpoints. It logs ONLY metadata (HTTP status, bytes, latency, server Date header, the
runner's clock difference from that header, and for JSON the number of candles). No response body is printed or
saved, so no market data is published. No account, no login, no order endpoint, no trading.
"""
from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

UA = "indian-algo-research/0.1"
IST = timezone(timedelta(hours=5, minutes=30))


def last_weekday(d):
    d -= timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def main() -> int:
    today = datetime.now(IST).date()
    d = last_weekday(today)                          # a recent session date for the archive files
    tests = [
        ("NSE NIFTY 100 constituents", "https://nsearchives.nseindia.com/content/indices/ind_nifty100list.csv"),
        ("NSE bhavcopy PR zip", f"https://nsearchives.nseindia.com/archives/equities/bhavcopy/pr/PR{d:%d%m%y}.zip"),
        ("NSE price-band file", f"https://nsearchives.nseindia.com/content/equities/sec_list_{d:%d%m%Y}.csv"),
        ("NSE Clearing margin file", f"https://nsearchives.nseindia.com/archives/nsccl/var/C_VAR1_{d:%d%m%Y}_6.DAT"),
        ("Upstox instrument master", "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"),
        ("Upstox intraday 5-min (RELIANCE)", "https://api.upstox.com/v3/historical-candle/intraday/NSE_EQ%7CINE002A01018/minutes/5"),
        ("Upstox India VIX daily", f"https://api.upstox.com/v3/historical-candle/NSE_INDEX%7CIndia%20VIX/days/1/{d:%Y-%m-%d}/{d:%Y-%m-%d}"),
    ]
    print(f"runner UTC now: {datetime.now(timezone.utc).isoformat(timespec='seconds')}  archive date used: {d}")
    print(f"{'test':34} {'status':>6} {'bytes':>9} {'ms':>6} {'clock_diff_s':>12}  note")
    ok = 0
    for i, (name, url) in enumerate(tests):
        if i:
            time.sleep(3)
        t0 = time.time()
        sent = datetime.now(timezone.utc)
        st, n, note, date_hdr = "ERR", 0, "", ""
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"}), timeout=30) as r:
                body = r.read()
                st, n, date_hdr = r.status, len(body), r.headers.get("Date", "")
                if url.endswith((".csv", ".DAT")):
                    note = f"{body.count(b'\n')} lines"
                elif "historical-candle" in url:
                    js = json.loads(body)
                    note = f"status={js.get('status')} candles={len(js.get('data', {}).get('candles', []))}"
        except urllib.error.HTTPError as e:
            st, date_hdr, note = e.code, (e.headers or {}).get("Date", ""), "HTTP error"
        except Exception as e:
            note = f"{type(e).__name__}: {str(e)[:80]}"
        ms = int((time.time() - t0) * 1000)
        recv = datetime.now(timezone.utc)
        diff = ""
        try:
            if date_hdr:
                diff = f"{((sent + (recv - sent) / 2) - parsedate_to_datetime(date_hdr)).total_seconds():+.1f}"
        except Exception:
            diff = "bad Date"
        ok += st == 200
        print(f"{name:34} {st!s:>6} {n:>9} {ms:>6} {diff:>12}  {note}")
    print(f"\nRESULT: {ok} of {len(tests)} sources answered HTTP 200 from this runner")
    return 0 if ok == len(tests) else 1


if __name__ == "__main__":
    sys.exit(main())
