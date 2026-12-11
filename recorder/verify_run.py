"""Independent, read-only verification of one recorder run (Trial 17 passive recorder, version 3).

Version 3 of the verifier (cloud): no leftover lock of any phase (recorder/day/final); the journal requests.jsonl
must contain exactly the rows of requests.csv; and the clock check follows the owner's pre-run rule of 2026-11-30:
clock references are the Date headers of the api.upstox.com intraday responses and of the nsearchives.nseindia.com
constituent response; the assets.upstox.com instrument-master Date is recorded but excluded (a static CDN file can
carry a cached Date); at least 100 reference rows; every reference row within 5 s of its request midpoint; stale or
insufficient references FAIL and are never excluded. The instrument-master row is reported separately (INFO).

It trusts nothing the recorder concluded: it re-reads the raw responses, re-hashes every file, re-parses every candle
with its OWN parser (not the recorder's), and re-derives coverage. It writes nothing and makes no network call.
Every check is isolated: a missing file, an unexpected JSON schema, a missing or invalid candle timestamp, a
malformed HTTP Date header or a hash mismatch is reported as a FAIL line with its reason, never as a traceback.
Exit code 0 only if every check passes (independent verdict COMPLETE); 1 otherwise; 2 for bad arguments.

    python -I -B recorder/verify_run.py --run-dir data/recorded_5m/2026-12-02 --session-date 2026-12-02
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path

IST_OFFSET = timedelta(hours=5, minutes=30)
GRID = [f"{9 + (15 + 5 * k) // 60:02d}:{(15 + 5 * k) % 60:02d}" for k in range(75)]      # 09:15 .. 15:25
CLOCK_LIMIT_S = 5.0


class V:
    def __init__(self):
        self.lines, self.fails = [], []

    def check(self, name, fn):
        try:
            ok, detail = fn()
        except Exception as exc:                                    # controlled: the reason is reported, never raised
            ok, detail = False, f"could not be checked: {type(exc).__name__}: {str(exc)[:160]}"
        self.lines.append(("PASS " if ok else "FAIL ") + name + (f" | {detail}" if detail not in ("", None) else ""))
        if not ok:
            self.fails.append(name)
        return ok


def sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def ts_ist(s, session):
    """Own strict parser: ISO text with offset +05:30, on the session date and the 5-minute grid; else ValueError."""
    if not isinstance(s, str):
        raise ValueError(f"timestamp not text: {s!r}")
    t = datetime.fromisoformat(s)
    if t.utcoffset() != IST_OFFSET:
        raise ValueError(f"offset {t.utcoffset()} not +05:30 in {s!r}")
    if t.strftime("%Y-%m-%d") != session or t.strftime("%H:%M") not in GRID or t.second:
        raise ValueError(f"not on the session grid: {s!r}")
    return t


def candles_of(p: Path, session):
    js = json.loads(p.read_bytes())
    if not isinstance(js, dict) or js.get("status") != "success" or not isinstance(js.get("data"), dict) \
            or not isinstance(js["data"].get("candles"), list):
        raise ValueError(f"unexpected schema in {p.name}")
    out = {}
    for c in js["data"]["candles"]:
        if not isinstance(c, list) or len(c) < 6:
            raise ValueError(f"malformed candle in {p.name}: {str(c)[:60]}")
        # Owner decision B (2026-12-11), own implementation: skip only the 15:30 auction placeholder
        # (volume 0, open = high = low = close). Any other 15:30 candle still fails the grid check.
        if c[0] == f"{session}T15:30:00+05:30" and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in c[1:6]) \
                and c[5] == 0 and c[1] == c[2] == c[3] == c[4]:
            continue
        t = ts_ist(c[0], session)
        vals = c[1:6]
        if any(isinstance(v, bool) or not isinstance(v, (int, float)) for v in vals):
            raise ValueError(f"non-numeric value in {p.name}: {str(c)[:60]}")
        if t in out:
            raise ValueError(f"duplicate timestamp in {p.name}: {c[0]}")
        out[t] = vals
    return out


def verify(d: Path, session: str) -> V:
    v = V()
    T = datetime.fromisoformat
    st = {}

    def res():
        first = (d / "RESULT.md").read_text(encoding="utf-8").splitlines()[0]
        return first == "# Recorder result: COMPLETE", first
    v.check("RESULT.md exists and says COMPLETE", res)
    v.check("no FINALIZATION_FAILED.md, no STOP, no leftover lock (recorder/day/final)", lambda: (not (d / "FINALIZATION_FAILED.md").exists()
            and not (d / "STOP").exists() and not any((d / n).exists() for n in ("recorder.lock", "day.lock", "final.lock")), ""))

    def status():
        st.update(json.loads((d / "status.json").read_text(encoding="utf-8")))
        ok = st.get("state") == "DONE_COMPLETE" and st.get("failures") == 0 and st.get("halted_429") is False and st.get("final_sweep_ok") == 100
        return ok, {k: st.get(k) for k in ("state", "failures", "halted_429", "final_sweep_ok")}
    v.check("status.json DONE_COMPLETE, 0 failures, no 429, 100 final responses", status)

    man = []

    def manifest():
        man.extend(csv.DictReader((d / "MANIFEST_sha256.csv").open(encoding="utf-8")))
        bad = [m["file"] for m in man if not (d / m["file"]).is_file() or (d / m["file"]).stat().st_size != int(m["bytes"]) or sha(d / m["file"]) != m["sha256"]]
        return not bad and bool(man), f"{len(man)} files; mismatches {bad[:5]}"
    v.check("manifest: every listed file exists with its size and SHA256", manifest)

    def coverage():
        disk = {p.relative_to(d).as_posix() for p in d.rglob("*") if p.is_file()} - {"status.json", "MANIFEST_sha256.csv"}
        listed = {m["file"] for m in man}
        return disk == listed and bool(listed), f"not listed or missing: {sorted(disk ^ listed)[:5]}"
    v.check("every file on disk is in the manifest (no stray or temp file)", coverage)

    req = []

    def requests():
        req.extend(csv.DictReader((d / "requests.csv").open(encoding="utf-8")))
        bad = [r.get("seq") for r in req if r.get("http_status") != "200" or r.get("error")]
        return bool(req) and not bad, f"{len(req)} requests; not 200 or with error: {bad[:5]}"
    v.check("every request HTTP 200, no error", requests)

    def journal():
        rows = [json.loads(l) for l in (d / "requests.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
        norm = lambda r: tuple(str(r.get(k, "")) for k in ("seq", "label", "url", "sent_at", "received_at", "http_status", "bytes", "sha256", "server_date", "error"))
        a, b = [norm(r) for r in req], [norm(r) for r in rows]
        return bool(rows) and a == b, f"requests.csv {len(a)} rows, requests.jsonl {len(b)} rows, identical: {a == b}"
    v.check("journal requests.jsonl holds exactly the rows of requests.csv", journal)

    def rolling():
        up = sorted(T(r["sent_at"]) for r in req if "upstox.com" in r["url"])
        j = mx = 0
        for i, t in enumerate(up):
            while t - up[j] >= timedelta(minutes=30):
                j += 1
            mx = max(mx, i - j + 1)
        return bool(up) and mx <= 100, f"max {mx} Upstox calls in a rolling 30 minutes"
    v.check("Upstox calls in any rolling 30 minutes <= 100", rolling)

    cons = set()

    def constituents():
        cons.update(r["Symbol"].strip() for r in csv.DictReader((d / "inputs" / "ind_nifty100list.csv").open(encoding="utf-8-sig")))
        return len(cons) == 100, f"{len(cons)} symbols"
    v.check("100 constituents archived", constituents)

    intraday = [r for r in req if "/intraday/" in r.get("url", "")]

    def raw_hashes():
        bad = []
        for r in intraday:
            p = d / "raw" / r["label"].split(" ", 1)[1] / f"{int(r['seq']):05d}.json"
            if not p.is_file():
                bad.append(f"{r['seq']} missing")
            elif sha(p) != r["sha256"]:
                bad.append(f"{r['seq']} hash")
        return bool(intraday) and not bad, f"{len(intraday)} raw files; problems {bad[:5]}"
    v.check("every intraday request has its raw file, and it re-hashes to the request row", raw_hashes)

    fin = [r for r in intraday if r["label"].startswith("final ")]

    def final_sweep():
        syms = [r["label"].split(" ", 1)[1] for r in fin]
        return len(fin) == 100 and set(syms) == cons and len(set(syms)) == 100, f"{len(fin)} final responses"
    v.check("final sweep: exactly one response per constituent", final_sweep)

    def timing():
        t31, t40 = T(f"{session}T15:31:00+05:30"), T(f"{session}T15:40:00+05:30")
        early = [r["seq"] for r in fin if T(r["sent_at"]) < t31]
        last = max(T(r["received_at"]) for r in req)
        return not early and last <= t40, f"final requests before 15:31: {early[:5]}; last response {last.isoformat()}"
    v.check("final sweep from 15:31; last response by the 15:40 hard stop", timing)

    def bars():
        bad, ohlc = [], []
        for r in fin:
            s = r["label"].split(" ", 1)[1]
            try:
                rc = T(r["received_at"])
                closed = {t: x for t, x in candles_of(d / "raw" / s / f"{int(r['seq']):05d}.json", session).items() if t + timedelta(minutes=5) <= rc}
                rows = list(csv.DictReader((d / "bars" / f"{s}.csv").open(encoding="utf-8")))
                got = {ts_ist(x["ts"], session): x for x in rows}
                ok = [t.strftime("%H:%M") for t in sorted(got)] == GRID and set(got) == set(closed) and len(rows) == len(got) and all(
                    abs(float(got[t][k]) - float(closed[t][i])) < 1e-9 for t in got for i, k in enumerate(["open", "high", "low", "close", "volume"]))
                if not ok:
                    bad.append(s)
                if any(not (float(x["low"]) <= min(float(x["open"]), float(x["close"])) <= max(float(x["open"]), float(x["close"])) <= float(x["high"])) for x in rows):
                    ohlc.append(s)
            except Exception as exc:
                bad.append(f"{s}: {type(exc).__name__}: {str(exc)[:60]}")
        v.lines.append(f"INFO vendor OHLC inconsistency (a data observation, not a verdict): {ohlc[:10]}")
        return bool(fin) and not bad, f"problems {bad[:5]}"
    v.check("bars: 75 per symbol 09:15-15:25, equal to the final raw response (own parser)", bars)

    def clock():
        refs, bad, master = [], [], []
        for r in req:
            url = r.get("url", "")
            is_ref = ("api.upstox.com" in url and "/intraday/" in url) or url.endswith("nsearchives.nseindia.com/content/indices/ind_nifty100list.csv")
            is_master = "assets.upstox.com" in url
            if not (is_ref or is_master):
                continue
            try:
                srv = parsedate_to_datetime(r["server_date"])
                if srv.tzinfo is None:
                    raise ValueError("Date header without timezone")
                mid = T(r["sent_at"]) + (T(r["received_at"]) - T(r["sent_at"])) / 2
                diff = abs((mid - srv).total_seconds())
            except Exception as exc:
                if is_ref:
                    bad.append(f"{r.get('seq')}: {type(exc).__name__}")
                continue
            (refs if is_ref else master).append(diff)
        v.lines.append("INFO instrument-master Date (excluded as a clock reference by the pre-run rule): " +
                       (", ".join(f"{x:.0f} s" for x in master) if master else "none"))
        ok = len(refs) >= 100 and not bad and max(refs) <= CLOCK_LIMIT_S
        return ok, (f"{len(refs)} reference rows; max |PC - server Date| {max(refs):.1f} s at the request midpoint" if refs else "no reference rows") +             (f"; malformed or missing Date on reference rows: {bad[:5]}" if bad else "")
    v.check(f"clock (pre-run rule): >= 100 reference rows, each within {CLOCK_LIMIT_S:.0f} s; instrument master excluded", clock)
    return v


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--session-date", required=True)
    try:
        a = ap.parse_args(argv)
    except SystemExit:
        return 2
    d = Path(a.run_dir)
    if not d.is_dir():
        print(f"FAIL run folder not found: {d}\n\nINDEPENDENT VERDICT: NOT COMPLETE (run folder missing)")
        return 1
    v = verify(d, a.session_date)
    print("\n".join(v.lines))
    print("\nINDEPENDENT VERDICT:", "COMPLETE" if not v.fails else f"NOT COMPLETE ({len(v.fails)} failed)")
    return 0 if not v.fails else 1


if __name__ == "__main__":
    try:
        code = main()
    except Exception as exc:                                         # last line of defence: still no traceback
        print(f"FAIL verifier error: {type(exc).__name__}: {str(exc)[:200]}\n\nINDEPENDENT VERDICT: NOT COMPLETE")
        code = 1
    sys.exit(code)
