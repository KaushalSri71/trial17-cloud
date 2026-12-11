"""Trial 17 passive data recorder, version 3 (owner's approval of 2026-12-01: cloud setup on GitHub Actions).

Changes from version 2 (`india/data/trial17/recorder_v2/recorder.py`, kept unchanged with its hash):
  - the session can run in two phases, because a GitHub-hosted job may run at most 6 hours:
      `--phase day`   start-up checks, then day sampling until 15:00; writes `DAY_DONE.json`; exits;
      `--phase final` restores the day phase's state from its journal, waits for 15:31, runs the final sweep,
                      finalizes (bars, RESULT, manifest). Its own Upstox limiter is seeded from the journal, so the
                      100-calls-per-rolling-30-minutes limit holds across the two phases;
      `--phase full`  the version 2 behaviour in one process (kept for local runs and the version 2 tests);
  - journal written AS IT HAPPENS, each line flushed and fsync'ed: `requests.jsonl` (one line per request, the same
    fields as requests.csv plus the payload-validation result) and `events.jsonl` (notes, failures, interruptions).
    A power cut, a killed runner or a crash no longer loses the request record (the weakness of 30 Nov and 1 Dec);
  - the data folder is a parameter (`--data-dir`): on GitHub it is the checkout of the private data repository; the
    point-in-time membership file is read from `<data-dir>/static/nifty100_daily.parquet`.
Unchanged: guards (byte-identical guards.py), URL allow-list, no credentials, start-up checks, sampling schedule,
18 s / 3 s gaps, 100 calls per rolling 30 minutes, first HTTP 429 halts the rest of the session (also across phases),
payload validation, raw responses kept byte for byte, INCOMPLETE on any failure, manifest design (status.json, lock
files and the manifest itself are not listed). No movers, signals, levels, entries, exits, fills or P&L.

    python -I -B recorder/recorder.py --data-dir data --session-date 2026-12-02 --phase day
    python -I -B recorder/recorder.py --data-dir data --session-date 2026-12-02 --phase final
    python -I -B recorder/recorder.py --data-dir data --session-date 2026-12-02 --preflight
"""
from __future__ import annotations

import argparse
import ast
import csv
import gzip
import hashlib
import io
import json
import os
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))      # -I does not add the script's folder
import guards                                                   # noqa: E402

IST = timezone(timedelta(hours=5, minutes=30))
DATA_DIR = guards.TRIAL17 / "data"                              # default; overridden by --data-dir
CONSTITUENTS_URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty100list.csv"
MASTER_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
INTRADAY = "https://api.upstox.com/v3/historical-candle/intraday/NSE_EQ%7C{isin}/minutes/5"
T_START, T_PAUSE, T_FINAL, T_HARD_STOP = "09:16:00", "15:00:00", "15:31:00", "15:40:00"
DAY_GAP_S, FINAL_GAP_S, MAX_LOOP_GAP_S = 18.0, 3.0, 120.0
EXPECTED_BARS = [f"{h:02d}:{m:02d}" for h in range(9, 16) for m in range(0, 60, 5) if "09:15" <= f"{h:02d}:{m:02d}" <= "15:25"]
ALLOWED_IMPORTS = {"__future__", "argparse", "ast", "csv", "gzip", "hashlib", "io", "json", "os", "sys", "time", "urllib",
                   "dataclasses", "datetime", "pathlib", "re", "tempfile", "collections", "guards", "pandas"}
UNCERTAINTY = ("Whether Upstox's rate limit is shared with other processes on the same runner or IP is NOT verified. "
               "The 100-calls-per-rolling-30-minutes limit is the owner's hard limit, not a measured share.")
REQ_FIELDS = ["seq", "label", "url", "sent_at", "received_at", "http_status", "bytes", "sha256", "server_date", "error"]
JOURNAL_FILES = ("requests.jsonl", "events.jsonl")
LOCKS = ("recorder.lock", "day.lock", "final.lock")


def paths(data_dir: Path) -> tuple[Path, Path]:
    return Path(data_dir) / "recorded_5m", Path(data_dir) / "static" / "nifty100_daily.parquet"


OUT_ROOT, PIT = paths(DATA_DIR)


class HaltError(RuntimeError):
    pass


class PayloadError(ValueError):
    """An intraday response that does not have the expected structure."""


def parse_ts(s, session: str) -> datetime:
    """An aware candle timestamp: ISO text with offset +05:30, on the session date, on the 09:15-15:25 grid."""
    if not isinstance(s, str):
        raise PayloadError(f"timestamp is not text: {s!r}"[:120])
    try:
        ts = datetime.fromisoformat(s)
    except ValueError:
        raise PayloadError(f"invalid timestamp {s!r}"[:120]) from None
    if ts.tzinfo is None or ts.utcoffset() is None:
        raise PayloadError(f"timestamp without timezone offset {s!r}"[:120])
    if ts.utcoffset() != timedelta(hours=5, minutes=30):
        raise PayloadError(f"timezone mismatch (offset {ts.utcoffset()}, expected +05:30) {s!r}"[:120])
    if ts.strftime("%Y-%m-%d") != session:
        raise PayloadError(f"timestamp not on the session date {s!r}"[:120])
    if ts.strftime("%H:%M") not in EXPECTED_BARS or ts.second or ts.microsecond:
        raise PayloadError(f"timestamp off the 09:15-15:25 5-minute grid {s!r}"[:120])
    return ts


def is_auction_placeholder(c, session: str) -> bool:
    """Owner decision B (2026-12-11): since the NSE closing-auction change of 2026-12-07, the vendor adds a
    15:30 candle with volume 0 and open = high = low = close. Exactly that pattern is ignored; any other
    15:30 candle is still off the grid and rejected."""
    return (isinstance(c, list) and len(c) >= 6 and c[0] == f"{session}T15:30:00+05:30"
            and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in c[1:6])
            and c[5] == 0 and c[1] == c[2] == c[3] == c[4])


def parse_candles(body: bytes, session: str) -> list:
    """Validate an intraday response; returns [(aware ts, candle list)] or raises PayloadError."""
    try:
        js = json.loads(body)
    except Exception:
        raise PayloadError("body is not JSON") from None
    if not isinstance(js, dict) or js.get("status") != "success":
        raise PayloadError(f"status is not 'success': {str(js)[:80]}")
    data = js.get("data")
    if not isinstance(data, dict) or "candles" not in data:
        raise PayloadError("data.candles missing")
    candles = data["candles"]
    if not isinstance(candles, list):
        raise PayloadError("data.candles is not a list")
    out, seen = [], set()
    for c in candles:
        if not isinstance(c, list) or len(c) < 6:
            raise PayloadError(f"malformed candle structure {str(c)[:80]}")
        if is_auction_placeholder(c, session):
            continue
        ts = parse_ts(c[0], session)
        if ts in seen:
            raise PayloadError(f"duplicate candle timestamp {c[0]}")
        seen.add(ts)
        for v in c[1:6]:
            if isinstance(v, bool) or not isinstance(v, (int, float)) or v != v or v in (float("inf"), float("-inf")):
                raise PayloadError(f"non-numeric or non-finite OHLC or volume in {str(c)[:80]}")
        out.append((ts, c))
    return out


def map_symbols(csv_body: bytes, master_body: bytes) -> dict:
    """Constituent CSV + instrument master -> {symbol: isin}; raises HaltError unless exactly 100 map to NSE_EQ|<ISIN>."""
    rows = list(csv.DictReader(io.StringIO(csv_body.decode("utf-8-sig"))))
    off = {x["Symbol"].strip(): x["ISIN Code"].strip() for x in rows}
    if len(off) != 100 or len(rows) != 100:
        raise HaltError(f"constituent CSV has {len(rows)} rows / {len(off)} symbols, not 100")
    master = json.loads(gzip.decompress(master_body))
    eq = {(x.get("trading_symbol"), x.get("isin")): x.get("instrument_key") for x in master
          if x.get("segment") == "NSE_EQ" and x.get("instrument_type") == "EQ"}
    missing = [s for s, i in off.items() if eq.get((s, i)) != f"NSE_EQ|{i}"]
    if missing:
        raise HaltError(f"instrument mapping failed for {missing}")
    return dict(sorted(off.items()))


# ------------------------------------------------------------------ injectable clock and transport
class RealClock:
    def now(self) -> datetime:
        return datetime.now(IST)

    def mono(self) -> float:
        return time.monotonic()

    def sleep(self, s: float) -> None:
        time.sleep(max(0.0, s))


class UrllibTransport:
    """Plain HTTPS GET through the guards; never sends credentials; returns (status, headers, body)."""

    def get(self, url: str, timeout: float = 15.0):
        guards.check_url(url)
        headers = guards.check_headers({"User-Agent": guards.USER_AGENT, "Accept": "*/*"})
        req = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, dict(r.headers), r.read()
        except urllib.error.HTTPError as e:
            return e.code, dict(e.headers or {}), e.read() if hasattr(e, "read") else b""


# ------------------------------------------------------------------ self-checks
RUNTIME_FILES = ("recorder.py", "guards.py")


def import_scan(files=None, allowed=None) -> list[str]:
    here = Path(__file__).resolve().parent
    files = files or [here / n for n in RUNTIME_FILES]
    allowed = allowed or ALLOWED_IMPORTS
    bad = []
    for f in files:
        tree = ast.parse(f.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            names = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module]
            for n in names:
                if n.split(".")[0] not in allowed:
                    bad.append(f"{f.name}: {n}")
    return bad


def guard_selftest() -> list[str]:
    errs = []
    ok_urls = [CONSTITUENTS_URL, MASTER_URL, INTRADAY.format(isin="INE117A01022")]
    bad_urls = ["http://api.upstox.com/v3/historical-candle/intraday/NSE_EQ%7CINE117A01022/minutes/5",
                "https://api.upstox.com/v2/order/place", "https://api.upstox.com/v2/login/authorization/token",
                "https://api.upstox.com/v3/historical-candle/intraday/NSE_EQ%7CINE117A01022/minutes/5?token=x",
                "https://example.com/x", "https://api.kotaksecurities.com/x"]
    for u in ok_urls:
        try:
            guards.check_url(u)
        except guards.GuardError as e:
            errs.append(f"allowed URL refused: {e}")
    for u in bad_urls:
        try:
            guards.check_url(u)
            errs.append(f"forbidden URL accepted: {u}")
        except guards.GuardError:
            pass
    try:
        guards.check_headers({"Authorization": "Bearer x"})
        errs.append("Authorization header accepted")
    except guards.GuardError:
        pass
    for p in (guards.INDIA / "algo" / "x.txt", guards.INDIA / "data" / "paper_accounts" / "x.db", guards.INDIA / "x.txt"):
        try:
            guards.check_write_path(p)
            errs.append(f"forbidden write accepted: {p}")
        except guards.GuardError:
            pass
    if any(m == "algo" or m.startswith("algo.") for m in sys.modules):
        errs.append("an `algo` module is loaded")
    return errs + import_scan()


# ------------------------------------------------------------------ the run
@dataclass
class Run:
    session: str
    clock: object = field(default_factory=RealClock)
    transport: object = field(default_factory=UrllibTransport)
    out_root: Path = OUT_ROOT
    preflight: bool = False
    seq: int = 0
    failures: list = field(default_factory=list)
    halted_429: bool = False
    stopped: bool = False
    interrupted: list = field(default_factory=list)
    symbols: dict = field(default_factory=dict)          # symbol -> isin
    final_ok: dict = field(default_factory=dict)          # symbol -> raw path of the final-sweep response
    snapshots: dict = field(default_factory=dict)         # symbol -> list of (received_at, raw path)
    log: list = field(default_factory=list)
    recording: bool = False
    root: Path = guards.TRIAL17
    pit: Path = PIT
    day_end: str = T_PAUSE                               # v3.1: end of day sampling, never after 15:00

    def __post_init__(self):
        if not (len(self.day_end) == 8 and "09:16:00" <= self.day_end <= T_PAUSE):
            raise HaltError(f"day end {self.day_end!r} must be HH:MM:SS between 09:16:00 and {T_PAUSE}")
        name = f"preflight_{self.clock.now():%Y%m%dT%H%M%S}" if self.preflight else self.session
        self.dir = guards.check_write_path(self.out_root / name, self.root)
        self.limiter = guards.RateLimiter(limit=100, window_s=1800.0, min_gap_s=DAY_GAP_S)
        self.req_rows = []

    # -- journal: appended and fsync'ed as it happens
    def journal(self, name: str, obj: dict) -> None:
        if name not in JOURNAL_FILES:
            raise guards.GuardError(f"not a journal file: {name}")
        p = guards.check_write_path(self.dir / name, self.root)
        p.parent.mkdir(parents=True, exist_ok=True)
        with open(p, "a", encoding="utf-8", newline="\n") as fh:
            fh.write(json.dumps(obj, ensure_ascii=False) + "\n")
            fh.flush()
            os.fsync(fh.fileno())

    def note(self, msg: str, kind: str = "note") -> None:
        t = self.clock.now().isoformat(timespec="seconds")
        self.log.append(f"{t}  {msg}")
        try:
            self.journal("events.jsonl", {"at": t, "kind": kind, "msg": msg})
        except Exception:
            pass                                                # the journal must never stop recording

    def at(self, hms: str) -> datetime:
        return datetime.fromisoformat(f"{self.session}T{hms}+05:30")

    def status(self, state: str) -> None:
        guards.replace_status(self.dir / "status.json", root=self.root, data=json.dumps({
            "state": state, "session": self.session, "pid": os.getpid(), "updated": self.clock.now().isoformat(timespec="seconds"),
            "calls_total": self.seq, "calls_in_rolling_30min": self.limiter.in_window(self.clock.mono()),
            "failures": len(self.failures), "halted_429": self.halted_429, "stopped": self.stopped,
            "final_sweep_ok": len(self.final_ok), "symbols": len(self.symbols)}, indent=1).encode())

    def fetch(self, url: str, label: str, counted: bool):
        if self.halted_429:
            raise HaltError("halted after HTTP 429")
        before = self.clock.now()
        w = 0.0
        if counted:
            w = self.limiter.wait_time(self.clock.mono())
            if w > 0:
                self.clock.sleep(w)
            self.limiter.record(self.clock.mono())
        self.seq += 1
        sent = self.clock.now()
        self.check_gap(before, w, "before a request")
        try:
            st, hdr, body = self.transport.get(url)
            err = ""
        except Exception as exc:
            st, hdr, body, err = 0, {}, b"", repr(exc)[:200]
        recv = self.clock.now()
        row = {"seq": self.seq, "label": label, "url": url, "sent_at": sent.isoformat(), "received_at": recv.isoformat(),
               "http_status": st, "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest() if body else "",
               "server_date": hdr.get("Date", hdr.get("date", "")), "error": err}
        self.req_rows.append(row)
        try:
            self.journal("requests.jsonl", row)
        except Exception as exc:
            self.failures.append(f"journal write failed at seq {self.seq}: {repr(exc)[:80]}")
        if st == 429:
            self.halted_429 = True
            self.failures.append(f"{label}: HTTP 429")
            self.note(f"HTTP 429 on {label}: all requests halted for the rest of the session (no retry)", "halt_429")
            raise HaltError("HTTP 429")
        if st != 200:
            self.failures.append(f"{label}: HTTP {st} {err}")
            self.note(f"{label}: HTTP {st} {err}", "request_failed")
            return None
        return recv, body

    # -- start-up checks
    def startup(self) -> None:
        errs = guard_selftest()
        if errs:
            raise HaltError("guard self-test failed: " + "; ".join(errs))
        import pandas as pd
        d = pd.read_parquet(self.pit, columns=["date", "security", "symbol_on_day"])
        d["date"] = pd.to_datetime(d["date"]).dt.strftime("%Y-%m-%d")
        last = d[d.date <= self.session].date.max()
        pit = set(d[d.date == last].symbol_on_day.dropna())
        r = self.fetch(CONSTITUENTS_URL, "constituents", counted=False)
        if r is None:
            raise HaltError("constituent CSV not retrieved")
        _, csv_body = r
        guards.write_new(self.dir / "inputs" / "ind_nifty100list.csv", csv_body, self.root)
        rows = list(csv.DictReader(io.StringIO(csv_body.decode("utf-8-sig"))))
        off = {x["Symbol"].strip() for x in rows}
        if len(off) == 100 and off != pit:
            raise HaltError(f"constituents differ from the PIT list of {last}: only NSE {sorted(off - pit)}; only PIT {sorted(pit - off)}")
        r = self.fetch(MASTER_URL, "instrument master", counted=True)
        if r is None:
            raise HaltError("instrument master not retrieved")
        _, master_body = r
        guards.write_new(self.dir / "inputs" / "NSE.json.gz", master_body, self.root)
        self.symbols = map_symbols(csv_body, master_body)
        self.note(f"constituents: 100, equal to the PIT membership of {last} (PIT file's latest date)")
        lines = ["file,url,received_at,bytes,sha256"]
        for f, u in (("ind_nifty100list.csv", CONSTITUENTS_URL), ("NSE.json.gz", MASTER_URL)):
            row = next(x for x in self.req_rows if x["url"] == u)
            lines.append(f"{f},{u},{row['received_at']},{row['bytes']},{row['sha256']}")
        guards.write_new(self.dir / "inputs" / "inputs.csv", ("\n".join(lines) + "\n").encode(), self.root)
        self.note("instrument mapping: 100 of 100 symbols mapped to NSE_EQ|<ISIN> with the NSE CSV's ISIN")

    # -- restore the day phase (final phase only)
    def restore(self) -> None:
        """Rebuild state from the day phase's files: symbols from the archived inputs (no network), requests and
        snapshots from requests.jsonl and the raw files, failures and interruptions from the journal and DAY_DONE.json.
        The limiter is seeded with the Upstox calls of the last 30 minutes."""
        errs = guard_selftest()
        if errs:
            raise HaltError("guard self-test failed: " + "; ".join(errs))
        inp = self.dir / "inputs"
        if not (inp / "ind_nifty100list.csv").is_file() or not (inp / "NSE.json.gz").is_file():
            raise HaltError("day phase inputs missing: the day phase did not pass its start-up checks")
        self.symbols = map_symbols((inp / "ind_nifty100list.csv").read_bytes(), (inp / "NSE.json.gz").read_bytes())
        reqf = self.dir / "requests.jsonl"
        for line in (reqf.read_text(encoding="utf-8").splitlines() if reqf.is_file() else []):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except Exception:
                self.failures.append("requests.jsonl: an unreadable line (likely cut by an interruption)")
                continue
            self.req_rows.append({k: row.get(k, "") for k in REQ_FIELDS})
        self.seq = max([int(r["seq"]) for r in self.req_rows] + [0])
        for r in self.req_rows:
            st = int(r["http_status"] or 0)
            if st == 429:
                self.halted_429 = True
                self.failures.append(f"{r['label']}: HTTP 429 (day phase)")
            elif st != 200:
                self.failures.append(f"{r['label']}: HTTP {st} {r['error']} (day phase)")
            elif r["label"].startswith("day "):
                sym = r["label"].split(" ", 1)[1]
                p = self.dir / "raw" / sym / f"{int(r['seq']):05d}.json"
                try:
                    body = p.read_bytes()
                    if hashlib.sha256(body).hexdigest() != r["sha256"]:
                        raise PayloadError("raw file does not match its journal hash")
                    parse_candles(body, self.session)
                    self.snapshots.setdefault(sym, []).append((datetime.fromisoformat(r["received_at"]), p.resolve()))
                except Exception as exc:
                    self.failures.append(f"{sym}: day snapshot seq {r['seq']} not usable: {repr(exc)[:80]}")
        done = self.dir / "DAY_DONE.json"
        if done.is_file():
            info = json.loads(done.read_text(encoding="utf-8"))
            self.interrupted += info.get("interrupted", [])
            if info.get("stopped"):
                self.stopped = True
            self.failures += [f"(day phase) {x}" for x in info.get("other_failures", [])]
        else:
            self.interrupted.append("the day phase did not finish (no DAY_DONE.json)")
            evf = self.dir / "events.jsonl"             # without DAY_DONE, read its failures from the journal
            for line in (evf.read_text(encoding="utf-8").splitlines() if evf.is_file() else []):
                try:
                    ev = json.loads(line)
                except Exception:
                    continue
                if ev.get("kind") in ("payload_error", "interruption", "crash", "halt", "stop"):
                    self.failures.append(f"(day phase journal) {ev.get('kind')}: {str(ev.get('msg'))[:120]}")
        now, mono = self.clock.now(), self.clock.mono()
        for r in self.req_rows:
            if guards.is_upstox(r["url"]):
                age = (now - datetime.fromisoformat(r["sent_at"])).total_seconds()
                if 0 <= age < self.limiter.window_s:
                    self.limiter.calls.append(mono - age)
        self.limiter.calls = type(self.limiter.calls)(sorted(self.limiter.calls))
        self.note(f"final phase restored: {len(self.req_rows)} requests, {sum(len(v) for v in self.snapshots.values())} usable day snapshots, "
                  f"{len(self.failures)} failures, {len(self.limiter.calls)} Upstox calls in the last 30 minutes")

    # -- sampling
    def sample(self, sym: str, final: bool) -> None:
        r = self.fetch(INTRADAY.format(isin=self.symbols[sym]), f"{'final' if final else 'day'} {sym}", counted=True)
        if r is None:
            return
        recv, body = r
        p = guards.write_new(self.dir / "raw" / sym / f"{self.seq:05d}.json", body, self.root)
        try:
            parse_candles(body, self.session)
        except Exception as exc:
            why = str(exc) if isinstance(exc, PayloadError) else f"unexpected {repr(exc)[:80]}"
            self.failures.append(f"{sym}: malformed payload (seq {self.seq}): {why}")
            self.note(f"malformed payload, seq {self.seq}, {sym}: {why}", "payload_error")
            return
        self.snapshots.setdefault(sym, []).append((recv, p))
        if final:
            self.final_ok[sym] = p

    def check_gap(self, before: datetime, planned_s: float, where: str) -> None:
        if not self.recording:
            return
        extra = (self.clock.now() - before).total_seconds() - planned_s
        if extra > MAX_LOOP_GAP_S:
            self.interrupted.append(f"{extra:.0f} s unaccounted {where}, at {self.clock.now().isoformat(timespec='seconds')}")
            self.note(f"interruption: {self.interrupted[-1]}", "interruption")

    def wait(self, seconds: float) -> None:
        before = self.clock.now()
        self.clock.sleep(seconds)
        self.check_gap(before, seconds, "during a wait")

    def stop_requested(self) -> bool:
        if (self.dir / "STOP").exists():
            if not self.stopped:
                self.note("STOP file found: stopping", "stop")
            self.stopped = True
        return self.stopped

    def loop_day(self) -> None:
        syms = list(self.symbols)
        i = 0
        while self.clock.now() < self.at(T_START) and not self.stop_requested():
            self.status("WAITING")
            self.wait(min(30.0, (self.at(T_START) - self.clock.now()).total_seconds()))
        if self.clock.now() >= self.at(self.day_end):
            self.interrupted.append(f"started at {self.clock.now().isoformat(timespec='seconds')}, after the day sampling window")
            self.note(f"interruption: {self.interrupted[-1]}", "interruption")
        if self.day_end != T_PAUSE:
            self.note(f"day sampling planned to end at {self.day_end} (before {T_PAUSE}: the job's time limit); "
                      "the final sweep at 15:31 still returns every bar of the day")
        self.recording = True
        self.limiter.min_gap_s = DAY_GAP_S
        while not self.stop_requested() and self.clock.now() < self.at(self.day_end):
            self.sample(syms[i % len(syms)], final=False)
            i += 1
            self.status("RECORDING")

    def loop_final(self) -> None:
        if self.halted_429:
            self.note("final sweep skipped: an HTTP 429 halted the session", "halt_429")
            return
        self.recording = False                       # the wait for 15:31 is planned, not an interruption
        while not self.stop_requested() and self.clock.now() < self.at(T_FINAL):
            self.status("PAUSED_BEFORE_FINAL_SWEEP")
            self.clock.sleep(min(30.0, max(0.0, (self.at(T_FINAL) - self.clock.now()).total_seconds())))
        if self.clock.now() >= self.at(T_HARD_STOP):
            self.interrupted.append(f"final phase reached 15:31 only at {self.clock.now().isoformat(timespec='seconds')}, after the 15:40 hard stop")
            self.note(f"interruption: {self.interrupted[-1]}", "interruption")
            return
        self.recording = True
        self.limiter.min_gap_s = FINAL_GAP_S
        for sym in self.symbols:
            if self.stop_requested() or self.clock.now() >= self.at(T_HARD_STOP):
                break
            self.sample(sym, final=True)
            self.status("FINAL_SWEEP")

    def loop_full(self) -> None:                     # version 2 behaviour in one process
        self.loop_day()
        while not self.stop_requested() and self.clock.now() < self.at(T_FINAL):
            self.status("PAUSED_BEFORE_FINAL_SWEEP")
            self.wait(min(30.0, (self.at(T_FINAL) - self.clock.now()).total_seconds()))
        self.limiter.min_gap_s = FINAL_GAP_S
        for sym in list(self.symbols):
            if self.stop_requested() or self.clock.now() >= self.at(T_HARD_STOP):
                break
            self.sample(sym, final=True)
            self.status("FINAL_SWEEP")

    # -- results
    def finish_day(self, fatal: str) -> str:
        info = {"session": self.session, "finished_at": self.clock.now().isoformat(timespec="seconds"), "fatal": fatal,
                "day_end_planned": self.day_end,
                "requests": self.seq, "failures": len(self.failures), "halted_429": self.halted_429, "stopped": self.stopped,
                "interrupted": self.interrupted, "symbols": len(self.symbols),
                "other_failures": [f for f in self.failures if "HTTP" not in f]}   # HTTP failures are re-read from requests.jsonl
        if fatal:
            info["other_failures"].append(fatal)
        guards.write_new(self.dir / "DAY_DONE.json", json.dumps(info, indent=1).encode(), self.root)
        self.status("DAY_DONE")
        return "DAY_DONE" if not fatal else "DAY_HALTED"

    def finish_preflight(self, fatal: str) -> str:
        verdict = "PREFLIGHT_FAIL" if fatal else "PREFLIGHT_PASS"
        guards.write_new(self.dir / "requests.csv", _requests_csv(self), self.root)
        guards.write_new(self.dir / "RUN_LOG.md", ("# Recorder preflight log\n\n" + "\n".join(self.log) + "\n").encode(), self.root)
        guards.write_new(self.dir / "RESULT.md", (f"# Recorder preflight: {verdict}\n\n" + (f"Reason: {fatal}\n" if fatal else
                         "Constituents equal the PIT list; 100 of 100 symbols mapped; guards and import scan passed. Nothing was recorded.\n")
                         + f"\nUncertainty: {UNCERTAINTY}\n").encode(), self.root)
        self.status(f"DONE_{verdict}")
        return verdict

    def finish(self, fatal: str = "") -> str:
        import pandas as pd
        reasons = []
        if fatal:
            reasons.append(fatal)
        if self.halted_429:
            reasons.append("HTTP 429: halted")
        if self.stopped:
            reasons.append("stopped by STOP file")
        reasons += [f"request failed: {f}" for f in self.failures]
        reasons += [f"interruption: {x}" for x in self.interrupted]
        if (self.dir / "day.lock").exists():
            reasons.append("a day.lock was left: the day phase was killed before it finished")
        cov = []
        for sym in self.symbols:
            if sym not in self.final_ok:
                reasons.append(f"{sym}: no final-sweep response")
                continue
            try:
                snaps = self.snapshots.get(sym, [])
                fin_recv = next(rc for rc, p in snaps if p == self.final_ok[sym])
                closed = {ts: c for ts, c in parse_candles(self.final_ok[sym].read_bytes(), self.session)
                          if ts + timedelta(minutes=5) <= fin_recv}
                first_seen, revised = {}, set()
                for rc, p in sorted(snaps, key=lambda x: x[0]):
                    for ts, c in parse_candles(p.read_bytes(), self.session):
                        if ts + timedelta(minutes=5) > rc:
                            continue
                        first_seen.setdefault(ts, rc)
                        if ts in closed and list(c[1:6]) != list(closed[ts][1:6]):
                            revised.add(ts)
                hm = {ts.strftime("%H:%M") for ts in closed}
                miss = [b for b in EXPECTED_BARS if b not in hm]
                if miss:
                    reasons.append(f"{sym}: {len(miss)} bars missing in the final sweep (first {miss[:3]})")
                rows = [{"ts": ts.isoformat(), "open": c[1], "high": c[2], "low": c[3], "close": c[4], "volume": c[5],
                         "first_seen_at": first_seen.get(ts, fin_recv).isoformat(), "revised_between_snapshots": ts in revised}
                        for ts, c in sorted(closed.items())]
                b = io.StringIO()
                pd.DataFrame(rows).to_csv(b, index=False)
                guards.write_new(self.dir / "bars" / f"{sym}.csv", b.getvalue().encode(), self.root)
                cov.append((sym, len(hm), len(revised)))
            except Exception as exc:
                reasons.append(f"{sym}: bars could not be built: {repr(exc)[:120]}")
                self.note(f"finalization failure for {sym}: {repr(exc)[:200]}")
        if not self.symbols:
            reasons.append("no symbol was recorded")
        verdict = "COMPLETE" if not reasons else "INCOMPLETE"
        guards.write_new(self.dir / "requests.csv", _requests_csv(self), self.root)
        guards.write_new(self.dir / "RUN_LOG.md", ("# Recorder run log\n\n" + "\n".join(self.log) + "\n").encode(), self.root)
        res = [f"# Recorder result: {verdict}", "", f"Session {self.session}. Requests {self.seq}; failures {len(self.failures)}; "
               f"HTTP 429 {'YES' if self.halted_429 else 'no'}; symbols with a final sweep {len(self.final_ok)} of {len(self.symbols)}.",
               "", f"Uncertainty: {UNCERTAINTY}", "", "No movers, signals, levels, entries, exits, fills or P&L were computed.", ""]
        if reasons:
            res += ["## Why INCOMPLETE", ""] + [f"- {r}" for r in reasons[:500]] + [""]
        res += ["## Coverage", "", "| Symbol | Closed bars of the session | Bars revised between snapshots |", "|---|---|---|"]
        res += [f"| {s} | {n} of {len(EXPECTED_BARS)} | {r} |" for s, n, r in cov]
        guards.write_new(self.dir / "RESULT.md", ("\n".join(res) + "\n").encode(), self.root)
        files = sorted(p for p in self.dir.rglob("*") if p.is_file() and p.name != "status.json" and p.name not in LOCKS)
        man = ["file,bytes,sha256"] + [f"{p.relative_to(self.dir).as_posix()},{p.stat().st_size},{hashlib.sha256(p.read_bytes()).hexdigest()}" for p in files]
        guards.write_new(self.dir / "MANIFEST_sha256.csv", ("\n".join(man) + "\n").encode(), self.root)
        self.status(f"DONE_{verdict}")
        return verdict


def _lock(path: Path) -> None:
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    os.write(fd, str(os.getpid()).encode())
    os.close(fd)


def run(session: str, clock=None, transport=None, out_root: Path = OUT_ROOT, preflight: bool = False, root: Path = guards.TRIAL17,
        phase: str = "full", pit: Path = PIT, day_end: str = T_PAUSE) -> str:
    if preflight:
        phase = "preflight"
    if phase not in ("full", "day", "final", "preflight"):
        raise HaltError(f"unknown phase {phase}")
    r = Run(session=session, clock=clock or RealClock(), transport=transport or UrllibTransport(), out_root=out_root,
            preflight=preflight, root=root, pit=pit, day_end=day_end)
    if phase in ("full", "day"):
        if r.dir.exists():
            raise HaltError(f"{r.dir} exists: a run for this session was already started; nothing is overwritten")
        r.dir.mkdir(parents=True)
    elif phase == "final":
        if (r.dir / "RESULT.md").exists() or (r.dir / "final.lock").exists():
            raise HaltError(f"{r.dir}: the final phase already ran; nothing is overwritten")
        # a leftover day.lock means the day phase was killed (on GitHub the two phases never overlap: one concurrency
        # group); it is recorded as an interruption by restore() through the missing DAY_DONE.json, not a refusal
        r.dir.mkdir(parents=True, exist_ok=True)
    else:
        r.dir.mkdir(parents=True)
    lock = r.dir / {"full": "recorder.lock", "day": "day.lock", "final": "final.lock", "preflight": "recorder.lock"}[phase]
    _lock(lock)
    r.note(f"start, pid {os.getpid()}, phase {phase}. {UNCERTAINTY}")
    fatal = ""
    try:
        r.status("STARTING")
        if phase == "final":
            if (r.dir / "inputs").is_dir():
                r.restore()
            else:
                r.interrupted.append("the day phase never ran (no run folder or inputs)")
                r.startup()
            r.loop_final()
        else:
            r.startup()
            if phase == "day":
                r.loop_day()
            elif phase == "full":
                r.loop_full()
    except HaltError as exc:
        fatal = f"halted: {exc}"
        r.note(fatal, "halt")
    except Exception as exc:
        fatal = f"crash: {repr(exc)[:300]}"
        r.note(fatal, "crash")
    try:
        verdict = {"preflight": r.finish_preflight, "day": r.finish_day}.get(phase, r.finish)(fatal)
    except Exception as exc:
        return emergency_finish(r, fatal, exc)
    os.remove(lock)                            # a re-run of a finished final phase is refused by RESULT.md
    return verdict


def emergency_finish(r: Run, fatal: str, exc: Exception) -> str:
    """Finalization failed. Never COMPLETE. Keep every raw file, the journal and the lock; write NEW files only."""
    reason = f"finalization failed: {repr(exc)[:300]}"
    r.note(reason, "finalization_failed")
    steps = [("FINALIZATION_FAILED.md", lambda: ("# Recorder finalization FAILED: the run is INCOMPLETE\n\n"
                                               f"- {reason}\n" + (f"- earlier: {fatal}\n" if fatal else "") +
                                               "\nRaw responses and the journal (requests.jsonl, events.jsonl) are kept. The lock is kept.\n").encode()),
             ("RESULT.md", lambda: (f"# Recorder result: INCOMPLETE\n\n## Why INCOMPLETE\n\n- {reason}\n"
                                    + (f"- {fatal}\n" if fatal else "") + f"\nUncertainty: {UNCERTAINTY}\n").encode()),
             ("requests.csv", lambda: _requests_csv(r)),
             ("RUN_LOG.md", lambda: ("# Recorder run log (emergency)\n\n" + "\n".join(r.log) + "\n").encode())]
    for name, make in steps:
        try:
            if not (r.dir / name).exists():
                guards.write_new(r.dir / name, make(), r.root)
        except Exception:
            pass
    try:
        r.status("FINALIZATION_FAILED_INCOMPLETE")
    except Exception:
        pass
    return "INCOMPLETE"


def _requests_csv(r: Run) -> bytes:
    b = io.StringIO()
    w = csv.DictWriter(b, fieldnames=REQ_FIELDS)
    w.writeheader()
    w.writerows(r.req_rows)
    return b.getvalue().encode()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--session-date", required=True)
    ap.add_argument("--data-dir", default=str(DATA_DIR))
    ap.add_argument("--phase", choices=["day", "final", "full"], default="full")
    ap.add_argument("--preflight", action="store_true")
    ap.add_argument("--day-end", default=T_PAUSE, help="v3.1: end of day sampling, HH:MM:SS, at most 15:00:00 (set by the workflow "
                    "from the job's start so the job always ends before GitHub's time limit)")
    a = ap.parse_args()
    today = datetime.now(IST).strftime("%Y-%m-%d")
    if not a.preflight and a.session_date != today:
        print(f"session date {a.session_date} is not today ({today}); refusing")
        return 2
    out_root, pit = paths(Path(a.data_dir).resolve())
    v = run(a.session_date, out_root=out_root, pit=pit, preflight=a.preflight, phase=a.phase, day_end=a.day_end)
    print(v)
    return 0 if v in ("COMPLETE", "PREFLIGHT_PASS", "DAY_DONE") else 1


if __name__ == "__main__":
    raise SystemExit(main())
