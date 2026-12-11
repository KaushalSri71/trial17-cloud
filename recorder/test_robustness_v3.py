"""Regression tests of the version 2 robustness fix (owner's approval of 2026-11-29). Offline: a fake transport and a
fake clock; outputs only in pytest's temporary folder. The 43 version 1 tests run unchanged beside these
(`test_recorder.py`, `test_downloader.py`, byte-identical copies)."""
from __future__ import annotations

import csv
import hashlib
import io
import json
import shutil
import subprocess
import sys
from contextlib import redirect_stdout
from datetime import timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import guards                                                   # noqa: E402
import recorder as rec                                          # noqa: E402
import verify_run as vr                                         # noqa: E402
from test_recorder import ISIN, SESSION, SYMS, FakeClock, FakeTransport  # noqa: E402

HERE = Path(__file__).resolve().parent


class HookTransport(FakeTransport):
    """FakeTransport whose intraday bodies can be replaced (by call number and symbol); Date header in real GMT form."""

    def __init__(self, clock, hook=None, **kw):
        super().__init__(clock, **kw)
        self.hook = hook

    def get(self, url, timeout=15.0):
        st, hdr, body = super().get(url, timeout)
        if st == 200:
            hdr = {"Date": self.clock.now().astimezone(timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")}
        if st == 200 and self.hook and "/intraday/" in url:
            n = len(self.calls)
            sym = next(s for s in SYMS if f"%7C{ISIN[s]}/" in url)
            new = self.hook(n, sym, json.loads(body))
            if new is not None:
                body = new if isinstance(new, bytes) else json.dumps(new).encode()
                self.served[n] = body
        return st, hdr, body


def go(tmp_path, hook=None, clock=None, **kw):
    clock = clock or FakeClock()
    tr = HookTransport(clock, hook=hook, **kw)
    v = rec.run(SESSION, clock=clock, transport=tr, out_root=tmp_path / "recorded_5m", root=tmp_path)
    return v, tr, tmp_path / "recorded_5m" / SESSION


def at_call(k, change):
    """Hook that changes the body of exactly call number k."""
    return lambda n, sym, js: change(js) if n == k else None


def candle0(js, value):
    js["data"]["candles"][0] = value
    return js


# ---------------------------------------------------------------- parser unit tests (no run)
GOOD = {"status": "success", "data": {"candles": [["2026-11-30T09:20:00+05:30", 1, 2, 0.5, 1.5, 10, 0],
                                                  ["2026-11-30T09:15:00+05:30", 1, 2, 0.5, 1.5, 10, 0]]}}


@pytest.mark.parametrize("body,why", [
    (json.dumps({"status": "success", "data": {}}).encode(), "data.candles missing"),
    (json.dumps({"status": "success"}).encode(), "data.candles missing"),
    (json.dumps({"status": "error", "errors": []}).encode(), "status is not"),
    (b"<html>gateway</html>", "not JSON"),
    (json.dumps({"status": "success", "data": {"candles": {}}}).encode(), "not a list"),
    (json.dumps({"status": "success", "data": {"candles": [["2026-11-30T09:15:00+05:30", 1, 2]]}}).encode(), "malformed candle structure"),
    (json.dumps({"status": "success", "data": {"candles": ["x"]}}).encode(), "malformed candle structure"),
    (json.dumps({"status": "success", "data": {"candles": [[None, 1, 2, 0.5, 1.5, 10]]}}).encode(), "not text"),
    (json.dumps({"status": "success", "data": {"candles": [["not-a-time", 1, 2, 0.5, 1.5, 10]]}}).encode(), "invalid timestamp"),
    (json.dumps({"status": "success", "data": {"candles": [["2026-11-30T09:15:00", 1, 2, 0.5, 1.5, 10]]}}).encode(), "without timezone offset"),
    (json.dumps({"status": "success", "data": {"candles": [["2026-11-30T03:45:00+00:00", 1, 2, 0.5, 1.5, 10]]}}).encode(), "timezone mismatch"),
    (json.dumps({"status": "success", "data": {"candles": [["2026-11-27T09:15:00+05:30", 1, 2, 0.5, 1.5, 10]]}}).encode(), "not on the session date"),
    (json.dumps({"status": "success", "data": {"candles": [["2026-11-30T09:17:00+05:30", 1, 2, 0.5, 1.5, 10]]}}).encode(), "off the 09:15-15:25"),
    (json.dumps({"status": "success", "data": {"candles": [["2026-11-30T15:30:00+05:30", 1, 2, 0.5, 1.5, 10]]}}).encode(), "off the 09:15-15:25"),
    (json.dumps({"status": "success", "data": {"candles": [["2026-11-30T09:15:00+05:30", "1", 2, 0.5, 1.5, 10]]}}).encode(), "non-numeric"),
    (json.dumps({"status": "success", "data": {"candles": [["2026-11-30T09:15:00+05:30", True, 2, 0.5, 1.5, 10]]}}).encode(), "non-numeric"),
    (b'{"status": "success", "data": {"candles": [["2026-11-30T09:15:00+05:30", NaN, 2, 0.5, 1.5, 10]]}}', "non-finite"),
    (json.dumps({"status": "success", "data": {"candles": [["2026-11-30T09:15:00+05:30", 1, 2, 0.5, 1.5, 10]] * 2}}).encode(), "duplicate")])
def test_parser_rejects_with_a_reason(body, why):
    with pytest.raises(rec.PayloadError, match=why):
        rec.parse_candles(body, SESSION)


GOOD_0915 = ["2026-11-30T09:15:00+05:30", 1, 2, 0.5, 1.5, 10]


def test_auction_placeholder_1530_is_ignored():
    body = json.dumps({"status": "success", "data": {"candles": [
        ["2026-11-30T15:30:00+05:30", 1.5, 1.5, 1.5, 1.5, 0], GOOD_0915]}}).encode()
    out = rec.parse_candles(body, SESSION)
    assert [c for _, c in out] == [GOOD_0915]


@pytest.mark.parametrize("c", [
    ["2026-11-30T15:30:00+05:30", 1.5, 1.5, 1.5, 1.5, 7],        # volume not zero
    ["2026-11-30T15:30:00+05:30", 1.5, 1.6, 1.5, 1.5, 0],        # not flat
    ["2026-11-30T15:35:00+05:30", 1.5, 1.5, 1.5, 1.5, 0],        # another time
    ["2026-11-29T15:30:00+05:30", 1.5, 1.5, 1.5, 1.5, 0],        # another date
    ["2026-11-30T15:30:00+05:30", "1.5", "1.5", "1.5", "1.5", 0]])
def test_other_off_grid_candles_still_rejected(c):
    body = json.dumps({"status": "success", "data": {"candles": [c, GOOD_0915]}}).encode()
    with pytest.raises(rec.PayloadError):
        rec.parse_candles(body, SESSION)



def test_parser_accepts_a_good_payload():
    out = rec.parse_candles(json.dumps(GOOD).encode(), SESSION)
    assert [t.strftime("%H:%M") for t, _ in out] == ["09:20", "09:15"] and all(t.tzinfo for t, _ in out)


# ---------------------------------------------------------------- the recorder: controlled failures in a run
@pytest.mark.parametrize("name,change,why", [
    ("malformed candle structure", lambda js: candle0(js, ["2026-11-30T09:15:00+05:30", 1]), "malformed candle structure"),
    ("missing data.candles", lambda js: {"status": "success", "data": {}}, "data.candles missing"),
    ("invalid timestamp", lambda js: candle0(js, ["30/11/2026 09:15", 1, 2, 0.5, 1.5, 10, 0]), "invalid timestamp"),
    ("missing timezone offset", lambda js: candle0(js, ["2026-11-30T09:15:00", 1, 2, 0.5, 1.5, 10, 0]), "without timezone offset"),
    ("timezone mismatch", lambda js: candle0(js, ["2026-11-30T03:45:00+00:00", 1, 2, 0.5, 1.5, 10, 0]), "timezone mismatch"),
    ("missing candle timestamp", lambda js: candle0(js, [None, 1, 2, 0.5, 1.5, 10, 0]), "not text")])
def test_malformed_day_payload_is_a_controlled_failure(tmp_path, name, change, why):
    k = 150                                                       # a day snapshot well after 09:15
    v, tr, d = go(tmp_path, hook=at_call(k, change))
    res = (d / "RESULT.md").read_text(encoding="utf-8")
    assert v == "INCOMPLETE" and "malformed payload" in res and why in res, name
    raw = next((d / "raw").rglob(f"{k:05d}.json"))                 # the raw evidence is kept byte for byte
    assert raw.read_bytes() == tr.served[k]
    assert not (d / "recorder.lock").exists() and not (d / "FINALIZATION_FAILED.md").exists()
    assert len(list((d / "bars").glob("*.csv"))) == 100            # the other data are still finalized
    assert json.loads((d / "status.json").read_text())["state"] == "DONE_INCOMPLETE"


def test_malformed_final_payload_leaves_that_symbol_without_bars(tmp_path):
    def hook(n, sym, js):
        if sym == SYMS[7] and js["data"]["candles"] and js["data"]["candles"][0][0].endswith("15:25:00+05:30"):
            return {"status": "success", "data": {"candles": [["2026-11-30T15:25:00", 1, 2, 0.5, 1.5, 10, 0]]}}
    v, tr, d = go(tmp_path, hook=hook)
    res = (d / "RESULT.md").read_text(encoding="utf-8")
    assert v == "INCOMPLETE" and f"{SYMS[7]}: no final-sweep response" in res and "without timezone offset" in res
    assert not (d / "bars" / f"{SYMS[7]}.csv").exists() and (d / "bars" / f"{SYMS[8]}.csv").exists()


def test_per_symbol_finalization_failure_is_recorded(tmp_path):
    state = {}

    def hook(n, sym, js):
        if sym == SYMS[0] and js["data"]["candles"] and js["data"]["candles"][0][0].endswith("15:25:00+05:30"):
            state["seq"] = n
        if sym == SYMS[-1] and js["data"]["candles"] and js["data"]["candles"][0][0].endswith("15:25:00+05:30"):
            p = tmp_path / "recorded_5m" / SESSION / "raw" / SYMS[0] / f"{state['seq']:05d}.json"
            p.unlink()                                            # a raw file lost before finalization
    v, tr, d = go(tmp_path, hook=hook)
    res = (d / "RESULT.md").read_text(encoding="utf-8")
    assert v == "INCOMPLETE" and f"{SYMS[0]}: bars could not be built" in res
    assert len(list((d / "bars").glob("*.csv"))) == 99 and (d / "MANIFEST_sha256.csv").exists()


def test_finalization_crash_uses_the_emergency_path(tmp_path, monkeypatch):
    def boom(self, fatal=""):
        raise RuntimeError("simulated finalization crash")
    monkeypatch.setattr(rec.Run, "finish", boom)
    v, tr, d = go(tmp_path)                                       # no exception escapes run()
    assert v == "INCOMPLETE"
    assert "simulated finalization crash" in (d / "FINALIZATION_FAILED.md").read_text(encoding="utf-8")
    assert (d / "RESULT.md").read_text(encoding="utf-8").startswith("# Recorder result: INCOMPLETE")
    assert (d / "recorder.lock").exists()                         # the lock is kept; a re-run stays refused
    assert (d / "requests.csv").exists() and len(list((d / "raw").rglob("*.json"))) > 1000
    assert json.loads((d / "status.json").read_text())["state"] == "FINALIZATION_FAILED_INCOMPLETE"
    with pytest.raises(rec.HaltError):
        go(tmp_path)


def test_import_scan_of_v2_runtime_and_verifier():
    assert rec.guard_selftest() == []
    assert rec.import_scan([HERE / "verify_run.py"], {"__future__", "argparse", "csv", "hashlib", "json", "sys", "datetime", "email", "pathlib"}) == []
    assert not any(m == "algo" or m.startswith("algo.") for m in sys.modules)


def test_rate_limits_and_schedule_unchanged_from_v1():
    assert (rec.T_START, rec.T_PAUSE, rec.T_FINAL, rec.T_HARD_STOP) == ("09:16:00", "15:00:00", "15:31:00", "15:40:00")
    assert (rec.DAY_GAP_S, rec.FINAL_GAP_S, rec.MAX_LOOP_GAP_S) == (18.0, 3.0, 120.0)
    assert rec.Run(session=SESSION, clock=FakeClock(), transport=None, out_root=Path("x"), root=Path("x").resolve().parent).limiter.limit == 100
    assert hashlib.sha256((HERE / "guards.py").read_bytes()).hexdigest() == hashlib.sha256((HERE.parent / "recorder" / "guards.py").read_bytes()).hexdigest()


# ---------------------------------------------------------------- the independent verifier
@pytest.fixture(scope="module")
def complete_run(tmp_path_factory):
    base = tmp_path_factory.mktemp("complete")
    v, tr, d = go(base)
    assert v == "COMPLETE"
    return d


def verify(d, session=SESSION):
    buf = io.StringIO()
    with redirect_stdout(buf):
        code = vr.main(["--run-dir", str(d), "--session-date", session])
    return code, buf.getvalue()


def copy(src, tmp_path):
    dst = tmp_path / "run"
    shutil.copytree(src, dst)
    return dst


def test_verifier_passes_a_complete_run(complete_run):
    code, out = verify(complete_run)
    assert code == 0 and "INDEPENDENT VERDICT: COMPLETE" in out
    assert not [l for l in out.splitlines() if l.startswith("FAIL ")] and sum(l.startswith("PASS ") for l in out.splitlines()) == 14   # the verifier v3 has 14 checks (journal check added)


@pytest.mark.parametrize("case", ["missing RESULT.md", "missing requests.csv", "missing manifest", "missing raw file", "raw hash mismatch",
                                  "unexpected JSON schema", "missing candle timestamp", "malformed Date header", "missing status.json",
                                  "missing bars file", "stray file"])
def test_verifier_fails_in_a_controlled_way(complete_run, tmp_path, case):
    d = copy(complete_run, tmp_path)
    req = list(csv.DictReader((d / "requests.csv").open(encoding="utf-8")))
    fin = [r for r in req if r["label"].startswith("final ")]
    raw0 = d / "raw" / fin[0]["label"].split(" ", 1)[1] / f"{int(fin[0]['seq']):05d}.json"
    if case == "missing RESULT.md":
        (d / "RESULT.md").unlink()
    elif case == "missing requests.csv":
        (d / "requests.csv").unlink()
    elif case == "missing manifest":
        (d / "MANIFEST_sha256.csv").unlink()
    elif case == "missing raw file":
        raw0.unlink()
    elif case == "raw hash mismatch":
        raw0.write_bytes(raw0.read_bytes() + b" ")
    elif case == "unexpected JSON schema":
        raw0.write_bytes(b'{"status": "success", "payload": []}')
    elif case == "missing candle timestamp":
        js = json.loads(raw0.read_bytes())
        js["data"]["candles"][0][0] = None
        raw0.write_bytes(json.dumps(js).encode())
    elif case == "malformed Date header":
        rows = req
        rows[3]["server_date"] = "yesterday-ish"
        b = io.StringIO()
        w = csv.DictWriter(b, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
        (d / "requests.csv").write_text(b.getvalue(), encoding="utf-8")
    elif case == "missing status.json":
        (d / "status.json").unlink()
    elif case == "missing bars file":
        (d / "bars" / f"{SYMS[0]}.csv").unlink()
    elif case == "stray file":
        (d / "raw" / "extra.txt").write_text("x")
    code, out = verify(d)
    assert code == 1 and "NOT COMPLETE" in out and "Traceback" not in out, out[-600:]
    assert any(l.startswith("FAIL ") for l in out.splitlines())


def test_verifier_on_missing_and_empty_folders(tmp_path):
    code, out = verify(tmp_path / "nothing-here")
    assert code == 1 and "run folder not found" in out
    (tmp_path / "empty").mkdir()
    code, out = verify(tmp_path / "empty")
    assert code == 1 and "NOT COMPLETE" in out and "Traceback" not in out


def test_verifier_as_a_script_never_prints_a_traceback(tmp_path):
    (tmp_path / "e").mkdir()
    p = subprocess.run([sys.executable, "-I", "-B", str(HERE / "verify_run.py"), "--run-dir", str(tmp_path / "e"), "--session-date", SESSION],
                       capture_output=True, text=True, timeout=120)
    assert p.returncode == 1 and "Traceback" not in p.stdout + p.stderr and "NOT COMPLETE" in p.stdout
