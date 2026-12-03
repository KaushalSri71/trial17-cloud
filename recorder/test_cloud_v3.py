"""Offline tests of the version 3 cloud features: the two-phase session (day + final), the fsync'ed journal, restore
across phases, the 429 halt across phases, a killed day phase, late or missing phases, and the verifier's pre-run
clock rule. Fake transport and fake clock; outputs only in pytest's temporary folder; no network."""
from __future__ import annotations

import csv
import io
import json
import sys
from contextlib import redirect_stdout
from datetime import timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import recorder as rec                                          # noqa: E402
import verify_run as vr                                         # noqa: E402
from test_recorder import ISIN, SESSION, SYMS, FakeClock, FakeTransport  # noqa: E402


class GMTTransport(FakeTransport):
    """Real-form GMT Date headers; the instrument master gets a stale (cached-looking) Date, as seen live."""

    def get(self, url, timeout=15.0):
        st, hdr, body = super().get(url, timeout)
        if st == 200:
            when = self.clock.now().astimezone(timezone.utc)
            if "assets.upstox.com" in url:
                when = when.replace(hour=0, minute=0, second=0)                       # hours old, like the CDN copy
            hdr = {"Date": when.strftime("%a, %d %b %Y %H:%M:%S GMT")}
        return st, hdr, body


class Kill(BaseException):
    """Simulates the process being killed (not an Exception, so nothing inside the recorder catches it)."""


def day(tmp, clock=None, **kw):
    clock = clock or FakeClock("09:00:00")
    tr = GMTTransport(clock, **kw)
    v = rec.run(SESSION, clock=clock, transport=tr, out_root=tmp / "recorded_5m", root=tmp, phase="day")
    return v, tr


def final(tmp, start="15:13:00", **kw):
    clock = FakeClock(start)
    tr = GMTTransport(clock, **kw)
    v = rec.run(SESSION, clock=clock, transport=tr, out_root=tmp / "recorded_5m", root=tmp, phase="final")
    return v, tr, tmp / "recorded_5m" / SESSION


def verify(d):
    buf = io.StringIO()
    with redirect_stdout(buf):
        code = vr.main(["--run-dir", str(d), "--session-date", SESSION])
    return code, buf.getvalue()


def max_rolling(times, window=1800):
    ts, j, best = sorted(times), 0, 0
    for i, t in enumerate(ts):
        while t - ts[j] >= window:
            j += 1
        best = max(best, i - j + 1)
    return best


@pytest.fixture(scope="module")
def two_phase(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("twophase")
    vd, trd = day(tmp)
    d = tmp / "recorded_5m" / SESSION
    day_done = json.loads((d / "DAY_DONE.json").read_text())
    jsonl_after_day = len((d / "requests.jsonl").read_text().splitlines())
    vf, trf, d = final(tmp)
    return dict(vd=vd, vf=vf, d=d, trd=trd, trf=trf, day_done=day_done, jsonl_after_day=jsonl_after_day)


def test_day_phase_ends_at_1500_with_marker(two_phase):
    assert two_phase["vd"] == "DAY_DONE"
    dd = two_phase["day_done"]
    assert dd["failures"] == 0 and not dd["interrupted"] and dd["symbols"] == 100
    last_day_call = max(t for t, u in two_phase["trd"].calls)
    assert last_day_call.strftime("%H:%M") <= "15:00"


def test_journal_written_during_the_day_phase(two_phase):
    assert two_phase["jsonl_after_day"] == len(two_phase["trd"].calls)       # one fsync'ed line per request


def test_final_phase_completes_from_the_journal(two_phase):
    d = two_phase["d"]
    assert two_phase["vf"] == "COMPLETE", (d / "RESULT.md").read_text()[:1500]
    assert not any(u.endswith("NSE.json.gz") or "ind_nifty100list" in u for _, u in two_phase["trf"].calls)   # no new start-up requests
    assert len(two_phase["trf"].calls) == 100 and min(t for t, _ in two_phase["trf"].calls).strftime("%H:%M") >= "15:31"
    assert len(list((d / "bars").glob("*.csv"))) == 100
    assert not any((d / n).exists() for n in ("day.lock", "final.lock", "recorder.lock"))


def test_rolling_limit_holds_across_both_phases(two_phase):
    d = two_phase["d"]
    rows = list(csv.DictReader((d / "requests.csv").open(encoding="utf-8")))
    from datetime import datetime
    up = [datetime.fromisoformat(r["sent_at"]).timestamp() for r in rows if "upstox.com" in r["url"]]
    assert max_rolling(up) <= 100


def test_verifier_v3_passes_the_two_phase_run_and_excludes_the_stale_master_date(two_phase):
    code, out = verify(two_phase["d"])
    assert code == 0 and "INDEPENDENT VERDICT: COMPLETE" in out, out[-1500:]
    assert sum(l.startswith("PASS ") for l in out.splitlines()) == 14
    assert "INFO instrument-master Date (excluded" in out and "reference rows" in out


def test_final_phase_rerun_refused(two_phase, tmp_path):
    with pytest.raises(rec.HaltError):
        rec.run(SESSION, clock=FakeClock("15:13:00"), transport=GMTTransport(FakeClock()), out_root=two_phase["d"].parent,
                root=two_phase["d"].parents[1], phase="final")


def test_killed_day_phase_keeps_its_journal_and_final_is_incomplete(tmp_path):
    def kill(n, url):
        if n == 300:
            raise Kill()
    with pytest.raises(Kill):
        day(tmp_path, on_call=kill)
    d = tmp_path / "recorded_5m" / SESSION
    assert (d / "day.lock").exists() and not (d / "DAY_DONE.json").exists()
    assert len((d / "requests.jsonl").read_text().splitlines()) == 299            # every completed request survived
    vf, trf, d = final(tmp_path)
    res = (d / "RESULT.md").read_text()
    assert vf == "INCOMPLETE" and "did not finish" in res and "day.lock was left" in res
    code, out = verify(d)
    assert code == 1 and "Traceback" not in out


def test_429_in_day_phase_halts_the_final_phase(tmp_path):
    vd, trd = day(tmp_path, status_on={50: 429})
    assert vd == "DAY_HALTED" and len(trd.calls) == 50
    vf, trf, d = final(tmp_path)
    assert vf == "INCOMPLETE" and len(trf.calls) == 0 and "HTTP 429" in (d / "RESULT.md").read_text()


def test_final_phase_without_any_day_phase(tmp_path):
    vf, trf, d = final(tmp_path)
    assert vf == "INCOMPLETE" and "never ran" in (d / "RESULT.md").read_text()


def test_final_phase_started_after_the_hard_stop(tmp_path):
    day(tmp_path)
    vf, trf, d = final(tmp_path, start="15:45:00")
    assert vf == "INCOMPLETE" and len(trf.calls) == 0 and "after the 15:40 hard stop" in (d / "RESULT.md").read_text()


def test_day_failure_carries_into_the_final_verdict(tmp_path):
    day(tmp_path, status_on={120: 500})
    vf, trf, d = final(tmp_path)
    assert vf == "INCOMPLETE" and "HTTP 500" in (d / "RESULT.md").read_text()


def test_journal_refuses_other_file_names(tmp_path):
    r = rec.Run(session=SESSION, clock=FakeClock(), transport=None, out_root=tmp_path / "o", root=tmp_path)
    with pytest.raises(rec.guards.GuardError):
        r.journal("RESULT.md", {"x": 1})


def test_verifier_clock_rule_needs_100_references(tmp_path):
    d = tmp_path / "run"
    d.mkdir()
    rows = [{"seq": i, "label": f"day {SYMS[0]}", "url": rec.INTRADAY.format(isin=ISIN[SYMS[0]]), "sent_at": f"{SESSION}T10:00:00+05:30",
             "received_at": f"{SESSION}T10:00:00+05:30", "http_status": 200, "bytes": 1, "sha256": "", "server_date": "Wed, 30 Nov 2026 04:30:00 GMT",
             "error": ""} for i in range(1, 51)]
    with (d / "requests.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    code, out = verify(d)
    line = next(l for l in out.splitlines() if "clock (pre-run rule)" in l)
    assert line.startswith("FAIL") and "50 reference rows" in line


def test_early_day_end_still_completes(tmp_path):
    """v3.1: a job that starts early ends day sampling at its planned day end (here 13:00); the 15:31 sweep still
    returns every bar, so the session can be COMPLETE; the planned end is recorded, not counted as a failure."""
    clock = FakeClock("08:30:00")
    v = rec.run(SESSION, clock=clock, transport=GMTTransport(clock), out_root=tmp_path / "recorded_5m", root=tmp_path,
                phase="day", day_end="13:00:00")
    d = tmp_path / "recorded_5m" / SESSION
    dd = json.loads((d / "DAY_DONE.json").read_text())
    assert v == "DAY_DONE" and dd["day_end_planned"] == "13:00:00" and dd["failures"] == 0
    assert "planned to end at 13:00:00" in (d / "events.jsonl").read_text()
    vf, trf, d = final(tmp_path)
    assert vf == "COMPLETE", (d / "RESULT.md").read_text()[:800]
    code, out = verify(d)
    assert code == 0 and "INDEPENDENT VERDICT: COMPLETE" in out


@pytest.mark.parametrize("bad", ["15:30:00", "08:00:00", "1300", "13:00"])
def test_day_end_outside_the_window_is_refused(tmp_path, bad):
    with pytest.raises(rec.HaltError):
        rec.Run(session=SESSION, clock=FakeClock(), transport=None, out_root=tmp_path / "o", root=tmp_path, day_end=bad)


def test_cli_refuses_a_session_that_is_not_today(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["recorder.py", "--session-date", "2001-01-01", "--phase", "day", "--data-dir", "x"])
    assert rec.main() == 2
