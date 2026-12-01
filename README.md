# trial17-cloud

Cloud runner for a passive market-data recorder (research only).

- No trading, no orders, no broker login, no credentials in code.
- This public repository holds code only. Recorded data goes to a separate **private** repository.
- Public run pages show metadata only (verdicts and counts), never prices.

## Status (anyone with the link)

Runs and results: <https://github.com/KaushalSri71/trial17-cloud/actions>

Each run page has a short summary: recorder result, requests, failures and, after the final phase, the independent
verifier's verdict.

## Schedule (weekdays, automatic)

| Time (IST) | Phase | What it does |
|---|---|---|
| 09:08 | day | start-up checks (NIFTY 100 list, instrument mapping), then samples the 100 stocks until 15:00 |
| 15:13 | final | waits for 15:31, final sweep of all 100, builds bars, result, manifest, then the independent verifier |

GitHub may start a scheduled run some minutes late. On a market holiday the run ends INCOMPLETE.

## Manual start from a phone

Actions -> **recorder** -> **Run workflow** -> choose a phase -> **Run workflow** (needs a GitHub login with write
access to this repository). `preflight` runs only the start-up checks.

## Files

- `recorder/recorder.py`: the recorder (version 3: two phases, journal written as it happens).
- `recorder/guards.py`: URL allow-list, header and write guards, rate limiter (100 calls per rolling 30 minutes).
- `recorder/verify_run.py`: independent read-only verifier.
- `recorder/test_*.py`: offline tests (fake network, fake clock).
- `connectivity_test.py`: one-off check that the official sources answer from a GitHub runner.
