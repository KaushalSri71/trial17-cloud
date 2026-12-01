# trial17-cloud

Cloud runner for a passive market-data recorder (research only).

- No trading, no orders, no broker login, no credentials.
- This public repository holds code only. No market data is stored or published here.
- `connectivity_test.py`: checks from a GitHub-hosted runner whether the official sources answer; it logs only HTTP
  status, size, latency and clock difference.
