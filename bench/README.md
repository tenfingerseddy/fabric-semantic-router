# Live Microsoft Fabric Benchmark Harness

Run `bench/live_bench.py` against any live Microsoft Fabric workspace to compare serial Power BI REST calls against `fabric-semantic-router` (cold and warm) on your own capacity.

## Usage

```bash
cargo build --release
python3 bench/live_bench.py --workspace "Your Workspace Name"
```

## What It Measures

1. **Cross-workspace discovery:** Serial `INFO.VIEW.*` REST calls vs parallel cold sync and `< 2 ms` warm SQLite FTS5 search.
2. **Same-grain DAX query fusion:** Multiple measures executed serially vs fused into one HTTP call (`fused_calls_saved`) and `< 1 ms` warm cache hits.
3. **Pre-flight safety:** Typo rejection and illegal non-additive ratio `SUM`/`SUMX` blocking with zero wasted Fabric HTTP round-trips.
