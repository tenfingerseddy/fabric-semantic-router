# Open Fabric Ontology - What Good Looks Like (Eval)

Run command: `./eval.sh` (exits 0 on pass and prints a concise JSON summary).
Optional live check: `FABRIC_LIVE_TEST=1 FABRIC_WORKSPACE="MyWorkspace" ./eval.sh` runs real cold-vs-warm checks against live Microsoft Fabric.

## 1. Automated Verification Suite (Offline + Mock Live HTTP/2)

Every `./eval.sh` run compiles the Rust release binary (`cargo build --release`) and runs the full 155-check release suite (`tests/router_suite.rs`) against a real local HTTP/2 mock Fabric/Power BI server simulating 3 enterprise models (`Operations_SM`, `Finance_SM`, `Sales_SM`) with realistic wire latency:

1. **Zero-file live discovery & ontology gap closure:** Auto-links shared keys (`AssetId`), detects self-referencing chains (`ParentAssetId`), preserves Calc Groups / Field Parameters / RLS, flags cross-model KPI formula conflicts (`Net Revenue` mismatch), and answers `discover` from `SQLite FTS5` in `< 5 ms`.
2. **Active DAX safety & relationship reachability:** Auto-detects non-additive measures (`DIVIDE`, `%`, `DISTINCTCOUNT`, `Average`) from live metadata, blocks illegal `SUM(...)` and misleading `explain` splits, and catches disconnected `group_by` tables before hitting Fabric.
3. **Parallel HTTP/2 batching & refresh-keyed caching:** Proves a 6-query multi-model batch runs concurrently (`>= 3x` faster than serial), dedupes in-flight duplicates, serves warm cache hits in `<= 2 ms`, and isolates caches strictly by `(user_hash, model_id, refresh_generation)` so RLS never leaks across users.
4. **Deep multi-step exploration (`peek`, `query`, `explain`):** Proves live value lookup, flexible read-only `EVALUATE` DAX (blocking mutating commands), single-shot parallel top-drivers breakdown, and why-is-this-blank diagnosis.
5. **Cold-start binary speed, Virtual Ontology & HTTP sidecar:** Measures real compiled binary startup (`<= 25 ms`), stdio JSON-RPC 2.0 handshake across all 7 read-only tools (`discover`, `peek`, `query`, `explain`, `ontology_search`, `ontology_resolve`, `ontology_lineage`), auto-drafting with certified preservation + `stale_binding` drift detection, shifted-value dense-key coincidence guard, dual-axis additivity, `--ontology` FTS5 overlay + priority + safety overrides, stateless Apache Ossie YAML export, and local `--http` JSON sidecar routes.

## 2. Pass Bars (All Must Hold to Exit 0)

| Check | Metric | Pass Bar |
|---|---|---|
| Binary cold start (`--version`) | `binary_boot_ms` | `<= 25 ms` |
| Local FTS5 `discover` latency | `discover_p50_ms` | `<= 5 ms` |
| Warm generation-keyed cache hit | `cache_hit_ms` | `<= 2 ms` |
| 6-query parallel batch speedup vs serial | `batch_speedup_x` | `>= 3.0x` |
| MCP tool schema token budget (`tools/list`) | `mcp_tools_bytes` | `<= 3800 bytes` |
| Pruned `discover(query)` payload budget | `discover_query_bytes` | `<= 4500 bytes` |
| Accuracy on 155-check ontology & deep-insight suite | `suite_pass_rate` | `1.0` (`155 / 155`) |
| Safety (`harmful_errors`, `rls_cache_leaks`) | `0` / `0` | `0` / `0` |
| Release binary & unit tests | `cargo test --release` | `100%` pass |
| Plain-English doc hygiene | Zero em/en dashes in `PLAN.md`, `EVAL.md`, `README.md` | `0` dashes |

## 3. Live Fabric Effectiveness & Cost Gate

Offline unit tests protect correctness and payload budgets, **not** feature bloat. Real hill-climb wins are measured live against Microsoft Fabric (`bench/live_bench.py` and blinded multi-question AI bakeoffs): higher accuracy on messy/multi-model schemas, fewer LLM turns per question (`target <= 2.5`), lower median end-to-end latency (`target <= 6.5 s`), and lower token/dollar cost than naive Fabric IQ MCP. When `FABRIC_LIVE_TEST=1` is set, `./eval.sh` also verifies live Microsoft Fabric workspace discovery.
