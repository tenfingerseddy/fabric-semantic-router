# Changelog

## Unreleased (v0.3.0 ready)

- Added type-aware DAX literals (`DATE(Y, M, D)` for ISO dates, bare numeric literals for integer/decimal columns) and range filter operators (`from`, `after`, `up_to`, `before`, `between`) in `query` and `explain`.
- Added automatic fuzzy filter value resolution (`"north"` -> `"North"`, `"contoso"` -> `"Contoso Energy"`) against user-scoped cached dimensions with transparent `resolved_filters` receipts.
- Added single-shot parallel period-over-period variance attribution (`compare_filters`) inside `explain`, returning `current_value`, `previous_value`, `delta`, `delta_pct`, and ranked variance drivers with `contribution_to_change_pct`.
- Added mathematical sum-of-parts additivity check inside `explain` so opaque non-additive measures are caught even when Fabric masks `Expression` as `null` for read-only REST users.
- Expanded automated verification suite to `32 / 32` checks with zero `cargo clippy -- -D warnings`.

## v0.2.0 (2026-12-16)

- Added automatic same-grain DAX query fusion inside `query` batches: multiple structured queries sharing one model, grain, and filters merge into a single `SUMMARIZECOLUMNS` HTTP call (`fused: true`) while mixed grains and `TOPN` stay parallel.
- Added `cross_model_filter` inside `query`: resolves entity keys or cyclic-safe multi-hop parent chains from one live Semantic Model (using a fast zero-hash Rust BFS) and pushes exact IDs into a second model via `TREATAS(...)`.
- Added `.github/workflows/release.yml` to build and attach stripped release binaries for Linux x86_64, macOS Apple Silicon, and Windows x86_64 (`.exe`) on every `v*` tag.
- Expanded automated verification suite to `27 / 27` checks (`tests/router_suite.rs`).

## v0.1.0 (2026-12-16)

- Initial public release of `fabric-semantic-router`: single compiled Rust binary (~7 MB, ~3.6 ms cold boot) connecting live to Microsoft Fabric and Power BI Semantic Models.
- Exposed 4 read-only business-user MCP tools (`discover`, `peek`, `query`, `explain`).
- Implemented zero-admin Entra device-code sign-in, Service Principal auth, and `az login` fallback with `0600` disk token caching and per-user SHA-256 RLS cache isolation.
- Added local `SQLite FTS5` catalog (`< 2 ms`), refresh-generation query caching (`< 1 ms`), in-flight deduplication, active non-additive ratio guardrails, relationship reachability checks, and cross-model KPI conflict alerts.
