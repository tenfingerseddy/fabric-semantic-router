# Changelog

## Unreleased (v0.2.0 ready)

- Added automatic same-grain DAX query fusion inside `query` batches: multiple structured queries sharing one model, grain, and filters merge into a single `SUMMARIZECOLUMNS` HTTP call (`fused: true`) while mixed grains and `TOPN` stay parallel.
- Added `cross_model_filter` inside `query`: resolves entity keys or cyclic-safe multi-hop parent chains from one live Semantic Model (using a fast zero-hash Rust BFS) and pushes exact IDs into a second model via `TREATAS(...)`.
- Added `.github/workflows/release.yml` to build and attach stripped release binaries for Linux x86_64, macOS Apple Silicon, and Windows x86_64 (`.exe`) on every `v*` tag.
- Expanded automated verification suite to `27 / 27` checks (`tests/router_suite.rs`).

## v0.1.0 (2026-12-16)

- Initial public release of `fabric-semantic-router`: single compiled Rust binary (~7 MB, ~3.6 ms cold boot) connecting live to Microsoft Fabric and Power BI Semantic Models.
- Exposed 4 read-only business-user MCP tools (`discover`, `peek`, `query`, `explain`).
- Implemented zero-admin Entra device-code sign-in, Service Principal auth, and `az login` fallback with `0600` disk token caching and per-user SHA-256 RLS cache isolation.
- Added local `SQLite FTS5` catalog (`< 2 ms`), refresh-generation query caching (`< 1 ms`), in-flight deduplication, active non-additive ratio guardrails, relationship reachability checks, and cross-model KPI conflict alerts.
