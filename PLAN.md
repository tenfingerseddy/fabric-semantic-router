# Open Fabric Ontology - 1-Page Plan

GitHub: `https://github.com/tenfingerseddy/open-fabric-ontology` | Licence: MIT | Runtime: Compiled Rust Single Binary

## 1. Problem

Business users want AI agents (Claude, Copilot, ChatGPT, Cursor) to pull deep, accurate data insights across all their company's live Microsoft Fabric Semantic Models. Microsoft Fabric Ontology requires maintaining a second preview TMDL item that rejects real Power Query M and Field Parameters (`HTTP 400`), strips RLS and Calculation Groups, breaks Data and Operations Agents on Semantic Models, turns `Decimal` into `null` in Graph, caps results at 200 rows, and lacks Service Principal MCP auth. Developer workbenches expose dozens of authoring tools built for model engineers, not business insights.

## 2. One blazing-fast business-user MCP (Compiled Rust)

**`open-fabric-ontology`** is an open, portable OneLake ontology format plus a single compiled Rust binary (zero Python/Node/.NET install) that connects **live** to Microsoft Fabric and Power BI workspaces (zero local files) and exposes **7 sharp, read-only tools** (4 live data tools + 3 open Virtual Ontology tools) plus an optional local `--http` sidecar:

1. **`discover`:** Scans live Fabric workspaces (`INFO.VIEW.*`) once in parallel into a local user-scoped `SQLite FTS5` index (`< 2 ms` search). Auto-links shared keys across models, detects parent chains, flags non-additive ratios from live DAX, and warns when two models define the same KPI differently.
2. **`peek`:** Checks real column values, date ranges, and nulls (from user-scoped cache or bounded live queries) so AI agents stop guessing filter spellings.
3. **`query`:** Executes structured slices (`SUMMARIZECOLUMNS` + `TREATAS` + `TOPN`) OR full read-only `EVALUATE` DAX, supporting **parallel multi-model batches** over a warm HTTP/2 pool, active relationship checks, non-additive `SUM` refusal, exact `Decimal` math, native VertiPaq RLS, in-flight dedupe, and refresh-generation caching (`< 1 ms` warm hit).
4. **`explain`:** Single-shot parallel top-drivers breakdown, period-over-period variance attribution, non-additive guard, and plain-English "why is this blank?" diagnosis.
5. **`ontology_search`, `ontology_resolve`, `ontology_lineage`:** Fast `< 2 ms` FTS5 search, deterministic resolution, and full provenance over an open MIT Virtual Ontology (`schemas/virtual-ontology.v1.schema.json`), with `discover --draft-ontology`, shifted-value dense-key coincidence guard, dual-axis additivity checks, and stateless Apache Ossie YAML export (`export --format ossie`).

## 3. Zero-admin live auth & speed design

- **Auth:** Microsoft work-account sign-in (pre-consented first-party client, zero Azure app registration), Service Principal (`FABRIC_*`/`AZURE_*`), or existing `az login` session. Cache keys always include `(user_hash, model_id, refresh_generation)` so RLS never leaks across users.
- **Speed:** Cuts Fabric's ~0.9 s per-call REST wire tax via local FTS5 discovery, user-scoped dimension caching, warm HTTP/2 batched queries, single-shot parallel `explain`, and tiny token payloads.

## 4. Out of scope & discipline

- Strictly read-only: zero model editing, zero TMDL authoring, zero deployment or admin mutation tools.
- Zero local CSV/PBIP file requirement.
- **No feature sprawl:** Keep the 7 read-only MCP tools frozen. Every future change must measurably improve live accuracy on hard models, end-to-end AI latency, LLM turn count, token/dollar cost, or code simplicity.

## 5. Milestones

- **v0.1:** Compiled Rust binary with live Entra/SPN/az auth, 4 MCP tools (`discover`, `peek`, `query`, `explain`), SQLite FTS5 + refresh-keyed HTTP/2 engine, 24-check automated HTTP/2 suite, and live Fabric cold-vs-warm benchmark.
- **v0.2 to v0.7 (Shipped):** Cross-platform Linux/macOS/Windows binaries, canonical quote/order-insensitive DAX query fusion with partial-failure isolation, live cross-model chains, 13-op type-aware filters (ISO DateTime, Boolean, flexible JSON coercion), parallel YoY variance + leave-one-out explain, cached Hybrid FTS5 + Vector Spotlight (`1.1 ms` across 50 models / 1,500 fields, `-66%` to `-82%` schema pruning, trigram typo healing), open Virtual Ontology v1 (`--draft-ontology`, `--ontology`, `--http`, 3 ontology tools, Ossie + Spotlight export), and `106 / 106` release checks.
- **v0.8 to v0.9 (Shipped):** Full MCP 2025/2026 spec parity (`readOnlyHint` tool annotations on all 7 tools, stateless Streamable HTTP `POST /mcp` with OBO Bearer RLS isolation, typed `structuredContent`, `refresh_gen` freshness receipts), per-user OBO auto-drafted ontology isolation, automatic stale-cache eviction & revoked model pruning, FTS5 stopword filtering, percent-encoded pagination tokens, symmetric row-key collision handling, bounded enterprise discovery concurrency (`buffer_unordered(8)`), and `122 / 122` release checks.
- **v1.0 to v1.4 (Shipped):** Renamed project, crate, CLI, and public repo to **`open-fabric-ontology`**, shipped shared portable OneLake & HTTPS Virtual Ontology (`--ontology onelake://...`, `--ontology https://...`, `discover --publish-ontology`, GitOps `validate`/`diff`/`plan --max-risk`/`publish`/`rollback` with blast radius, `locked` certified IDs, and `plan_sha256` receipts, `POST /v1/ontology/publish`, `POST /v1/ontology/rollback`), ontology-governed model auto-routing in `query` & `explain`, ontology-powered auto-bridging in `cross_model_filter` (`safe_treatas` vs `steward_only`), `ETag` `304` caching, ADLS Gen2 3-step atomic writes, bounded `429`/timeout retries, metadata-only guardrails, and `155 / 155` release checks.
