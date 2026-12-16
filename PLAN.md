# Fabric Semantic Router - 1-Page Plan

GitHub: `https://github.com/tenfingerseddy/fabric-semantic-router` | Licence: MIT | Runtime: Compiled Rust Single Binary

## 1. Problem

Business users want AI agents (Claude, Copilot, ChatGPT, Cursor) to pull deep, accurate data insights across all their company's live Microsoft Fabric Semantic Models. Microsoft Fabric Ontology requires maintaining a second preview TMDL item that rejects real Power Query M and Field Parameters (`HTTP 400`), strips RLS and Calculation Groups, breaks Data and Operations Agents on Semantic Models, turns `Decimal` into `null` in Graph, caps results at 200 rows, and lacks Service Principal MCP auth. Developer workbenches expose dozens of authoring tools built for model engineers, not business insights.

## 2. One blazing-fast business-user MCP (Compiled Rust)

**`fabric-semantic-router`** is a single compiled Rust binary (zero Python/Node/.NET install) that connects **live** to Microsoft Fabric and Power BI workspaces (zero local files) and exposes **7 sharp, read-only tools** (4 live data tools + 3 open Virtual Ontology tools) plus an optional local `--http` sidecar:

1. **`discover`:** Scans live Fabric workspaces (`INFO.VIEW.*`) once in parallel into a local user-scoped `SQLite FTS5` index (`< 2 ms` search). Auto-links shared keys across models, detects parent chains, flags non-additive ratios from live DAX, and warns when two models define the same KPI differently.
2. **`peek`:** Checks real column values, date ranges, and nulls (from user-scoped cache or bounded live queries) so AI agents stop guessing filter spellings.
3. **`query`:** Executes structured slices (`SUMMARIZECOLUMNS` + `TREATAS` + `TOPN`) OR full read-only `EVALUATE` DAX, supporting **parallel multi-model batches** over a warm HTTP/2 pool, active relationship checks, non-additive `SUM` refusal, exact `Decimal` math, native VertiPaq RLS, in-flight dedupe, and refresh-generation caching (`< 1 ms` warm hit).
4. **`explain`:** Single-shot parallel top-drivers breakdown, period-over-period variance attribution, non-additive guard, and plain-English "why is this blank?" diagnosis.
5. **`ontology_search`, `ontology_resolve`, `ontology_lineage`:** Fast `< 2 ms` FTS5 search, deterministic resolution, and full provenance over an open MIT Virtual Ontology (`schemas/virtual-ontology.v1.schema.json`), with `discover --draft-ontology`, shifted-value dense-key coincidence guard, dual-axis additivity checks, and stateless Apache Ossie YAML export (`export --format ossie`).

## 3. Zero-admin live auth & speed design

- **Auth:** Microsoft work-account sign-in (pre-consented first-party client, zero Azure app registration), Service Principal (`FABRIC_*`/`AZURE_*`), or existing `az login` session. Cache keys always include `(user_hash, model_id, refresh_generation)` so RLS never leaks across users.
- **Speed:** Cuts Fabric's ~0.9 s per-call REST wire tax via local FTS5 discovery, user-scoped dimension caching, warm HTTP/2 batched queries, single-shot parallel `explain`, and tiny token payloads.

## 4. Out of scope

- Strictly read-only: zero model editing, zero TMDL authoring, zero deployment or admin mutation tools.
- Zero local CSV/PBIP file requirement.

## 5. Milestones

- **v0.1:** Compiled Rust binary with live Entra/SPN/az auth, 4 MCP tools (`discover`, `peek`, `query`, `explain`), SQLite FTS5 + refresh-keyed HTTP/2 engine, 24-check automated HTTP/2 suite, and live Fabric cold-vs-warm benchmark.
- **v0.2+:** Cross-platform release binaries (Linux, macOS, Windows), same-grain DAX query fusion, cross-model chains, range/fuzzy filters, parallel variance explain, and open Virtual Ontology v1 (`--draft-ontology`, `--ontology`, `--http`, 3 ontology MCP tools, Apache Ossie export).
