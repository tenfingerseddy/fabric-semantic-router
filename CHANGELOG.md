# Changelog

## v1.4.20 (2026-12-27)

- Closed the last two raw `.additive` safety bypasses in `validate_readonly_dax` (`src/dax.rs`) and `draft_from_models` (`src/ontology.rs`) by unifying both onto `is_measure_additive`: cached models with hidden DAX expressions (such as percentile measures like `Refresh Duration P50 Seconds` and distinct-count measures like `# Customers`) now block illegal `SUM` and `SUMX` queries (including unquoted `SUM(Table[Measure])`) with zero Fabric HTTP calls and get marked `"additivity": "non_additive"` with `blockedOps: ["sum", "driver_share"]` in auto-drafted and published ontologies.

## v1.4.19 (2026-12-26)

- Added flexible LLM JSON coercion across `query` and `explain` (`src/engine.rs`, `src/mcp.rs`, `src/http.rs`, zero extra MCP schema tokens): `SingleQuerySpec` now accepts scalar strings for `measures` and `group_by`, a single object for `filters`, and singular aliases (`measure`, `filter`), while `explain` accepts `filter` (singular object or array) and `measures: [...]`, eliminating Turn-1 deserialization retries when AI agents omit brackets around single-item inputs.
- Added zero-config omitted-`model` auto-routing to `peek` (`src/engine.rs`, `src/mcp.rs`): omitting `model` now routes automatically on single-model workspaces (`routed_model_via: "catalog:single_model"`) and multi-model workspaces where the requested column uniquely identifies a model (`routed_model_via: "catalog:unique_column"`), bringing `peek` to full parity with `query` and `explain`.
- Fixed `resolve_model("")` (`src/engine.rs`) on multi-model workspaces to refuse silent alphabetical model guessing (`Model is required when multiple models are accessible`) instead of picking an arbitrary model.

## v1.4.18 (2026-12-26)

- Fixed raw DAX `query_cache` poisoning and silent `max_rows` truncation in `query` (`src/engine.rs`): raw `EVALUATE` DAX results are now cached up to the 10,000-row ceiling and sliced to the caller's `max_rows` on both live and cached reads, preventing a small `max_rows` call (such as `max_rows = 3`) from permanently truncating later calls for the same DAX with a larger `max_rows`, and emitting `"truncated": true` plus a clear warning whenever raw DAX rows exceed `max_rows`.
- Normalized DAX-style bracketed (`[Sales Amount]`) and table-qualified (`Key Measures[Sales Amount]`, `'Key Measures'[Sales Amount]`) references across `ontology_resolve` and `ontology_lineage` (`src/ontology.rs`), added exact synonym lookup in `ontology_lineage`, and guarded empty `resolve_term` queries from matching every object.

## v1.4.17 (2026-12-26)

- Upgraded `discover(query)` SQLite `catalog_fts` ranking and scoping (`src/cache.rs`, `src/engine.rs`): added exact and prefix `object_name` priority plus column-weighted BM25 (`object_name: 10.0`, `table_name: 3.0`, `model_name: 2.0`, `description: 1.0`) and pushed `model_id IN (...)` filtering directly into SQLite (`search_fts_scoped`). Eliminates cross-workspace `LIMIT` starvation when many workspaces are cached and fixes live `discover("Sales Amount")` and `discover("Gross Margin %")` so the exact measure ranks `#1` instead of missing the top 8 or ranking `#6`.
- Added explicit `"truncated": true` signaling on grouped `query` responses that hit `top` or `max_rows` (`src/engine.rs`), plus a clear warning when the silent default `max_rows` cap (500) is hit without `top` so AI agents never mistake a partial `returned_rows_sum` for the full grand total (zero extra bytes or HTTP calls on non-truncated queries).

## v1.4.16 (2026-12-26)

- Fixed negative-total driver ranking in `explain` (`src/engine.rs`): when a measure total is negative (such as a revenue shortfall or negative budget variance), `explain` now queries `TOPN(..., ASC)` instead of `DESC` so the largest negative shortfall drivers surface first instead of positive offsets. On live `Contoso` `Variance to Target` (`-1.57M`), `explain` shifted from returning 5 positive surplus cities (`Tehran`, `New Delhi`, ...) to the true top 5 shortfall cities (`Warrnambool`, `Cloverdale`, `North Sydney`, `Caloundra`, `Melbourne`, explaining `94.4%` of the shortfall).
- Compacted huge `TREATAS({...})` filter lists in `query` response previews (`statement` in `src/dax.rs` and returned `"dax"` via `compact_dax_preview` in `src/engine.rs`) without changing executed DAX or cache hashes, cutting live `cross_model_filter` response payloads by `98.3%` (`44,316 bytes` -> `760 bytes` when bridging 1,096 keys).
- Upgraded `ontology_search` FTS5 ranking (`src/cache.rs`) with exact/prefix `name` priority and BM25 column weighting (`name: 10.0`, `synonyms: 5.0`, `description: 1.0`) so searching `"sales amount"` ranks the exact `"Sales Amount"` metric `#1` ahead of other metrics that only mention it in their formula descriptions.

## v1.4.15 (2026-12-25)

- Fixed `peek` DAX ordering and `min`/`max` range accuracy (`src/engine.rs`): added `ORDER BY ... ASC` to both `SUMMARIZE` and `CONTAINSSTRING` `peek` queries, sorted returned values deterministically in Rust (`sort_peek_values`), and updated `min`/`max` when filtering non-truncated cached profiles locally, eliminating inverted `min > max` ranges caused by VertiPaq dictionary ordering.
- Added exact full-column `min`, `max`, and `total_distinct_count` bounds (`EVALUATE ROW("min", MIN(...), "max", MAX(...), "distinct_count", DISTINCTCOUNT(...))`, cached in `dim_cache`) whenever a non-search `peek` is truncated on high-cardinality columns (such as `Date[Date]` or `Customer[City]`), while keeping internal filter auto-healing zero-overhead (`include_full_bounds = false`). On live `Contoso` `Date[Date]`, `peek` shifted from inverted/truncated `min: 2005-01-10, max: 2005-01-03` to exact `min: 2005-01-01, max: 2011-12-31, total_distinct_count: 2556`.

## v1.4.14 (2026-12-25)

- Normalized DAX-style bracketed (`[Sales Amount]`) and table-qualified (`Key Measures[Sales Amount]`, `'Key Measures'[Sales Amount]`) measure references across `query`, `query_batch`, `sort_by`, `explain`, and model-less auto-routing (`src/engine.rs`), preventing wasted AI retry turns and allowing mixed bracketed/qualified slots in `query_batch` to fuse into 1 Fabric HTTP call.
- Deduplicated canonicalized `measures` and `group_by` lists case-insensitively before DAX generation and batch fusion (`src/engine.rs`), eliminating live Fabric HTTP 400 crashes when duplicate measures (or overlapping ontology synonyms) or duplicate shorthand/qualified columns (such as `["Category", "Product[Category]"]`) are passed in one call.
- Stripped internal Power BI diagnostic XML tags (`<oii>`, `<pii>`, `<ccon>`) inside `extract_pbi_error_message` (`src/fabric.rs`) for cleaner, shorter DAX error output.
- Replaced full `tables` arrays with compact `table_count` on low-relevance stub models in wide multi-model `discover(query)` (`src/engine.rs`), cutting 6-model workspace `discover(query)` payload size by `10.1%` without losing model visibility.

## v1.4.13 (2026-12-25)

- Upgraded `explain` auto-dimension selection (`src/engine.rs`) for multi-fact star schemas: conformed dimension tables on the `"one"` (`to_table`) side of active relationships now rank strictly ahead of unrelated leaf fact and simulation tables (`in_degree == 0`), tie-breaking by incoming relationship fan-in and deduplicating repeated concepts across tables (such as multiple `Region` columns). On Microsoft's 111-table `Fabric Capacity Metrics` model, `explain` latency dropped `83.2%` (`18,197 ms` -> `3,060 ms`) while shifting from 3 duplicate `Region` columns to 4 distinct star-schema dimensions (`Billing type`, `Region`, `Billable type`, `Workspace name`).
- Improved non-additive safety detection (`src/dax.rs`, `src/fabric.rs`, `src/engine.rs`) when Fabric masks DAX expressions for read-only users: caught percentile and median measures (`P50`, `P75`, `P90`, `P95`, `P99`, `Percentage`, `Pct`, `Median`, `Percentile`) by word-boundary name tokens and caught distinct-count / median / ratio measures from opening definition sentences (such as `"Distinct customers with sales in context."`) with zero false positives on additive counts, cutting wasted percentile breakdown calls by `96%`.
- Upgraded typo recovery in `suggest_similar` (`src/vector.rs`) to preserve `%` and `#` symbol intent and multi-word matches (`"Background %"` now ranks `%` measures `#1` instead of non-percentage columns), and capped trailing fallback lists in `format_not_found` (`src/engine.rs`) to `10` items when suggestions exist (`-37%` error payload bytes on 300+ measure models).

## v1.4.12 (2026-12-25)

- Generalized measure-holder display table detection in `check_reachability` (`src/dax.rs`) to also recognize measure tables (such as `Measurements`, `Key Measures`, `_Metrics`) that contain 1 single dummy or `Refresh Time` column alongside measures and have 0 relationships, fixing `explain` and eliminating false relationship warnings on models like `Power BI Release Plan`.
- Prevented token explosions on massive single-model workspaces (`> 20` tables or `> 40` measures, such as Microsoft's 87-table / 327-measure `Fabric Capacity Metrics` model): unfiltered `discover` now caps single-model measure previews at `40` (`measures_truncated: true`) and omits verbose `columns_by_table` (`columns_omitted: true`) when `> 20` tables exist, while `discover(query)` prunes `tables` down to query-relevant tables (`tables_pruned: true`, `table_count: N`).
- Aligned HTTP sidecar `POST /v1/ontology/search` default `limit` (`10`) with MCP `ontology_search` in `src/http.rs`.

## v1.4.11 (2026-12-24)

- Improved filtered drill-down `explain` (`src/engine.rs`): skipped columns already pinned to a single value by `filters` so `explain` never wastes a breakdown query echoing `100.0%` on the filtered column and instead drills directly into deeper dimensions (such as `Product[Brand]` and `Product[Subcategory]` when filtering `Product[Category]`).
- Demoted trivial 1-member breakdowns (`rows.len() == 1`, such as parent hierarchy echoes like `Continent = North America: 100%` when filtering `Country = United States`) behind multi-member business dimensions in both single-period and YoY `explain`.
- Forwarded auto-healed `resolved_filters` onto `explain` responses so transparent filter spelling resolutions (such as `"Appliances"` -> `"Home Appliances"`) are visible to AI agents and users.

## v1.4.10 (2026-12-24)

- Fixed duplicate metric, concept, and link ID collisions in `draft_from_models` (`src/ontology.rs`) when real enterprise models define symbol-variant measures (such as `# New Customers` vs `% New Customers`, or `Sales YoY` vs `Sales YoY %` vs `# Sales YoY %`): colliding slugs now disambiguate semantically (`_count`, `_pct`, `_amt`, then `_2`, `_3`) while non-colliding names keep their exact existing IDs, so `discover --draft-ontology` passes `validate` and OneLake `publish` cleanly on wide enterprise workspaces.
- Short-circuited non-numeric scalar measures (text labels, dates, booleans) in `explain` (`src/engine.rs`) with `0` wasted breakdown queries instead of running 4 parallel dimension scans and reporting `additive: true` with `0.0%` shares.
- Updated `validate_readonly_dax` (`src/dax.rs`) to strip leading DAX comments (`--`, `//`, `/* ... */`) before checking the `EVALUATE` / `DEFINE` read-only prefix so commented read-only DAX queries succeed on Turn 1.

## v1.4.9 (2026-12-24)

- Fixed `explain` (`src/engine.rs`) on `CALCULATE`-filtered measures (such as `Open Promises` with `CALCULATE(..., State = "Open")`): when a candidate dimension repeats the exact grand total on every row (`all_repeat_total`), `explain` now skips that filter-insensitive column on auto-pick (both single-period and YoY) so valid additive dimensions (`Region`, `Segment`, `AccountType`) succeed instead of falsely marking the entire measure non-additive; explicit `decompose_by` on a filter-insensitive column returns a clear `filter_insensitive` explanation.
- Auto-normalized reversed `between` range bounds in `build_filter_expr` (`src/dax.rs`) for ISO dates (`["2025-03-31", "2025-01-01"]`) and numbers (`[2025, 2024]`) so swapped bounds evaluate the intended inclusive range instead of silently returning 0 rows.
- Lowered default MCP `ontology_search` `limit` from `20` to `10` in `src/mcp.rs` (explicit `limit` still respected), cutting default `ontology_search` response tokens by roughly `50%`.

## v1.4.8 (2026-12-24)

- Canonicalized bare and shorthand column specs (`"Category"` -> `"Product[Category]"`, `"Year"` -> `"Date[Year]"`) inside `query_batch` before computing fusion keys so semantically identical same-grain slots fuse into 1 Fabric HTTP call (`fused_calls_saved >= 1`) even when one slot uses bare column shorthand.
- Updated `peek` (`src/engine.rs`, `src/mcp.rs`) to accept `Table[Column]` in `column` or `table`, or a bare unique column name when `table` is empty/omitted, eliminating wasted retry turns when AI agents pass qualified column specs to `peek`.
- Optimized blank-baseline YoY `explain` (`compare_filters` returning `null`): skips the 4 redundant per-dimension comparison queries (halving Fabric HTTP calls on blank baselines) and attaches a clear `comparison_warning` (plus `comparison_filter_hints` when available).

## v1.4.7 (2026-12-23)

- Added lazy zero-row filter recovery in `query` (`src/engine.rs`) with zero overhead on non-empty queries: when a structured filtered query returns 0 rows on a cold `dim_cache`, it runs a single bounded `peek` on string `is` filter columns (including server-side `CONTAINSSTRING` search on high-cardinality columns), auto-heals unique matches on Turn 1 (such as `"2009"` -> `"CY 2009"` or `"Cameras"` -> `"Cameras and camcorders"`), and attaches compact `filter_hints` (`unmatched`, `valid_values`) when no unique match exists.
- Expanded single-period `explain` breakdown fetch cap from `top_k` (`5`) to `(top_k * 4).clamp(25, 100)` while still returning only `top_k` rows in the response, enabling exact mathematical `failed_sum_of_parts` additivity checks on 6-to-24-member executive dimensions (catching hidden-DAX `DISTINCTCOUNT` overlap such as `# Customers` across `Product[Category]` with zero false positives on negative-offset additive measures).
- Cleaned up non-additive error messages in `src/dax.rs` and `src/engine.rs` when `INFO.VIEW.MEASURES()` returns an empty DAX expression (`auto-detected from measure name` instead of a blank `DAX: ` suffix).

## v1.4.6 (2026-12-23)

- Fixed `check_reachability` in `src/dax.rs` for measure-only display tables (such as `Key Measures`, `_Measures`, or `KPIs` with zero visible data columns and zero relationships): connected star-schema dimensions (`Product`, `Customer`, `Date`, `Store`) are now recognized as reachable while disconnected Calculation Group and parameter tables remain flagged. Eliminates false-positive relationship warnings in `query` and fixes `explain` on measure-table models (previously fell back to arbitrary first columns like `Customer[Name]` instead of executive axes like `Product[Category]` and `Customer[Country Region]`).
- Fixed `returned_rows_sum` in `src/engine.rs` to skip summing across disconnected `group_by` tables and Calculation Groups (such as `Time Intelligence[Time Calculation]` where rows represent `Current`, `YTD`, `PY`, and `YoY %`), preventing invalid cross-calculation totals while preserving exact additive totals on real dimension slices.

## v1.4.5 (2026-12-23)

- Fixed Vector Spotlight `discover(query)` column pruning and `date_axis` selection in `src/vector.rs`: excluded integer surrogate keys (`*Key`, `*Id`, `is_key`) from `is_date_col` and demoted unrequested surrogate keys (`0.25x`) so fact-table foreign keys like `Sales[OrderDateKey]` and `Sales[SalesLineKey]` never crowd out dimension columns or hijack `date_axis`.
- Added zero-allocation temporal query intent detection (`2024`, `2025`, `YoY`, `Q1`-`Q4`, `YTD`, month names) in `CompiledSpotlight::prune` to surface `Date[Year]`, `Date[Date]`, `Date[Quarter]`, and `Date[Month]` on Turn 1 without inflating model-level `spotlight_score` on unrelated models.
- Added a per-table column diversity cap during Spotlight pruning so a single fact table matching a query word cannot consume all 12 `columns_by_table` slots, preserving business dimensions (`Store[Region]`, `Product[Category]`, `Date[Year]`, `Date[Date]`) on Turn 1 while keeping `discover(query)` within the `4,500`-byte budget.
- Included `default_date_column` in `overlay_fingerprint` so ontology date-axis edits invalidate cached Spotlight indices immediately.

## v1.4.4 (2026-12-23)

- Surfaced live catalog discovery errors as `skipped_models` (`workspace`, `model`, `error`) in `discover` instead of silently swallowing failed models (for example paused or unsupported Direct Lake capacities) and returning an empty catalog.
- Scoped local SQLite FTS5 `discover(query)` matches strictly to the active workspace and model filter so cached objects from other workspaces never leak into `matches`, and seamlessly fetched uncached workspaces when switching `--workspace` without `--refresh`.
- Prevented token blow-ups on wide enterprise workspaces: unfiltered multi-model `discover` caps per-model measure previews at `15` (preserving true `measure_count` with `measures_truncated: true`, while single-model `discover(model=...)` still returns all measures), and `discover(query)` on workspaces with more than 3 models compacts low-relevance models into 1-line stubs (`-61%` on live 7-model unfiltered `discover` and `-45%` on filtered `discover(query)`).
- Excluded time columns such as `Dates[Day Name]` from automatic single-period `explain` breakdowns whenever any non-time business dimension exists (while still allowing explicit `decompose_by`), and broadened executive dimension recognition (`department`, `vendor`, `merchant`, `expense type`, `cost center`, `business unit`, etc.).

## v1.4.3 (2026-12-22)

- Fixed `explain` candidate dimension selection in `src/engine.rs`: excluded high-cardinality free-text and audit/log columns (`note`, `audit`, `comment`, `desc`, `log`, `email`, `url`, `address`, `json`, `hash`, `guid`, `batch`, etc.) and prioritized primary executive dimension columns (`region`, `category`, `segment`) before secondary dimensions or fact-table columns.
- Live Microsoft Fabric impact: cut cold YoY `explain` latency by `40.6%` (`1,587.5 ms` -> `943.1 ms`, warm `10.6 ms`), eliminated wasted fact-table free-text scans, surfaced all 4 executive axes (`Store[Region]`, `Customer[Region]`, `Product[Category]`, `Customer[Segment]`) in one call, and cut model-less variance question `Q14` wall time `-29.4%` (`17.7 s` -> `12.5 s`) and cost `-28.7%`.

## v1.4.2 (2026-12-22)

- Enriched `explain` blank-cell `culprit_filters` with inline `valid_values` (fetched in parallel from user-scoped cache or 1 bounded peek) so AI agents diagnose empty cells and list real valid spellings without an extra `peek` turn (`Q07` dropped from `6` -> `2` turns and `-49%` cost).
- Returned compact `other_dimensions` top drivers inside `explain` (both YoY `variance_drivers` and single-period `contributors`) from candidate dimensions already queried in parallel (`0` extra Fabric HTTP calls), cutting follow-up `explain` calls.
- Added unambiguous column shorthand resolution (`resolve_column_spec`) in `query` and `explain` supporting `Table[Column]`, `Table.Column`, `Table Column`, and unique bare column names (`Year` -> `Date[Year]`) while failing fast with exact disambiguation when multiple tables share a column name.
- Live 14-question Microsoft Fabric AI benchmark improvement vs `v1.4.1`: held `14 / 14` (`0` harmful errors) while cutting total AI turns `-10.2%` (`49` -> `44`, `40%` fewer than 2-tool IQ), median latency to `7.20 s` (`2.63x` faster than IQ), and total LLM cost to `$0.657` (`13.4%` cheaper than IQ).

## v1.4.1 (2026-12-22)

- Cut MCP response token usage by over `50%` by removing the duplicate `structuredContent` copy in `tools/call` and compacting `tools/list` (`4,297` -> `3,699` bytes) and `discover(query)` (`-74%` on live 4-model workspaces by capping `matches` to top `8`, `ontology_matches` to top `5` without raw UUID arrays, and truncating verbose descriptions).
- Enriched `ontology_resolve` bindings with human-readable `modelName`, `modelStatus`, and `defaultDateColumn` so AI agents resolve certified terms without an extra `discover` turn.
- Added exact `returned_rows_sum` on multi-row structured queries for strictly additive measures (skipping non-additive ratios) and compacted `dax` to a single line while omitting false boolean boilerplate (`blocked: false`, `deduped: false`).
- Added hard `mcp_tools_bytes` (`<= 3800`) and `discover_query_bytes` (`<= 4500`) payload budget bars to `./eval.sh` and `EVAL.md`, keeping the suite at `155 / 155` checks (`0` clippy warnings).
- Live 14-question Microsoft Fabric AI benchmark improvement vs `v1.3.0`: held `14 / 14` (`0` harmful errors) while cutting total wall time `-22.4%` (`148.4 s` -> `115.2 s`, `2.27x` faster than 2-tool IQ), median latency `-20.7%` (`9.74 s` -> `7.72 s`, `2.45x` faster), turns `-14%` (`57` -> `49`), and total LLM cost `-27.0%` (`$0.92` -> `$0.67`, `11.7%` cheaper than 2-tool IQ).

## v1.4.0 (2026-12-22)

- Added Terraform-style `plan <old> <new> [--fail-on-breaking] [--max-risk <0..100>]` CLI subcommand and `plan_ontology_change` library API: computes a deterministic risk score (`0` to `100`), risk level (`low`, `medium`, `high`, `critical`), cascading downstream `blast_radius` (`affected_models`, `affected_metrics`, `affected_synonyms`, `affected_links`), `safe_to_apply` gate, and a verifiable 64-hex `plan_sha256` receipt.
- Added optional `locked: true` governance protection on `models`, `concepts`, `metrics`, and `links` in `schemas/virtual-ontology.v1.schema.json` and `src/ontology.rs`: `draft_from_models` preserves locked items verbatim across live refreshes, `plan` flags locked edits or removals as `critical` violations, and GitOps `publish <file> <onelake://...>` refuses locked changes unless `--force-locked` is passed (attaching `plan_risk_score`, `plan_risk_level`, and `plan_sha256` to the publish receipt).
- Expanded automated release verification suite to `155 / 155` checks (`0` clippy warnings).

## v1.3.0 (2026-12-22)

- Added zero-config, ontology-governed automatic model routing when `model` is omitted in `query`, `query_batch`, and `explain` (across MCP, HTTP sidecar, and Rust library): resolves business terms and synonyms (`"opex"` -> `Finance_SM`) by preferring certified metric bindings, then certified models, then unique schema/catalog matches, and returns a transparent `routed_model_via` receipt.
- Refuses to guess silently on uncertified KPI conflicts (when two equal-governance models both define the same measure like `Net Revenue`), returning an actionable ambiguity error naming the competing models with `0` wasted Fabric HTTP calls until a steward certifies one canonical model or metric.
- Pre-resolves omitted `model` fields before same-grain DAX fusion in `query_batch`, so multiple model-less queries targeting the same certified model at the same grain fuse into 1 single Fabric HTTP call.
- Strictly enforces per-user OBO and workspace catalog isolation during auto-routing so callers are never routed to models outside their accessible workspaces, and updated MCP `explain` schema so `model` is optional.
- Expanded automated release verification suite to `150 / 150` checks (`0` clippy warnings).

## v1.2.0 (2026-12-21)

- Upgraded `cross_model_filter` in `query` to auto-resolve omitted `table`, `key_column`, `target_column`, and `parent_column` directly from verified `safe_treatas` Open Fabric Ontology links (preferring `certified` links, actively blocking `steward_only` unsafe joins with `0` wasted Fabric HTTP calls) or live shared keys, returning a transparent `bridged_via` receipt.
- Added GitOps `publish <file.json> <onelake://...>` CLI command (`publish_validated_ontology_file`): enforces `assert_metadata_only` + full `validate_ontology` checks BEFORE touching OneLake, then atomically publishes the reviewed snapshot with `If-Match` concurrency and audit logging.
- Added deterministic `validate <source>` and `diff <old> <new> [--fail-on-breaking]` CLI subcommands (plus library APIs `validate_ontology` and `diff_ontologies`) supporting local JSON files, shared OneLake `v1` stores, and HTTPS URLs for zero-config CI/PR gating.
- Enforced `assert_metadata_only` inside `load_ontology_file` so local ontology overlays block forbidden raw data fields (`rawDax`, `rows`, `cells`, `sampleValues`, `distinctValues`) identically to OneLake and HTTPS overlays.
- Expanded automated release verification suite to `145 / 145` checks (`0` clippy warnings).

## v1.1.0 (2026-12-21)

- Renamed repository, Rust crate, compiled binary, CLI, MCP `serverInfo`, HTTP `/health`, and JSON Schema `$id`s to **`open-fabric-ontology`** (`https://github.com/tenfingerseddy/open-fabric-ontology`) and standardized the Vector Spotlight schema tag to `open-fabric-ontology.spotlight.v1`.
- Added atomic sub-second OneLake ontology rollback (`rollback <onelake://...> [--to-version <ver>]` CLI + `POST /v1/ontology/rollback` HTTP sidecar): validates the target immutable snapshot before flipping `current.json` with `If-Match` concurrency and appends a `kind: "rollback"` audit event in `events/`.
- Added bounded `429/502/503/504` (honoring `Retry-After`) and transient connect/timeout retries (`onelake_send_with_retry`) across shared OneLake and HTTPS ontology reads.
- Added automated OSS privacy guardrail in `eval.sh` checking all tracked files and commit messages.
- Expanded automated release verification suite to `135 / 135` checks (`0` clippy warnings).

## v1.0.0 (2026-12-21)

- Added shared portable **OneLake & HTTPS Virtual Ontology** store (`src/onelake.rs`) so an entire organization shares one certified `Files/ontology/v1/` artifact natively inside Microsoft Fabric (with `current.json` pointer, immutable `snapshots/<version>/ontology.json` + `gaps.json`, and `events/<id>.json` audit log).
- Upgraded `--ontology` to accept `onelake://<Workspace>/<Lakehouse>.Lakehouse/Files/ontology/v1`, single OneLake JSON files, `https://...` Git raw URLs, or local files, with automatic `https://storage.azure.com/.default` Entra/SPN/OBO token acquisition and HTTP `If-None-Match` / `304 Not Modified` ETag hot-reload caching.
- Added `discover --publish-ontology onelake://...` and HTTP sidecar `POST /v1/ontology/publish`: preserves existing human-certified definitions from OneLake, blocks raw data keys (`rawDax`, `rows`, `cells`, `sampleValues`, `distinctValues`) via metadata-only guardrails, and writes atomically using ADLS Gen2 3-step staging (`PUT ?resource=file` -> `PATCH append` -> `PATCH flush` -> `PUT x-ms-rename-source` + `If-Match`/`If-None-Match: *`) with automatic temp cleanup on HTTP 412 race conflicts.
- Expanded automated release verification suite to `130 / 130` checks (`0` clippy warnings).

## v0.9.0 (2026-12-21)

- Percent-encoded Fabric REST `continuationToken` values (`+`, `/`, `=`, `&`) in pagination URLs so 100+ workspace/model tenants never fail Page 2+ with HTTP 400.
- Fixed asymmetric row key collisions in `normalize_dax_row`: when two tables in one query share a short column name (`Customer[Name]` + `Product[Name]`), BOTH keys now stay cleanly qualified while unique columns still shorten.
- Hardened live Fabric discovery for large enterprise tenants: bounded workspace/model fetch concurrency (`buffer_unordered(8)`), added `send_with_retry` (`429/502/503/504` + transient connect/timeout retry) on `get_refresh_generation` and all REST calls, and made `fetch_model_schema` gracefully discover pure-table models even when `INFO.VIEW.MEASURES()` returns restricted/empty.
- Isolated auto-drafted Virtual Ontology state and SQLite `ontology_fts` per OBO user (`scope_key`) when no shared `--ontology` file is configured, preventing cross-user metadata leakage across delegated HTTP/MCP callers (with automatic seamless upgrade of older on-disk cache schemas).
- Added automatic stale-cache eviction in `LocalCache`: `upsert_model` now evicts superseded `refresh_gen` rows from `dim_cache` and `query_cache`, and `discover(refresh=true)` prunes revoked or deleted models from `models_meta`, `catalog_fts`, and caches.
- Filtered noisy English stopwords (`what`, `is`, `the`, `by`, etc.) from SQLite FTS5 catalog and ontology search queries while preserving stopword-only fallback, improving search precision on natural-language questions.
- Expanded automated release verification suite to `122 / 122` checks (`0` clippy warnings).

## v0.8.0 (2026-12-20)

- Added MCP 2025/2026 tool `annotations` (`readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, and accurate `openWorldHint`) on all 7 tools so Claude Desktop, Cursor, and VS Code Copilot can auto-approve read-only lookups without prompt fatigue.
- Added stateless Streamable HTTP MCP transport (`POST /mcp` + `DELETE /mcp`) on the `--http` sidecar with `MCP-Protocol-Version` header echo, `202 Accepted` on notifications, and per-request OBO `Authorization: Bearer` RLS cache isolation for Microsoft Foundry, Copilot Studio, and remote HTTP MCP hosts.
- Added MCP `initialize` protocol version negotiation (`2025-06-18`, `2025-03-26`, `2024-11-05`) and typed `structuredContent` outputs alongside compact single-line `content[0].text` in `tools/call` (100% backward compatible).
- Surfaced model `refresh_gen` data-freshness receipts on both live and cached `query` responses so AI agents can cite data freshness without an extra call.
- Expanded automated release verification suite to `112 / 112` checks (`0` clippy warnings).

## v0.7.0 (2026-12-20)

- Upgraded same-grain DAX query fusion in `query_batch` to canonicalize quotes, casing, `group_by` order, and `filters` order so semantically identical batch queries fuse into 1 HTTP call, and added partial-failure isolation so one typo slot falls back cleanly without poisoning valid sibling queries.
- Fixed silent 0-row lowercase `key_column` bug in `cross_model_filter` by adding pre-flight schema validation and case canonicalization across `table`, `key_column`, `parent_column`, and source `filters` (`0` wasted Fabric HTTP calls + vector `Did you mean?` hints on typos).
- Added `POST /v1/spotlight` (exporting schema-valid `open-fabric-ontology.spotlight.v1` JSON) and per-request OBO `Authorization: Bearer` scoping across all `/v1/ontology/*` routes on the local `--http` sidecar.
- Added flexible JSON filter value coercion (`FilterSpec.values` now accepts JSON integers, floats, booleans, scalars, and the singular `"value"` alias) so AI agents never fail deserialization when filtering numeric years (`[2025]`) or booleans (`[true]`).
- Fixed DAX literal formatting for ISO `DateTime` timestamps returned by `peek` (`"2025-01-15T00:00:00"` -> `DATE(2025, 1, 15)`, non-midnight -> `DATE(...) + TIME(...)`) and Boolean columns (`TRUE()` / `FALSE()` instead of quoted text strings).
- Added native `not_contains` (`NOT(CONTAINSSTRING(...))`) and `ends_with` (`RIGHT(..., LEN(...))`) text filter operators, expanded non-additive DAX guards to cover statistical/ranking functions (`STDEV`, `VAR.S`, `VAR.P`, `VARX`, `RANKX`, `GEOMEAN`), and canonicalized lowercase `sort_by` measures in `build_structured_dax`.
- Eliminated false-positive `detect_kpi_conflicts` alerts when Power BI masks `Measure.Expression` as empty for read-only REST users.
- Expanded automated release verification suite to `106 / 106` checks (`0` clippy warnings).

## v0.6.0 (2026-12-19)

- Added cached in-memory pre-compiled `CompiledSpotlight` vector engine (keyed per user, model refresh generation, and Virtual Ontology fingerprint) eliminating re-tokenization and base64 decode overhead on repeated `discover(query)` calls (`< 1 ms` warm lookup; `50`-model / `1,500`-field scan in `<= 3 ms`).
- Added model-level `spotlight_score` relevance ranking in `discover(query)` so the most relevant model surfaces at `models[0]` within its governance tier (`certified` > `promoted` > `working` > `deprecated`).
- Added pure-Rust vector `Did you mean?` typo suggestions (`vector::suggest_similar`) across pre-flight measure, column, table, and model validation errors in `query`, `explain`, and `peek` (`0` wasted Fabric HTTP calls), capping wide available-item dumps at 25 entries.
- Added pure-Rust quantized **Hybrid FTS5 + Vector Spotlight** engine (`src/vector.rs`, `fnv1a-word2-tri1-int8`, 256 dims, zero model weights, `< 1 ms` lookup): prunes wide schemas during `discover(query)` (`-66%` to `-82%` prompt tokens while preserving a Date axis), recovers typos/morph variants (`"utilis"` -> `Utilization %`), auto-heals filter typos (`"montain"` -> `"Mountain"`, `"regin-a"` -> `"Region-A"`) inside user-scoped RLS `dim_cache`, and exports compact Vector Spotlight JSON via `export --format spotlight --model <NAME>`.
- Added compact `columns_by_table` (skipping hidden and internal `RowNumber-*` columns) and optional `model` filtering to `discover` (MCP + HTTP `/v1/discover`) so AI agents see real table/column names on Turn 1 without extra `INFO.VIEW.COLUMNS()` round-trips.
- Stripped empty JSON boilerplate keys (`matches`, `ontology_matches`, `warnings`, `resolved_filters`, `resolved_measures`, `bridged_from`) from clean `discover` and `query` responses to reduce LLM context tokens.
- Added reusable live Microsoft Fabric speed & fidelity benchmark harness (`bench/live_bench.py` + `bench/README.md`) to compare serial Power BI REST calls against `fabric-semantic-router` (cold & warm) on any live workspace.
- Upgraded `explain` auto-dimension selection to prioritize diverse executive dimensions across distinct tables (`Region`, `Category`, `Segment`, `Channel`) over high-cardinality `*Name` columns, and to exclude `Date`/`Time` columns during period-over-period (`compare_filters`) variance attribution.
- Switched MCP `tools/call` output to compact single-line JSON and trimmed verbose schema descriptions + empty fields in `discover` to cut LLM token overhead.
- Made `resolve_model` governance-aware under `--ontology`: partial model name matches now route to the highest-trust model (`certified` > `promoted` > `working` > `deprecated`) instead of alphabetical order, and querying a `deprecated` model attaches a clear warning.
- Added pre-flight `sort_by` projection validation in `build_structured_dax` (`0` wasted Fabric HTTP calls when `sort_by` references an unprojected measure or column) and cleaned up plain-English statements for zero-value ops (`is_blank`, `is_not_blank`).
- Expanded automated release verification suite to `94 / 94` checks (`0` clippy warnings).

## v0.5.0 (2026-12-19)

- Fixed silent `explain` `decompose_by` bugs: added pre-flight validation and case canonicalization across `measure`, `decompose_by`, `filters`, and `compare_filters` (`0` wasted Fabric HTTP calls on typos, real measure/column suggestions, and lowercase `decompose_by` returns exact member names instead of `null`).
- Added native `is_blank` (`ISBLANK`) and `is_not_blank` (`NOT(ISBLANK)`) filter operators in `query`, `explain`, and `cross_model_filter` (verified live on Microsoft Fabric).
- Added pre-flight measure and column validation plus case canonicalization inside `query` and `query_batch` fusion (`0` wasted Fabric HTTP calls on typos, exact suggestions, lowercase filters hit `dim_cache` fuzzy resolution, and mixed-case same-grain batches fuse cleanly).
- Upgraded `peek` with pre-flight table/column validation and case canonicalization (`0` wasted Fabric HTTP calls on typos, returning real available column/table suggestions).
- Added server-side `CONTAINSSTRING` pushdown in `peek` when searching uncached or high-cardinality (truncated) columns so agents find values past the alphabetical `TOPN` cutoff without polluting `dim_cache`.
- Expanded automated release verification suite to `72 / 72` checks (`0` clippy warnings).

## v0.4.0 (2026-12-18)

- Upgraded `explain` blank-cell diagnosis to run parallel leave-one-out filter probes (unfiltered baseline + drop-each-filter concurrently) so agents get the exact `culprit_filters` and restored value instead of a generic hint.
- Added `semi_additive_time` enforcement across `explain` (blocking time-axis driver shares while allowing entity breakdowns and excluding time columns from auto-candidates) and `query` (warning when grouping a `semi_additive_time` measure across a time column).
- Fixed silent empty-join bug in `cross_model_filter`: when the source model returns 0 matching keys (or a leaf node has 0 descendants), `query` now returns 0 rows immediately instead of dropping the empty filter and returning unfiltered totals.
- Unified `cross_model_filter` source filters onto shared `build_filter_expr` so cross-model joins support all 9 filter operators (`is`, `is_not`, `from`, `after`, `up_to`, `before`, `between`, `contains`, `starts_with`) and type-aware date/numeric DAX literals.
- Fixed multi-group `query_batch` fusion `fused_calls_saved` accounting and ensured fused slots preserve resolved Virtual Ontology metric synonyms during row projection.
- Added Fabric REST pagination (`continuationUri` and `continuationToken`) in `list_workspaces` and `list_semantic_models` so large tenants with 100+ workspaces or models never truncate silently.
- Added bounded `429`/`502`/`503`/`504` retry with `Retry-After` backoff across Fabric workspace/model discovery and Power BI `executeQueries` so capacity throttling does not break concurrent bursts.
- Added clean Power BI `pbi.error` detail extraction so DAX errors return concise, actionable text instead of raw nested JSON envelopes.
- Hardened `validate_readonly_dax` to block whitespace-padded `SUM( [Ratio] )` and `SUMX(..., [Ratio])` on non-additive measures, and fixed `detect_kpi_conflicts` to preserve each conflicting measure's exact original name.
- Added native text filter operators `contains` (`CONTAINSSTRING`) and `starts_with` (`LEFT(..., LEN(...))`) in `query` and `explain`, with strict operator validation so filter typos fail cleanly instead of silently running `TREATAS`.
- Added unambiguous certified Virtual Ontology metric synonym auto-resolution inside `query` (with `resolved_measures` receipts) and `explain`.
- Expanded automated release verification suite to `60 / 60` checks (`0` clippy warnings).

## v0.3.0 (2026-12-17)

- Published MIT JSON Schemas (`schemas/virtual-ontology.v1.schema.json` with 4 collections: `models`, `concepts`, `metrics`, `links`, plus companion `schemas/gaps.v1.schema.json`).
- Added `discover --draft-ontology <dir>` to auto-draft schema-valid Virtual Ontology + Gap Queue files from live Fabric models while preserving human-`certified` edits and detecting `stale_binding` DAX drift.
- Added `--ontology <path>` hot-reloading overlay loader backed by local SQLite FTS5 (`< 2 ms` search), certified model ranking priority, and non-additive safety overrides in `query` and `explain`.
- Added shifted-value dense-key coincidence guard (`verify_link_overlap`) to block accidental integer surrogate key links (`1..500`), plus dual-axis additivity classification (`additive`, `semi_additive_time`, `non_additive`).
- Added 3 read-only MCP ontology tools (`ontology_search`, `ontology_resolve`, `ontology_lineage`), stateless Apache Ossie YAML export (`export --format ossie`), and optional local HTTP JSON sidecar mode (`--http 127.0.0.1:8787`) supporting optional per-request delegated OBO `Authorization: Bearer` tokens with strict per-user RLS cache isolation.
- Added type-aware DAX literals (`DATE(Y, M, D)` for ISO dates, bare numeric literals for integer/decimal columns) and range filter operators (`from`, `after`, `up_to`, `before`, `between`) in `query` and `explain`.
- Added automatic fuzzy filter value resolution (`"north"` -> `"North"`, `"contoso"` -> `"Contoso Energy"`) against user-scoped cached dimensions with transparent `resolved_filters` receipts.
- Added single-shot parallel period-over-period variance attribution (`compare_filters`) inside `explain`, returning `current_value`, `previous_value`, `delta`, `delta_pct`, and ranked variance drivers with `contribution_to_change_pct`.
- Added mathematical sum-of-parts additivity check inside `explain` so opaque non-additive measures are caught even when Fabric masks `Expression` as `null` for read-only REST users.
- Expanded automated verification suite to `44 / 44` checks (executed in `--release` mode) with zero `cargo clippy -- -D warnings`.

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
