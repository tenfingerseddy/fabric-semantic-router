# Open Fabric Ontology

An open, portable OneLake ontology format and single compiled Rust binary (`open-fabric-ontology`) that connects AI agents (Claude, Copilot, ChatGPT, Cursor, Foundry) **live** across all your Microsoft Fabric and Power BI Semantic Models, with zero local files, zero preview toggles, and zero Fabric Ontology item.

Built for **business users and AI analysts** who need fast, deep data insights across many live Semantic Models, not a 50-tool developer workbench.

## Why this beats Microsoft Fabric Ontology

Microsoft Fabric Ontology is also TMDL under the hood, yet it forces you to copy Semantic Models into a second preview item that breaks real Power BI features and limits AI agents.

| What matters | Microsoft Fabric Ontology (Preview) | open-fabric-ontology (Rust) |
|---|---|---|
| **Setup** | Preview tenant toggle, F8+ capacity, generate ontology, manually merge models, refresh on changes | **1 binary + 1 work-account sign-in (0 Azure app registration, 0 local files)** |
| **Source of truth** | Second TMDL copy that drifts and strips Calc Groups, RLS, Field Parameters, and M transforms | **Queries your live Semantic Models directly on VertiPaq** |
| **AI agent depth** | 2 rigid tools, 200-row cap, breaks Data and Operations Agents on Semantic Models | **7 read-only tools (4 live data + 3 Virtual Ontology) for deep multi-step analysis** |
| **Decimal precision & RLS** | Fabric Graph returns `null` for `Decimal`; no Service Principal MCP auth | **Exact `Decimal` + native VertiPaq RLS + Service Principal & work-account auth** |
| **Speed** | Serial REST hops (~0.9 s wire overhead each) | **Warm HTTP/2 parallel batching, `< 2 ms` local SQLite FTS5 catalog, `< 1 ms` refresh-keyed cache** |
| **Safety** | Passive hand-written text notes | **Auto-blocks bad ratio `SUM`s from live DAX, warns on disconnected joins and cross-model KPI conflicts** |

## 7 Read-Only MCP Tools

### Live Data Tools

1. **`discover`:** Searches all live workspaces and models via a local user-scoped `SQLite FTS5` + cached pre-compiled quantized `Vector Spotlight` (`fnv1a-word2-tri1-int8`, 256-dim) hybrid index (`< 2 ms`, scaling to 50+ models in milliseconds). Automatically prunes wide schemas to top matching measures and columns (`-66%` to `-82%` prompt tokens), ranks the best-matching model first by `spotlight_score` within its governance tier, recovers typos/morph variants, auto-links shared keys (`CustomerId`, `AssetId`), detects parent chains, marks non-additive ratios from DAX, and flags when two models define the same KPI differently.
2. **`peek`:** Validates table/column names pre-flight with vector `Did you mean?` suggestions (zero wasted round-trips on typos), checks real distinct column values, date ranges, and nulls (cached per user and model refresh), and pushes `CONTAINSSTRING` straight to VertiPaq on high-cardinality columns so searches find matches past the sample cutoff.
3. **`query`:** Runs 1 or up to 12 queries in parallel across multiple live models over warm HTTP/2. Accepts structured slices (`measures`, `group_by`, `filters` supporting 13 operators with ISO dates/timestamps, Boolean `TRUE()`/`FALSE()`, numeric literals, flexible JSON coercion, pre-flight measure/column validation, case canonicalization, fuzzy value resolution from cached dimensions, and certified Virtual Ontology metric synonym resolution), cross-model key/chain joins (`cross_model_filter` auto-bridged via verified `safe_treatas` ontology links and pushed via `TREATAS`), OR full read-only `EVALUATE` DAX. Omit `model` on structured queries to auto-route via the Virtual Ontology or live catalog (preferring certified KPIs and models, refusing to guess on uncertified conflicts, and respecting per-user access). Automatically fuses same-grain queries on one model into a single HTTP call, blocks illegal ratio `SUM`/`SUMX`, checks active joins, dedupes in-flight calls, and caches per user+refresh.
4. **`explain`:** Single-shot parallel top-drivers breakdown, period-over-period variance attribution (`compare_filters`), non-additive and `semi_additive_time` guards (by DAX, name, sum-of-parts math, or ontology override), and parallel leave-one-out "why is this blank?" diagnosis that pinpoints the exact culprit filter. Omit `model` to auto-route straight to the owning or certified Semantic Model.

### Open Virtual Ontology Tools

5. **`ontology_search`:** Searches the open Virtual Ontology (`models`, `concepts`, `metrics`, `links`) and business synonyms in `< 2 ms` via local SQLite FTS5.
6. **`ontology_resolve`:** Resolves a business term or synonym to its canonical metric or concept, preferring `certified` items and flagging `conflicted` terms as ambiguous.
7. **`ontology_lineage`:** Returns full provenance, model bindings, DAX/schema hashes, additivity safety, and verified cross-model links for any metric or concept.

## Shared Portable OneLake Ontology, HTTP MCP, and Apache Ossie Export

Publish one shared, portable Virtual Ontology (`schemas/virtual-ontology.v1.schema.json`) straight into a Microsoft Fabric Lakehouse (`Files/ontology/v1/`) so every user and AI tool reads the same certified truth via Entra ID and `ETag` 304 caching (or draft locally):

```bash
# Publish once to shared OneLake (preserves human-certified edits, atomic ADLS Gen2 3-step write):
./target/release/open-fabric-ontology discover --publish-ontology "onelake://My Workspace/Corp.Lakehouse/Files/ontology/v1"

# Instant atomic rollback to previous (or named) immutable OneLake snapshot:
./target/release/open-fabric-ontology rollback "onelake://My Workspace/Corp.Lakehouse/Files/ontology/v1"

# Validate, plan (blast radius + risk score + locked IDs), and publish a Git-reviewed ontology into shared OneLake (GitOps CI):
./target/release/open-fabric-ontology validate ./pr-ontology.v1.json
./target/release/open-fabric-ontology plan "onelake://My Workspace/Corp.Lakehouse/Files/ontology/v1" ./pr-ontology.v1.json --fail-on-breaking --max-risk 50
./target/release/open-fabric-ontology publish ./pr-ontology.v1.json "onelake://My Workspace/Corp.Lakehouse/Files/ontology/v1"

# Every user/agent reads the exact same shared OneLake ontology (or an https:// Git raw URL or local file):
./target/release/open-fabric-ontology --ontology "onelake://My Workspace/Corp.Lakehouse/Files/ontology/v1" discover revenue

# Export stateless Apache Ossie YAML or quantized Vector Spotlight JSON:
./target/release/open-fabric-ontology --ontology "onelake://My Workspace/Corp.Lakehouse/Files/ontology/v1" export --format ossie > ontology.ossie.yaml
./target/release/open-fabric-ontology export --format spotlight --model "Sales" > sales.spotlight.json
```

Run as a standard stateless Streamable HTTP MCP server (`POST /mcp`) plus REST JSON sidecar (`/health`, `/v1/discover`, `/v1/peek`, `/v1/query`, `/v1/explain`, `/v1/spotlight`, `/v1/ontology/*`) for external apps, Foundry, Copilot Studio, and agents (optionally forwarding per-user `Authorization: Bearer <token>` OBO tokens with strict per-user RLS cache isolation):

```bash
./target/release/open-fabric-ontology --ontology "onelake://My Workspace/Corp.Lakehouse/Files/ontology/v1" --http 127.0.0.1:8787
```

## Quickstart

Download a prebuilt binary from [GitHub Releases](https://github.com/tenfingerseddy/open-fabric-ontology/releases) (Linux x86_64, macOS Apple Silicon, and Windows `.exe`), or build from source:

```bash
git clone https://github.com/tenfingerseddy/open-fabric-ontology.git
cd open-fabric-ontology
cargo build --release
```

Sign in once with your Microsoft work account (or use an existing `az login` session, or set `FABRIC_CLIENT_ID` + `FABRIC_CLIENT_SECRET` + `FABRIC_TENANT_ID` for a Service Principal):

```bash
./target/release/open-fabric-ontology login
./target/release/open-fabric-ontology discover
```

## Connect to Claude, Cursor, or VS Code (MCP)

```json
{
  "mcpServers": {
    "open-fabric-ontology": {
      "command": "/path/to/open-fabric-ontology"
    }
  }
}
```

Pass `["--workspace", "Finance Prod"]` in `args` to scope to one workspace.

## Run the Automated Verification Suite

```bash
# Offline 155-check HTTP/2 mock suite + cold-boot & cache speed bars:
./eval.sh

# Live Microsoft Fabric speed & fidelity benchmark on your own workspace:
python3 bench/live_bench.py --workspace "Your Workspace"

# Include live Microsoft Fabric verification:
FABRIC_LIVE_TEST=1 ./eval.sh
```

## Licence

MIT License. Copyright (c) 2026 Kane Snyder.
