# Fabric Semantic Router

A single compiled Rust binary that connects AI agents (Claude, Copilot, ChatGPT, Cursor) **live** across all your Microsoft Fabric and Power BI Semantic Models, with zero local files, zero config, and zero Fabric Ontology item.

Built for **business users and AI analysts** who need fast, deep data insights across many live Semantic Models, not a 50-tool developer workbench.

## Why this beats Microsoft Fabric Ontology

Microsoft Fabric Ontology is also TMDL under the hood, yet it forces you to copy Semantic Models into a second preview item that breaks real Power BI features and limits AI agents.

| What matters | Microsoft Fabric Ontology (Preview) | fabric-semantic-router (Rust) |
|---|---|---|
| **Setup** | Preview tenant toggle, F8+ capacity, generate ontology, manually merge models, refresh on changes | **1 binary + 1 work-account sign-in (0 Azure app registration, 0 local files)** |
| **Source of truth** | Second TMDL copy that drifts and strips Calc Groups, RLS, Field Parameters, and M transforms | **Queries your live Semantic Models directly on VertiPaq** |
| **AI agent depth** | 2 rigid tools, 200-row cap, breaks Data and Operations Agents on Semantic Models | **4 read-only tools (`discover`, `peek`, `query`, `explain`) for deep multi-step analysis** |
| **Decimal precision & RLS** | Fabric Graph returns `null` for `Decimal`; no Service Principal MCP auth | **Exact `Decimal` + native VertiPaq RLS + Service Principal & work-account auth** |
| **Speed** | Serial REST hops (~0.9 s wire overhead each) | **Warm HTTP/2 parallel batching, `< 2 ms` local SQLite FTS5 catalog, `< 1 ms` refresh-keyed cache** |
| **Safety** | Passive hand-written text notes | **Auto-blocks bad ratio `SUM`s from live DAX, warns on disconnected joins and cross-model KPI conflicts** |

## 4 Read-Only MCP Tools

1. **`discover`:** Searches all live workspaces and models via a local user-scoped `SQLite FTS5` index (`< 2 ms`). Auto-links shared keys (`CustomerId`, `AssetId`), detects parent chains, marks non-additive ratios from DAX, and flags when two models define the same KPI differently.
2. **`peek`:** Checks real distinct column values, date ranges, and nulls (cached per user and model refresh) so agents never guess filter spellings.
3. **`query`:** Runs 1 or up to 12 queries in parallel across multiple live models over warm HTTP/2. Accepts structured slices (`measures`, `group_by`, `filters` supporting `is`, `is_not`, `from`, `after`, `up_to`, `before`, `between` with ISO dates and numeric types, plus automatic fuzzy value resolution from cached dimensions), cross-model key/chain joins (`cross_model_filter` pushed via `TREATAS`), OR full read-only `EVALUATE` DAX. Automatically fuses same-grain queries on one model into a single HTTP call, blocks illegal ratio `SUM`s, checks active joins, dedupes in-flight calls, and caches per user+refresh.
4. **`explain`:** Single-shot parallel top-drivers breakdown, period-over-period variance attribution (`compare_filters`), non-additive guard (by DAX, name, or sum-of-parts math), and plain-English "why is this blank?" diagnosis.

## Quickstart

Download a prebuilt binary from [GitHub Releases](https://github.com/tenfingerseddy/fabric-semantic-router/releases) (Linux x86_64, macOS Apple Silicon, and Windows `.exe`), or build from source:

```bash
git clone https://github.com/tenfingerseddy/fabric-semantic-router.git
cd fabric-semantic-router
cargo build --release
```

Sign in once with your Microsoft work account (or use an existing `az login` session, or set `FABRIC_CLIENT_ID` + `FABRIC_CLIENT_SECRET` + `FABRIC_TENANT_ID` for a Service Principal):

```bash
./target/release/fabric-semantic-router login
./target/release/fabric-semantic-router discover
```

## Connect to Claude, Cursor, or VS Code (MCP)

```json
{
  "mcpServers": {
    "fabric-semantic-router": {
      "command": "/path/to/fabric-semantic-router"
    }
  }
}
```

Pass `["--workspace", "Finance Prod"]` in `args` to scope to one workspace.

## Run the Automated Verification Suite

```bash
# Offline 24-check HTTP/2 mock suite + cold-boot & cache speed bars:
./eval.sh

# Include live Microsoft Fabric verification:
FABRIC_LIVE_TEST=1 ./eval.sh
```

## Licence

MIT License. Copyright (c) 2026 Kane Snyder.
