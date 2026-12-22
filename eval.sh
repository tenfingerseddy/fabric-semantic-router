#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

# 1. Plain-English doc hygiene & OSS privacy guardrail (PLAN <= 80 lines, zero em/en dashes, zero internal names)
python3 - <<'PY'
from pathlib import Path
import re, subprocess, sys

errors = []
plan = Path("PLAN.md").read_text(encoding="utf-8")
if len(plan.splitlines()) > 80:
    errors.append(f"PLAN.md too long ({len(plan.splitlines())} lines; keep <= 80)")
for name in ("PLAN.md", "EVAL.md", "README.md"):
    p = Path(name)
    if not p.exists():
        errors.append(f"missing {name}")
        continue
    text = p.read_text(encoding="utf-8")
    if "\u2014" in text or "\u2013" in text:
        errors.append(f"{name} contains em/en dash")

banned = re.compile(r"\b(graphicus|nexwave|omarchy|northstar|ftl64|rayfin|herdr|head-mvp|t67m|g476)\b|corr-\d+", re.IGNORECASE)
tracked = subprocess.check_output(["git", "ls-files"], text=True).splitlines()
for f in tracked:
    if f == "eval.sh":
        continue
    p = Path(f)
    if not p.exists() or p.suffix in {".png", ".jpg", ".ico", ".wasm"}:
        continue
    try:
        txt = p.read_text(encoding="utf-8")
    except Exception:
        continue
    m = banned.search(txt)
    if m:
        errors.append(f"tracked file {f} contains internal term '{m.group(0)}'")

head_msg = subprocess.check_output(["git", "log", "-1", "--pretty=%B"], text=True)
m = banned.search(head_msg)
if m:
    errors.append(f"HEAD commit message contains internal term '{m.group(0)}'")

if errors:
    for e in errors:
        print(f"eval-doc-error: {e}", file=sys.stderr)
    sys.exit(1)
PY

# 2. Build optimized release binary and run full release HTTP/2 mock suite
cargo build --release --quiet
TEST_OUT="$(cargo test --release --test router_suite -- --nocapture 2>&1)" || { echo "$TEST_OUT" >&2; exit 1; }
echo "$TEST_OUT" | tail -n 10

METRICS_LINE="$(echo "$TEST_OUT" | grep '^SUITE_METRICS=' | tail -n 1 | sed 's/^SUITE_METRICS=//')"
if [[ -z "$METRICS_LINE" ]]; then
  echo "eval: missing SUITE_METRICS output from router_suite" >&2
  exit 1
fi

# 3. Measure real compiled binary cold start (--version) and binary size, enforce all EVAL.md pass bars
python3 - "$ROOT/target/release/open-fabric-ontology" "$METRICS_LINE" <<'PY'
import json, os, subprocess, sys, time

bin_path, raw = sys.argv[1], sys.argv[2]
m = json.loads(raw)

# Measure median of 5 real process cold starts
boots = []
for _ in range(5):
    t0 = time.perf_counter()
    subprocess.run([bin_path, "--version"], check=True, stdout=subprocess.DEVNULL)
    boots.append((time.perf_counter() - t0) * 1000.0)
boots.sort()
boot_ms = round(boots[len(boots) // 2], 2)
size_mb = round(os.path.getsize(bin_path) / (1024 * 1024), 2)

summary = {
    "status": "ok",
    "metrics": {
        "suite_passed": m["suite_passed"],
        "suite_total": m["suite_total"],
        "suite_pass_rate": round(m["suite_passed"] / m["suite_total"], 4),
        "binary_boot_ms": boot_ms,
        "binary_size_mb": size_mb,
        "discover_p50_ms": m["discover_p50_ms"],
        "cache_hit_ms": m["cache_hit_ms"],
        "batch_speedup_x": m["batch_speedup_x"],
        "mcp_tools_bytes": m["mcp_tools_bytes"],
        "discover_query_bytes": m["discover_query_bytes"],
        "rls_cache_leaks": m["rls_cache_leaks"],
        "harmful_errors": m["harmful_errors"],
    },
}
print(json.dumps(summary, indent=2))

fails = []
if summary["metrics"]["suite_pass_rate"] < 1.0:
    fails.append("suite_pass_rate < 1.0")
if boot_ms > 25.0:
    fails.append(f"binary_boot_ms {boot_ms} > 25.0")
if m["discover_p50_ms"] > 5.0:
    fails.append(f"discover_p50_ms {m['discover_p50_ms']} > 5.0")
if m["cache_hit_ms"] > 2.0:
    fails.append(f"cache_hit_ms {m['cache_hit_ms']} > 2.0")
if m["batch_speedup_x"] < 3.0:
    fails.append(f"batch_speedup_x {m['batch_speedup_x']} < 3.0")
if m["mcp_tools_bytes"] > 3800:
    fails.append(f"mcp_tools_bytes {m['mcp_tools_bytes']} > 3800")
if m["discover_query_bytes"] > 4500:
    fails.append(f"discover_query_bytes {m['discover_query_bytes']} > 4500")
if m["rls_cache_leaks"] != 0 or m["harmful_errors"] != 0:
    fails.append("safety regression")
if fails:
    print("EVAL BAR FAILURES:", fails, file=sys.stderr)
    sys.exit(1)
PY

# 4. Optional live Microsoft Fabric verification (when FABRIC_LIVE_TEST=1)
if [[ "${FABRIC_LIVE_TEST:-0}" == "1" ]]; then
  echo "== Live Fabric Verification =="
  "$ROOT/target/release/open-fabric-ontology" discover --refresh ${FABRIC_WORKSPACE:+--workspace "$FABRIC_WORKSPACE"} >/dev/null
  "$ROOT/target/release/open-fabric-ontology" discover ${FABRIC_WORKSPACE:+--workspace "$FABRIC_WORKSPACE"} | head -n 30
fi
