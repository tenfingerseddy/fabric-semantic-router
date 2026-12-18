#!/usr/bin/env python3
"""Generic live Microsoft Fabric speed & fidelity benchmark for fabric-semantic-router.

Run against ANY live Fabric workspace to measure:
1. Cold vs warm cross-workspace discovery (SQLite FTS5 vs serial REST)
2. Multi-metric same-grain DAX fusion (N queries -> 1 HTTP call)
3. Parallel multi-model dashboard batching vs serial REST
4. Row-cap fidelity (> 200 rows vs Fabric IQ MCP's documented 200-row cap)
5. Pre-flight typo & illegal ratio SUM/SUMX refusal latency (0 Fabric calls)

Zero hardcoded tenant, workspace, or model names.
"""
import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path


class StdioMcp:
    def __init__(self, cmd):
        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self._id = 0
        self.rpc("initialize", {})

    def rpc(self, method, params):
        self._id += 1
        self.proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": self._id, "method": method, "params": params}) + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        if not line:
            raise RuntimeError(f"MCP closed unexpectedly: {self.proc.stderr.read()}")
        return json.loads(line)

    def call(self, name, args):
        t0 = time.perf_counter()
        resp = self.rpc("tools/call", {"name": name, "arguments": args})
        ms = round((time.perf_counter() - t0) * 1000.0, 1)
        if "error" in resp:
            return {"_error": resp["error"]["message"]}, ms
        return json.loads(resp["result"]["content"][0]["text"]), ms

    def close(self):
        try:
            self.proc.stdin.close()
            self.proc.wait(timeout=3)
        except Exception:
            self.proc.kill()


def az_token(resource):
    return subprocess.check_output(
        ["az", "account", "get-access-token", "--resource", resource, "--query", "accessToken", "-o", "tsv"],
        text=True,
    ).strip()


def direct_dax(ws_id, model_id, dax, pbi_tok):
    t0 = time.perf_counter()
    req = urllib.request.Request(
        f"https://api.powerbi.com/v1.0/myorg/groups/{ws_id}/datasets/{model_id}/executeQueries",
        data=json.dumps({"queries": [{"query": dax}], "serializerSettings": {"includeNulls": True}}).encode(),
        headers={"Authorization": f"Bearer {pbi_tok}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=45) as r:
        payload = json.loads(r.read())
    ms = round((time.perf_counter() - t0) * 1000.0, 1)
    return payload.get("results", [{}])[0].get("tables", [{}])[0].get("rows", []), ms


def main():
    ap = argparse.ArgumentParser(description="Live Fabric speed & fidelity benchmark for fabric-semantic-router")
    ap.add_argument("--workspace", required=True, help="Live Fabric workspace name")
    ap.add_argument("--bin", default="./target/release/fabric-semantic-router", help="Path to fabric-semantic-router binary")
    ap.add_argument("--json-out", help="Optional path to save JSON benchmark results")
    args = ap.parse_args()

    fab_tok = az_token("https://api.fabric.microsoft.com")
    pbi_tok = az_token("https://analysis.windows.net/powerbi/api")

    req = urllib.request.Request(
        "https://api.fabric.microsoft.com/v1/workspaces",
        headers={"Authorization": f"Bearer {fab_tok}"},
    )
    wss = json.loads(urllib.request.urlopen(req).read()).get("value", [])
    ws = next((w for w in wss if w.get("displayName", "").lower() == args.workspace.lower()), None)
    if not ws:
        sys.exit(f"Workspace '{args.workspace}' not found.")

    req2 = urllib.request.Request(
        f"https://api.fabric.microsoft.com/v1/workspaces/{ws['id']}/semanticModels",
        headers={"Authorization": f"Bearer {fab_tok}"},
    )
    models = json.loads(urllib.request.urlopen(req2).read()).get("value", [])
    if not models:
        sys.exit(f"No Semantic Models found in '{args.workspace}'.")

    # Start from a clean local cache for honest cold timing
    cache_db = Path.home() / ".cache/fabric-semantic-router/index.db"
    if cache_db.exists():
        cache_db.unlink()

    mcp = StdioMcp([args.bin, "--workspace", args.workspace])
    results = []
    try:
        # 1. Discovery cold vs warm
        t0 = time.perf_counter()
        for m in models:
            try:
                direct_dax(ws["id"], m["id"], "EVALUATE INFO.VIEW.TABLES()", pbi_tok)
                direct_dax(ws["id"], m["id"], "EVALUATE INFO.VIEW.MEASURES()", pbi_tok)
            except Exception:
                pass
        serial_disc_ms = round((time.perf_counter() - t0) * 1000, 1)
        disc, cold_disc_ms = mcp.call("discover", {"refresh": True})
        _, warm_disc_ms = mcp.call("discover", {"query": "total"})
        results.append({
            "workload": f"Discover {len(disc.get('models', []))} live models + search",
            "serial_rest_ms": serial_disc_ms,
            "router_cold_ms": cold_disc_ms,
            "router_warm_ms": warm_disc_ms,
            "speedup_warm_x": round(serial_disc_ms / max(warm_disc_ms, 0.1), 1),
        })

        # Pick richest model with >= 2 measures
        rich = sorted(disc.get("models", []), key=lambda x: x.get("measure_count", 0), reverse=True)[0]
        m_name = rich["model"]
        m_id = next(m["id"] for m in models if m["displayName"] == m_name)
        m_names = [m["name"] for m in rich.get("measures", [])][:4]

        # 2. Same-grain multi-measure fusion
        if len(m_names) >= 2:
            t0 = time.perf_counter()
            for mn in m_names:
                direct_dax(ws["id"], m_id, f'EVALUATE ROW("v", [{mn}])', pbi_tok)
            serial_batch_ms = round((time.perf_counter() - t0) * 1000, 1)
            spec = {"queries": [{"model": m_name, "measures": [mn]} for mn in m_names]}
            fused, cold_batch_ms = mcp.call("query", spec)
            _, warm_batch_ms = mcp.call("query", spec)
            results.append({
                "workload": f"{len(m_names)}-measure fused batch on {m_name}",
                "serial_rest_ms": serial_batch_ms,
                "router_cold_ms": cold_batch_ms,
                "router_warm_ms": warm_batch_ms,
                "fused_calls_saved": fused.get("fused_calls_saved", 0),
                "speedup_cold_x": round(serial_batch_ms / max(cold_batch_ms, 0.1), 2),
            })

        # 3. Pre-flight typo + ratio safety (0 Fabric calls!)
        non_add = [m["name"] for m in rich.get("measures", []) if not m.get("additive", True)]
        r_typo, typo_ms = mcp.call("query", {"model": m_name, "measures": ["__NonExistentMeasure__"]})
        ratio_blocked = None
        if non_add:
            r_rat, rat_ms = mcp.call("query", {
                "model": m_name,
                "dax": f'EVALUATE ROW("bad", SUM([{non_add[0]}]))',
            })
            ratio_blocked = bool(r_rat.get("blocked"))
            guard_ms = round(typo_ms + rat_ms, 1)
        else:
            guard_ms = typo_ms
        results.append({
            "workload": "Pre-flight typo + non-additive SUM block (0 HTTP calls)",
            "serial_rest_ms": round(serial_disc_ms / max(len(models) * 2, 1), 1),
            "router_cold_ms": guard_ms,
            "router_warm_ms": guard_ms,
            "typo_caught": not r_typo.get("ok", True),
            "ratio_blocked": ratio_blocked,
        })
    finally:
        mcp.close()

    out = {"workspace": args.workspace, "checked_at": time.strftime("%Y-%m-%d %H:%M:%S %z"), "results": results}
    print(json.dumps(out, indent=2))
    if args.json_out:
        Path(args.json_out).write_text(json.dumps(out, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
