//! Safe DAX generation, non-additive ratio detection, relationship reachability BFS,
//! cross-model shared-key discovery, and KPI formula conflict radar.

use crate::fabric::ModelSchema;
use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FilterSpec {
    pub column: String, // e.g. "Asset[Region]" or "'Asset'[Region]"
    #[serde(default)]
    pub values: Vec<String>,
    #[serde(default = "default_op")]
    pub op: String, // is | is_not
}

fn default_op() -> String {
    "is".to_string()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct KpiConflict {
    pub measure_name: String,
    pub definitions: Vec<KpiDefinition>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct KpiDefinition {
    pub model: String,
    pub workspace: String,
    pub expression: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ParentChain {
    pub model: String,
    pub table: String,
    pub key_column: String,
    pub parent_column: String,
}

/// Auto-detect non-additive measures from live DAX, formatString, and measure name cues
/// (still protects read-only users when Fabric masks `Expression` as null over REST).
pub fn is_non_additive(name: &str, expression: &str, format_string: &str) -> bool {
    if format_string.contains('%') || name.contains('%') {
        return true;
    }
    let nl = name.to_lowercase();
    for cue in ["average ", "avg ", " ratio", " rate", " per ", "margin", "median", "distinct "] {
        if nl.contains(cue) || nl.starts_with(cue.trim()) && (nl.contains("average") || nl.contains("avg ")) {
            return true;
        }
    }
    let u = expression.to_uppercase();
    for kw in [
        "DIVIDE(",
        "AVERAGE(",
        "AVERAGEX(",
        "DISTINCTCOUNT(",
        "DISTINCTCOUNTNOBLANK(",
        "MIN(",
        "MINX(",
        "MAX(",
        "MAXX(",
        "MEDIAN(",
        "PERCENTILE",
    ] {
        if u.contains(kw) {
            return true;
        }
    }
    // Check raw division operator between bracketed/parenthesized operands
    u.contains("]/") || u.contains("] /") || u.contains(")/") || u.contains(") /")
}

/// Guard raw DAX so only read-only EVALUATE/DEFINE queries run and illegal ratio SUMs are blocked.
pub fn validate_readonly_dax(dax: &str, schema: &ModelSchema) -> Result<()> {
    let trimmed = dax.trim();
    if trimmed.is_empty() {
        bail!("DAX query is empty");
    }
    let up = trimmed.to_uppercase();
    if !(up.starts_with("EVALUATE") || up.starts_with("DEFINE")) {
        bail!("Only read-only EVALUATE or DEFINE...EVALUATE DAX queries are allowed.");
    }
    for forbidden in ["<CREATE", "<ALTER", "<DELETE", "<REFRESH", "DROP TABLE", "DELETE FROM"] {
        if up.contains(forbidden) {
            bail!("Blocked mutating command in read-only router.");
        }
    }
    // Block illegal SUM([NonAdditiveMeasure]) (with optional spaces) and SUMX(..., [NonAdditiveMeasure])
    let compact: String = up.chars().filter(|c| !c.is_whitespace()).collect();
    for m in &schema.measures {
        if !m.additive {
            let m_up = m.name.to_uppercase();
            let m_compact: String = m_up.chars().filter(|c| !c.is_whitespace()).collect();
            let t_compact: String = m.table.to_uppercase().chars().filter(|c| !c.is_whitespace()).collect();
            let sum_direct = compact.contains(&format!("SUM([{m_compact}])"))
                || compact.contains(&format!("SUM('{t_compact}'[{m_compact}])"));
            let sumx_wrap = compact.contains("SUMX(")
                && (compact.contains(&format!("[{m_compact}])"))
                    || compact.contains(&format!(",[{m_compact}]")));
            if sum_direct || sumx_wrap {
                bail!(
                    "Blocked illegal SUM/SUMX on non-additive measure '{}' (auto-detected from live DAX: {}). Evaluate [{}] directly instead.",
                    m.name,
                    m.expression,
                    m.name
                );
            }
        }
    }
    Ok(())
}

/// Parse `'Table'[Column]` or `Table[Column]` into `(Table, Column)`.
pub fn split_table_column(spec: &str) -> Result<(String, String)> {
    let s = spec.trim();
    let Some(lb) = s.find('[') else {
        bail!("Column '{spec}' must use Table[Column] format.");
    };
    let Some(rb) = s.rfind(']') else {
        bail!("Column '{spec}' is missing closing ']'.");
    };
    let tbl = s[..lb].trim().trim_matches('\'').to_string();
    let col = s[lb + 1..rb].trim().to_string();
    if tbl.is_empty() || col.is_empty() {
        bail!("Invalid column reference '{spec}'.");
    }
    Ok((tbl, col))
}

pub fn quote_table(table: &str) -> String {
    format!("'{}'", table.replace('\'', "''"))
}

pub fn quote_dax_str(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// Check that every group_by / filter table can reach every measure's table through active relationships.
/// Prevents repeating grand totals caused by disconnected tables.
pub fn check_reachability(
    schema: &ModelSchema,
    measure_names: &[String],
    columns: &[String],
) -> Vec<String> {
    if columns.is_empty() {
        return Vec::new();
    }
    // Build directed filter-propagation graph: ToTable (one-side) -> FromTable (many-side), plus reverse if BothDirections
    let mut adj: HashMap<&str, Vec<&str>> = HashMap::new();
    for r in &schema.relationships {
        if !r.is_active {
            continue;
        }
        adj.entry(r.to_table.as_str())
            .or_default()
            .push(r.from_table.as_str());
        if r.cross_filtering.eq_ignore_ascii_case("BothDirections") {
            adj.entry(r.from_table.as_str())
                .or_default()
                .push(r.to_table.as_str());
        }
    }

    let mut warnings = Vec::new();
    let measure_tables: Vec<(&str, &str)> = measure_names
        .iter()
        .filter_map(|mn| {
            schema
                .measures
                .iter()
                .find(|m| m.name.eq_ignore_ascii_case(mn))
                .map(|m| (m.name.as_str(), m.table.as_str()))
        })
        .collect();

    for col in columns {
        let Ok((src_tbl, _)) = split_table_column(col) else {
            continue;
        };
        for (m_name, m_tbl) in &measure_tables {
            if src_tbl.eq_ignore_ascii_case(m_tbl) {
                continue;
            }
            if !can_reach(&adj, &src_tbl, m_tbl) {
                warnings.push(format!(
                    "Column '{col}' (table '{src_tbl}') has no active relationship path filtering measure '{m_name}' (table '{m_tbl}'); results may repeat totals."
                ));
            }
        }
    }
    warnings
}

fn can_reach(adj: &HashMap<&str, Vec<&str>>, start: &str, target: &str) -> bool {
    let mut seen = HashSet::new();
    let mut q = VecDeque::new();
    seen.insert(start);
    q.push_back(start);
    while let Some(cur) = q.pop_front() {
        if cur.eq_ignore_ascii_case(target) {
            return true;
        }
        if let Some(nexts) = adj.get(cur) {
            for &nxt in nexts {
                if seen.insert(nxt) {
                    q.push_back(nxt);
                }
            }
        }
    }
    false
}

/// Format a filter value as a valid DAX literal based on ISO date pattern or column dataType.
/// Fixes Power BI TREATAS type mismatches on integer Year / numeric / Date columns.
pub fn format_dax_literal(val: &str, data_type: Option<&str>) -> String {
    let trimmed = val.trim();
    // ISO date YYYY-MM-DD -> DATE(Y, M, D)
    let parts: Vec<&str> = trimmed.split('-').collect();
    if parts.len() == 3 && parts[0].len() == 4 && parts[1].len() == 2 && parts[2].len() == 2 {
        if let (Ok(y), Ok(m), Ok(d)) = (
            parts[0].parse::<u32>(),
            parts[1].parse::<u32>(),
            parts[2].parse::<u32>(),
        ) {
            if (1..=12).contains(&m) && (1..=31).contains(&d) {
                return format!("DATE({y}, {m}, {d})");
            }
        }
    }
    if let Some(dt) = data_type {
        let dl = dt.to_lowercase();
        let is_num = matches!(
            dl.as_str(),
            "int64" | "integer" | "double" | "decimal" | "currency" | "whole number"
        );
        if is_num && trimmed.parse::<f64>().is_ok() {
            return trimmed.to_string();
        }
    }
    quote_dax_str(trimmed)
}

/// Build a single DAX filter argument (`TREATAS` or `FILTER(ALL(...), ...)`) for a `FilterSpec`,
/// with type-aware ISO date / numeric literals and strict operator validation.
pub fn build_filter_expr(schema: &ModelSchema, f: &FilterSpec) -> Result<Option<String>> {
    let op = f.op.trim().to_lowercase();
    if matches!(op.as_str(), "is_blank" | "is_not_blank") {
        let (t, c) = split_table_column(&f.column)?;
        let qt = quote_table(&t);
        return if op == "is_blank" {
            Ok(Some(format!("FILTER(ALL({qt}[{c}]), ISBLANK({qt}[{c}]))")))
        } else {
            Ok(Some(format!("FILTER(ALL({qt}[{c}]), NOT(ISBLANK({qt}[{c}])))")))
        };
    }
    if f.values.is_empty() {
        return Ok(None);
    }
    let (t, c) = split_table_column(&f.column)?;
    let col_dt = schema
        .columns
        .iter()
        .find(|cm| cm.table.eq_ignore_ascii_case(&t) && cm.name.eq_ignore_ascii_case(&c))
        .map(|cm| cm.data_type.as_str());
    let qt = quote_table(&t);
    let expr = match op.as_str() {
        "is" | "" => {
            let vals = f
                .values
                .iter()
                .map(|v| format_dax_literal(v, col_dt))
                .collect::<Vec<_>>()
                .join(", ");
            format!("TREATAS({{{vals}}}, {qt}[{c}])")
        }
        "is_not" => {
            let vals = f
                .values
                .iter()
                .map(|v| format_dax_literal(v, col_dt))
                .collect::<Vec<_>>()
                .join(", ");
            format!("FILTER(ALL({qt}[{c}]), NOT({qt}[{c}] IN {{{vals}}}))")
        }
        "from" | "after" | "up_to" | "before" => {
            let sym = match op.as_str() {
                "from" => ">=",
                "after" => ">",
                "up_to" => "<=",
                _ => "<",
            };
            let lit = format_dax_literal(&f.values[0], col_dt);
            format!("FILTER(ALL({qt}[{c}]), {qt}[{c}] {sym} {lit})")
        }
        "between" => {
            if f.values.len() < 2 {
                bail!("Filter op 'between' on '{}' requires 2 values [start, end].", f.column);
            }
            let lo = format_dax_literal(&f.values[0], col_dt);
            let hi = format_dax_literal(&f.values[1], col_dt);
            format!("FILTER(ALL({qt}[{c}]), {qt}[{c}] >= {lo} && {qt}[{c}] <= {hi})")
        }
        "contains" => {
            let preds = f
                .values
                .iter()
                .map(|v| format!("CONTAINSSTRING({qt}[{c}], {})", quote_dax_str(v)))
                .collect::<Vec<_>>()
                .join(" || ");
            format!("FILTER(ALL({qt}[{c}]), {preds})")
        }
        "starts_with" => {
            let preds = f
                .values
                .iter()
                .map(|v| {
                    let qv = quote_dax_str(v);
                    format!("LEFT({qt}[{c}], LEN({qv})) = {qv}")
                })
                .collect::<Vec<_>>()
                .join(" || ");
            format!("FILTER(ALL({qt}[{c}]), {preds})")
        }
        other => {
            bail!(
                "Unsupported filter op '{other}' on '{}'. Use one of: is, is_not, from, after, up_to, before, between, contains, starts_with, is_blank, is_not_blank.",
                f.column
            );
        }
    };
    Ok(Some(expr))
}

/// Build safe, bounded `SUMMARIZECOLUMNS` + `TREATAS`/`FILTER` + `TOPN` + `ORDER BY` DAX.
/// Supports `is`, `is_not`, `from` (>=), `after` (>), `up_to` (<=), `before` (<), `between`,
/// `contains` (CONTAINSSTRING), and `starts_with` (LEFT).
#[allow(clippy::too_many_arguments)]
pub fn build_structured_dax(
    schema: &ModelSchema,
    measures: &[String],
    group_by: &[String],
    filters: &[FilterSpec],
    top: Option<usize>,
    sort_by: Option<&str>,
    descending: bool,
    max_rows: usize,
) -> Result<(String, String)> {
    if measures.is_empty() {
        bail!("At least one measure is required for a structured query.");
    }
    let mut args: Vec<String> = Vec::new();
    for g in group_by {
        let (t, c) = split_table_column(g)?;
        args.push(format!("{}[{}]", quote_table(&t), c));
    }
    for f in filters {
        if let Some(expr) = build_filter_expr(schema, f)? {
            args.push(expr);
        }
    }
    for m in measures {
        args.push(format!("{}, [{}]", quote_dax_str(m), m));
    }

    let core = format!("SUMMARIZECOLUMNS(\n  {}\n)", args.join(",\n  "));
    let cap = top.unwrap_or(max_rows).clamp(1, 10_000);
    let dir = if descending { "DESC" } else { "ASC" };
    let sort_expr = if let Some(sb) = sort_by {
        if sb.contains('[') {
            let (t, c) = split_table_column(sb)?;
            let in_group = group_by.iter().any(|g| {
                split_table_column(g)
                    .map(|(gt, gc)| gt.eq_ignore_ascii_case(&t) && gc.eq_ignore_ascii_case(&c))
                    .unwrap_or(false)
            });
            if !in_group {
                bail!(
                    "sort_by column '{sb}' must also appear in group_by (DAX ORDER BY requires projected columns)."
                );
            }
            format!("{}[{}]", quote_table(&t), c)
        } else {
            let in_measures = measures.iter().any(|m| m.eq_ignore_ascii_case(sb.trim()));
            if !in_measures {
                bail!(
                    "sort_by measure '{sb}' must also appear in measures: [{}].",
                    measures.join(", ")
                );
            }
            format!("[{}]", sb.trim())
        }
    } else {
        format!("[{}]", measures[0])
    };

    let dax = if group_by.is_empty() {
        format!("EVALUATE\n{core}")
    } else {
        format!("EVALUATE\nTOPN({cap}, {core}, {sort_expr}, {dir})\nORDER BY {sort_expr} {dir}")
    };

    // Plain-English statement of what was run
    let mut stmt = format!("Shows {}", measures.join(", "));
    if !group_by.is_empty() {
        stmt.push_str(&format!(" by {}", group_by.join(", ")));
    }
    if !filters.is_empty() {
        let ftxt = filters
            .iter()
            .map(|f| {
                if f.values.is_empty() {
                    format!("{} {}", f.column, f.op)
                } else {
                    format!("{} {} [{}]", f.column, f.op, f.values.join(", "))
                }
            })
            .collect::<Vec<_>>()
            .join(" and ");
        stmt.push_str(&format!(" where {ftxt}"));
    }
    if let Some(n) = top {
        stmt.push_str(&format!(", top {n} by {}", sort_by.unwrap_or(&measures[0])));
    }
    stmt.push('.');
    Ok((dax, stmt))
}

/// Detect shared join keys across live models automatically (zero config).
pub fn discover_shared_keys(models: &[ModelSchema]) -> BTreeMap<String, Vec<String>> {
    let mut map: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for m in models {
        for c in &m.columns {
            if c.is_hidden {
                continue;
            }
            let lower = c.name.to_lowercase();
            let looks_like_key = c.is_key
                || ((lower.ends_with("id") || lower.ends_with("key") || lower.ends_with("code"))
                    && !lower.starts_with("parent"));
            if looks_like_key {
                map.entry(c.name.clone())
                    .or_default()
                    .insert(m.model_name.clone());
            }
        }
    }
    map.into_iter()
        .filter(|(_, ms)| ms.len() > 1)
        .map(|(k, ms)| (k, ms.into_iter().collect()))
        .collect()
}

/// Detect self-referencing hierarchy/chain columns (e.g. `ParentAssetId` alongside `AssetId`).
pub fn discover_parent_chains(models: &[ModelSchema]) -> Vec<ParentChain> {
    let mut chains = Vec::new();
    for m in models {
        let mut by_table: HashMap<&str, HashSet<&str>> = HashMap::new();
        for c in &m.columns {
            by_table
                .entry(c.table.as_str())
                .or_default()
                .insert(c.name.as_str());
        }
        for (tbl, cols) in by_table {
            for &col in &cols {
                let parent = format!("Parent{col}");
                if cols.contains(parent.as_str()) {
                    chains.push(ParentChain {
                        model: m.model_name.clone(),
                        table: tbl.to_string(),
                        key_column: col.to_string(),
                        parent_column: parent,
                    });
                }
            }
        }
    }
    chains.sort_by(|a, b| (&a.model, &a.table, &a.key_column).cmp(&(&b.model, &b.table, &b.key_column)));
    chains
}

/// Metric conflict radar: flag whenever two live models define the same measure name with different DAX!
pub fn detect_kpi_conflicts(models: &[ModelSchema]) -> Vec<KpiConflict> {
    let mut by_name: BTreeMap<String, (String, Vec<KpiDefinition>)> = BTreeMap::new();
    for m in models {
        for mea in &m.measures {
            if mea.is_hidden {
                continue;
            }
            by_name
                .entry(mea.name.to_lowercase())
                .or_insert_with(|| (mea.name.clone(), Vec::new()))
                .1
                .push(KpiDefinition {
                    model: m.model_name.clone(),
                    workspace: m.workspace_name.clone(),
                    expression: mea.expression.clone(),
                });
        }
    }
    let mut conflicts = Vec::new();
    for (_, (original, defs)) in by_name {
        if defs.len() < 2 {
            continue;
        }
        let norm_exprs: HashSet<String> = defs
            .iter()
            .map(|d| {
                d.expression
                    .chars()
                    .filter(|c| !c.is_whitespace())
                    .collect::<String>()
                    .to_uppercase()
            })
            .collect();
        if norm_exprs.len() > 1 {
            conflicts.push(KpiConflict {
                measure_name: original,
                definitions: defs,
            });
        }
    }
    conflicts
}
