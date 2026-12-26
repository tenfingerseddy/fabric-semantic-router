//! Safe DAX generation, non-additive ratio detection, relationship reachability BFS,
//! cross-model shared-key discovery, and KPI formula conflict radar.

use crate::fabric::ModelSchema;
use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FilterSpec {
    pub column: String, // e.g. "Asset[Region]" or "'Asset'[Region]"
    #[serde(default, alias = "value", deserialize_with = "deserialize_filter_values")]
    pub values: Vec<String>,
    #[serde(default = "default_op")]
    pub op: String, // is | is_not | from | after | up_to | before | between | contains | not_contains | starts_with | ends_with | is_blank | is_not_blank
}

fn default_op() -> String {
    "is".to_string()
}

fn json_scalar_to_string(v: serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::String(s) => Some(s),
        serde_json::Value::Number(n) => Some(n.to_string()),
        serde_json::Value::Bool(b) => Some(if b { "true".into() } else { "false".into() }),
        serde_json::Value::Null => None,
        other => Some(other.to_string()),
    }
}

/// Accept `["2025"]`, `[2025]`, `[true]`, `"North"`, `2025`, or `true` so AI agents never trip
/// on strict JSON string typing in filter payloads.
fn deserialize_filter_values<'de, D>(deserializer: D) -> std::result::Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = serde_json::Value::deserialize(deserializer)?;
    match val {
        serde_json::Value::Null => Ok(Vec::new()),
        serde_json::Value::Array(arr) => Ok(arr.into_iter().filter_map(json_scalar_to_string).collect()),
        scalar => Ok(json_scalar_to_string(scalar).into_iter().collect()),
    }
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
    if nl.contains("margin") || nl.contains(" per ") {
        return true;
    }
    for tok in nl.split(|c: char| !c.is_ascii_alphanumeric()) {
        if matches!(
            tok,
            "average"
                | "avg"
                | "ratio"
                | "rate"
                | "median"
                | "percentile"
                | "percentage"
                | "pct"
                | "p50"
                | "p75"
                | "p90"
                | "p95"
                | "p99"
                | "distinct"
                | "stdev"
                | "stddev"
                | "rank"
        ) {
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
        "STDEV",
        "VAR.S(",
        "VAR.P(",
        "VARX.",
        "RANKX(",
        "GEOMEAN",
    ] {
        if u.contains(kw) {
            return true;
        }
    }
    // Check raw division operator between bracketed/parenthesized operands
    u.contains("]/") || u.contains("] /") || u.contains(")/") || u.contains(") /")
}

/// Extended non-additive detector that also inspects the measure description when Fabric
/// masks `Expression` for read-only users (e.g. `"Distinct customers..."`, `"The median duration..."`).
/// Anchored to the opening definition sentence to avoid false positives when an additive count's
/// description merely references another measure's percentile or distinct states.
pub fn is_non_additive_with_desc(
    name: &str,
    expression: &str,
    format_string: &str,
    description: &str,
) -> bool {
    if is_non_additive(name, expression, format_string) {
        return true;
    }
    if expression.trim().is_empty() && !description.trim().is_empty() {
        let dl: String = description
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase();
        let first_sent = dl.split('.').next().unwrap_or(&dl);
        let lead: String = first_sent.chars().take(48).collect();
        for prefix in [
            "distinct ",
            "the distinct ",
            "count of distinct ",
            "number of distinct ",
            "unique count",
            "median ",
            "the median ",
            "percentile ",
            "the percentile ",
            "average ",
            "the average ",
            "mean ",
            "the mean ",
            "ratio of ",
            "the ratio of ",
            "percentage of ",
            "the percentage of ",
            "percent of ",
            "share of ",
            "the share of ",
        ] {
            if dl.starts_with(prefix) {
                return true;
            }
        }
        if lead.contains("percentile")
            && !first_sent.contains("not a percentile")
            && !first_sent.contains("never a percentile")
        {
            return true;
        }
        if first_sent.contains(" per unit")
            || first_sent.contains(" as a percent")
            || first_sent.contains("a ratio of ")
        {
            return true;
        }
    }
    false
}

/// Effective additivity check for a discovered (or cached) `MeasureMeta`.
pub fn is_measure_additive(m: &crate::fabric::MeasureMeta) -> bool {
    m.additive && !is_non_additive_with_desc(&m.name, &m.expression, &m.format_string, &m.description)
}

/// Strip leading whitespace and DAX comments (`-- ...`, `// ...`, `/* ... */`) before checking prefix.
fn strip_leading_dax_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("--").or_else(|| s.strip_prefix("//")) {
            s = match rest.find('\n') {
                Some(idx) => &rest[idx + 1..],
                None => "",
            };
        } else if let Some(rest) = s.strip_prefix("/*") {
            s = match rest.find("*/") {
                Some(idx) => &rest[idx + 2..],
                None => return s,
            };
        } else {
            return s;
        }
    }
}

/// Guard raw DAX so only read-only EVALUATE/DEFINE queries run and illegal ratio SUMs are blocked.
pub fn validate_readonly_dax(dax: &str, schema: &ModelSchema) -> Result<()> {
    let trimmed = dax.trim();
    if trimmed.is_empty() {
        bail!("DAX query is empty");
    }
    let up = trimmed.to_uppercase();
    let effective = strip_leading_dax_comments(trimmed).to_uppercase();
    if !(effective.starts_with("EVALUATE") || effective.starts_with("DEFINE")) {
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
        if !is_measure_additive(m) {
            let m_up = m.name.to_uppercase();
            let m_compact: String = m_up.chars().filter(|c| !c.is_whitespace()).collect();
            let t_compact: String = m.table.to_uppercase().chars().filter(|c| !c.is_whitespace()).collect();
            let sum_direct = compact.contains(&format!("SUM([{m_compact}])"))
                || compact.contains(&format!("SUM('{t_compact}'[{m_compact}])"))
                || compact.contains(&format!("SUM({t_compact}[{m_compact}])"));
            let sumx_wrap = compact.contains("SUMX(")
                && (compact.contains(&format!("[{m_compact}])"))
                    || compact.contains(&format!(",[{m_compact}]")));
            if sum_direct || sumx_wrap {
                let source = if m.expression.trim().is_empty() {
                    "auto-detected from measure name/description".to_string()
                } else {
                    format!("auto-detected from live DAX: {}", m.expression)
                };
                bail!(
                    "Blocked illegal SUM/SUMX on non-additive measure '{}' ({}). Evaluate [{}] directly instead.",
                    m.name,
                    source,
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
/// Prevents repeating grand totals caused by disconnected tables, while recognizing measure-only display
/// tables (e.g. `Key Measures`, `_Measures`) that hold measures with zero visible data columns.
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
    let mut rel_tables: HashSet<String> = HashSet::new();
    for r in &schema.relationships {
        if !r.is_active {
            continue;
        }
        rel_tables.insert(r.from_table.to_lowercase());
        rel_tables.insert(r.to_table.to_lowercase());
        adj.entry(r.to_table.as_str())
            .or_default()
            .push(r.from_table.as_str());
        if r.cross_filtering.eq_ignore_ascii_case("BothDirections") {
            adj.entry(r.from_table.as_str())
                .or_default()
                .push(r.to_table.as_str());
        }
    }

    let is_measure_only_table = |tbl: &str| -> bool {
        if rel_tables.contains(&tbl.to_lowercase()) {
            return false;
        }
        let vis_cols: Vec<&str> = schema
            .columns
            .iter()
            .filter(|c| {
                !c.is_hidden
                    && !c.name.starts_with("RowNumber-")
                    && c.table.eq_ignore_ascii_case(tbl)
            })
            .map(|c| c.name.as_str())
            .collect();
        if vis_cols.is_empty() {
            return true;
        }
        // Also recognize measure-folder display tables (e.g. "Measurements", "Key Measures", "_Metrics")
        // that hold 1 single dummy/refresh timestamp column alongside measures and have 0 relationships.
        if vis_cols.len() == 1
            && schema.measures.iter().any(|m| m.table.eq_ignore_ascii_case(tbl))
        {
            let tl = tbl.to_lowercase();
            let cl = vis_cols[0].to_lowercase();
            let tbl_looks_measures = tl.contains("measure")
                || tl.contains("metric")
                || tl.contains("kpi");
            let col_looks_dummy = cl.contains("refresh")
                || cl.contains("dummy")
                || cl == "column1"
                || cl == "column"
                || cl == "value"
                || cl == "blank";
            return tbl_looks_measures || col_looks_dummy;
        }
        false
    };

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
        let src_lower = src_tbl.to_lowercase();
        for (m_name, m_tbl) in &measure_tables {
            if src_tbl.eq_ignore_ascii_case(m_tbl) {
                continue;
            }
            if is_measure_only_table(m_tbl) {
                // Measure lives in a display container table (e.g. "Key Measures"): allow any table
                // participating in the active relationship graph (or any non-disconnected table when
                // the model has only a single data table and no relationships).
                let ok = if !rel_tables.is_empty() {
                    rel_tables.contains(&src_lower)
                } else {
                    let visible_data_tables = schema
                        .tables
                        .iter()
                        .filter(|t| !t.is_hidden && !is_measure_only_table(&t.name))
                        .count();
                    visible_data_tables <= 1
                };
                if ok {
                    continue;
                }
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

/// Format a filter value as a valid DAX literal based on ISO date/timestamp pattern or column dataType.
/// Fixes Power BI TREATAS/FILTER type mismatches on Date, DateTime (including `peek`'s `T00:00:00`
/// timestamps), Boolean (`TRUE()`/`FALSE()`), and numeric columns.
pub fn format_dax_literal(val: &str, data_type: Option<&str>) -> String {
    let trimmed = val.trim();
    // ISO date `YYYY-MM-DD` or ISO timestamp `YYYY-MM-DDTHH:MM:SS[...]` -> DATE(Y, M, D) [+ TIME(H, M, S)]
    if trimmed.len() >= 10 {
        let bytes = trimmed.as_bytes();
        let is_iso_prefix = bytes[4] == b'-'
            && bytes[7] == b'-'
            && (trimmed.len() == 10 || bytes[10] == b'T' || bytes[10] == b't' || bytes[10] == b' ');
        if is_iso_prefix {
            if let (Ok(y), Ok(m), Ok(d)) = (
                trimmed[0..4].parse::<u32>(),
                trimmed[5..7].parse::<u32>(),
                trimmed[8..10].parse::<u32>(),
            ) {
                if (1..=12).contains(&m) && (1..=31).contains(&d) {
                    if trimmed.len() == 10 {
                        return format!("DATE({y}, {m}, {d})");
                    }
                    let rest = trimmed[11..].trim_end_matches('Z').trim_end_matches('z');
                    let time_part = rest.split('.').next().unwrap_or("");
                    let tparts: Vec<&str> = time_part.split(':').collect();
                    if tparts.len() == 3 {
                        if let (Ok(hh), Ok(mm), Ok(ss)) = (
                            tparts[0].parse::<u32>(),
                            tparts[1].parse::<u32>(),
                            tparts[2].parse::<u32>(),
                        ) {
                            if hh <= 23 && mm <= 59 && ss <= 59 {
                                if hh == 0 && mm == 0 && ss == 0 {
                                    return format!("DATE({y}, {m}, {d})");
                                }
                                return format!("DATE({y}, {m}, {d}) + TIME({hh}, {mm}, {ss})");
                            }
                        }
                    }
                }
            }
        }
    }
    if let Some(dt) = data_type {
        let dl = dt.to_lowercase();
        if matches!(dl.as_str(), "boolean" | "bool" | "true/false") {
            let vl = trimmed.to_lowercase();
            if matches!(vl.as_str(), "true" | "1" | "yes") {
                return "TRUE()".to_string();
            }
            if matches!(vl.as_str(), "false" | "0" | "no") {
                return "FALSE()".to_string();
            }
        }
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
            let (mut a, mut b) = (f.values[0].trim(), f.values[1].trim());
            let should_swap = match (a.parse::<f64>(), b.parse::<f64>()) {
                (Ok(na), Ok(nb)) => na > nb,
                _ => {
                    let iso = |s: &str| {
                        s.len() >= 10 && s.as_bytes()[4] == b'-' && s.as_bytes()[7] == b'-'
                    };
                    iso(a) && iso(b) && a > b
                }
            };
            if should_swap {
                std::mem::swap(&mut a, &mut b);
            }
            let lo = format_dax_literal(a, col_dt);
            let hi = format_dax_literal(b, col_dt);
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
        "not_contains" => {
            let preds = f
                .values
                .iter()
                .map(|v| format!("NOT(CONTAINSSTRING({qt}[{c}], {}))", quote_dax_str(v)))
                .collect::<Vec<_>>()
                .join(" && ");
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
        "ends_with" => {
            let preds = f
                .values
                .iter()
                .map(|v| {
                    let qv = quote_dax_str(v);
                    format!("RIGHT({qt}[{c}], LEN({qv})) = {qv}")
                })
                .collect::<Vec<_>>()
                .join(" || ");
            format!("FILTER(ALL({qt}[{c}]), {preds})")
        }
        other => {
            bail!(
                "Unsupported filter op '{other}' on '{}'. Use one of: is, is_not, from, after, up_to, before, between, contains, not_contains, starts_with, ends_with, is_blank, is_not_blank.",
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
            let Some(exact_m) = measures.iter().find(|m| m.eq_ignore_ascii_case(sb.trim())) else {
                bail!(
                    "sort_by measure '{sb}' must also appear in measures: [{}].",
                    measures.join(", ")
                );
            };
            format!("[{exact_m}]")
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
                } else if f.values.len() > 6 {
                    let preview = f.values[..5].join(", ");
                    format!(
                        "{} {} [{}, ... (+{} more)]",
                        f.column,
                        f.op,
                        preview,
                        f.values.len() - 5
                    )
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
        let visible_defs: Vec<KpiDefinition> = defs
            .into_iter()
            .filter(|d| !d.expression.trim().is_empty())
            .collect();
        if visible_defs.len() < 2 {
            continue;
        }
        let norm_exprs: HashSet<String> = visible_defs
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
                definitions: visible_defs,
            });
        }
    }
    conflicts
}
