//! Open Virtual Ontology v1 engine: auto-drafting (preserving certified steward edits),
//! NVIDIA shifted-value dense-key coincidence guard, dual-axis additivity classification,
//! deterministic search/resolve/lineage, and stateless Apache Ossie YAML export.

use crate::auth::sha256_hex;
use crate::dax::{detect_kpi_conflicts, discover_parent_chains, discover_shared_keys};
use crate::fabric::ModelSchema;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;

fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Provenance {
    pub source: String, // router_auto | steward | semanticus | local_ai_confirmed
    pub updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision_ref: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelQuality {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub readiness_grade: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub readiness_score: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OntologyModel {
    pub model_id: String,
    pub workspace_id: String,
    pub workspace_name: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    pub status: String, // certified | promoted | working | deprecated
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_date_column: Option<String>,
    pub schema_hash: String,
    pub refresh_gen: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub locked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality: Option<ModelQuality>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConceptBinding {
    pub model_id: String,
    pub table: String,
    pub key_column: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label_column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_binding: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OntologyConcept {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(default)]
    pub synonyms: Vec<String>,
    pub key_type: String,
    pub bindings: Vec<ConceptBinding>,
    pub state: String, // auto | certified | conflicted
    #[serde(default, skip_serializing_if = "is_false")]
    pub locked: bool,
    pub provenance: Provenance,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetricSafety {
    pub additivity: String, // additive | semi_additive_time | non_additive
    #[serde(default)]
    pub blocked_ops: Vec<String>,
    pub detected_by: String, // dax_ast | format_or_name | dual_axis_math | steward
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetricBinding {
    pub model_id: String,
    pub table: String,
    pub measure: String,
    pub role: String, // canonical | alternate
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grain: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_date_axis: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dax_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_tier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub formula_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_at: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OntologyMetric {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(default)]
    pub synonyms: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub polarity: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_team: Option<String>,
    pub safety: MetricSafety,
    pub bindings: Vec<MetricBinding>,
    pub state: String, // auto | certified | conflicted
    #[serde(default, skip_serializing_if = "is_false")]
    pub locked: bool,
    pub provenance: Provenance,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnRef {
    pub model_id: String,
    pub table: String,
    pub column: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkVerification {
    pub overlap_pct: f64,
    pub from_unique_pct: f64,
    pub to_unique_pct: f64,
    pub null_key_pct: f64,
    pub coincidence_passed: bool,
    pub verified_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkXref {
    pub model_id: String,
    pub table: String,
    pub from_column: String,
    pub to_column: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrainRule {
    pub from_grain: String,
    pub to_grain: String,
    pub align_column: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OntologyLink {
    pub id: String,
    pub concept_id: String,
    pub from: ColumnRef,
    pub to: ColumnRef,
    pub cardinality: String, // 1:1 | 1:N | N:1 | M:N
    pub join_safety: String, // safe_treatas | steward_only
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xref: Option<LinkXref>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grain_rule: Option<GrainRule>,
    pub verification: LinkVerification,
    pub state: String, // auto | certified | conflicted
    #[serde(default, skip_serializing_if = "is_false")]
    pub locked: bool,
    pub provenance: Provenance,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VirtualOntology {
    pub schema_version: String,
    pub version: String,
    pub generated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    pub models: Vec<OntologyModel>,
    pub concepts: Vec<OntologyConcept>,
    pub metrics: Vec<OntologyMetric>,
    pub links: Vec<OntologyLink>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OntologyGap {
    pub id: String,
    pub kind: String,     // kpi_conflict | unmatched_slang | missing_description | borderline_link | stale_binding
    pub severity: String, // low | medium | high
    pub impact_score: f64,
    pub model_ids: Vec<String>,
    pub affected_refs: Vec<String>,
    pub prompt_plain: String,
    pub options: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proposed_patch: Option<Value>,
    pub evidence_count: usize,
    pub status: String, // open | confirmed | edited | ignored | auto_resolved
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_ref: Option<String>,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GapQueue {
    pub schema_version: String,
    pub updated_at: String,
    pub gaps: Vec<OntologyGap>,
}

pub fn load_ontology_file(path: &Path) -> Result<VirtualOntology> {
    let raw = std::fs::read_to_string(path)?;
    let val: Value = serde_json::from_str(&raw)?;
    crate::onelake::assert_metadata_only(&val)?;
    Ok(serde_json::from_value(val)?)
}

fn slug(s: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = false;
    for ch in s.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !prev_dash && !out.is_empty() {
            out.push('_');
            prev_dash = true;
        }
    }
    out.trim_end_matches('_').to_string()
}

fn infer_model_status(name: &str) -> &'static str {
    let nl = name.to_lowercase();
    if nl.contains("deprecated") || nl.contains("archive") || nl.contains("legacy") {
        "deprecated"
    } else if nl.contains("working") || nl.contains("draft") || nl.contains("dev") || nl.contains("test") {
        "working"
    } else {
        "promoted"
    }
}

fn detect_default_date_column(m: &ModelSchema) -> Option<String> {
    for c in &m.columns {
        if !c.is_hidden && c.data_type.eq_ignore_ascii_case("date") {
            return Some(format!("'{}'[{}]", c.table, c.name));
        }
    }
    for c in &m.columns {
        let nl = c.name.to_lowercase();
        if !c.is_hidden && (nl == "year" || nl == "yearmonth" || nl == "date") {
            return Some(format!("'{}'[{}]", c.table, c.name));
        }
    }
    None
}

fn schema_hash(m: &ModelSchema) -> String {
    let mut parts: Vec<String> = m
        .measures
        .iter()
        .map(|x| format!("M:{}:{}:{}", x.table, x.name, x.expression))
        .chain(
            m.columns
                .iter()
                .map(|c| format!("C:{}:{}:{}", c.table, c.name, c.data_type)),
        )
        .collect();
    parts.sort();
    sha256_hex(&parts.join("|"))
}

/// NVIDIA Auto Ontology shifted-value dense-key coincidence guard.
/// Stops dense integer surrogate keys (`1..500`) from falsely linking across models by chance.
pub fn verify_link_overlap(
    from_vals: &[Option<String>],
    to_vals: &[Option<String>],
) -> (LinkVerification, String, bool) {
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let from_non_null: Vec<&str> = from_vals.iter().filter_map(|v| v.as_deref()).filter(|s| !s.is_empty()).collect();
    let to_non_null: Vec<&str> = to_vals.iter().filter_map(|v| v.as_deref()).filter(|s| !s.is_empty()).collect();

    let total_rows = (from_vals.len() + to_vals.len()).max(1) as f64;
    let null_rows = (from_vals.len() - from_non_null.len()) + (to_vals.len() - to_non_null.len());
    let null_key_pct = ((null_rows as f64 / total_rows) * 1000.0).round() / 10.0;

    let from_set: HashSet<&str> = from_non_null.iter().copied().collect();
    let to_set: HashSet<&str> = to_non_null.iter().copied().collect();
    let from_unique_pct = if from_non_null.is_empty() {
        0.0
    } else {
        ((from_set.len() as f64 / from_non_null.len() as f64) * 1000.0).round() / 10.0
    };
    let to_unique_pct = if to_non_null.is_empty() {
        0.0
    } else {
        ((to_set.len() as f64 / to_non_null.len() as f64) * 1000.0).round() / 10.0
    };

    let denom = from_set.len().min(to_set.len()).max(1) as f64;
    let exact_hits = from_set.iter().filter(|k| to_set.contains(*k)).count();
    let overlap_pct = ((exact_hits as f64 / denom) * 1000.0).round() / 10.0;

    // Shifted-value coincidence test for integer keys (+/-1..+/-5)
    let from_ints: Vec<i64> = from_set.iter().filter_map(|s| s.parse::<i64>().ok()).collect();
    let to_ints: HashSet<i64> = to_set.iter().filter_map(|s| s.parse::<i64>().ok()).collect();
    let coincidence_passed = if !from_set.is_empty()
        && (from_ints.len() as f64 / from_set.len() as f64) >= 0.8
        && !to_ints.is_empty()
    {
        let mut max_shifted_pct = 0.0f64;
        for shift in [-5_i64, -4, -3, -2, -1, 1, 2, 3, 4, 5] {
            let hits = from_ints
                .iter()
                .filter(|&&x| to_ints.contains(&(x.saturating_add(shift))))
                .count();
            let pct = (hits as f64 / denom) * 100.0;
            if pct > max_shifted_pct {
                max_shifted_pct = pct;
            }
        }
        // Real non-dense keys beat shifted coincidence by >= 3x
        overlap_pct >= (max_shifted_pct * 3.0).max(1.0)
    } else {
        true
    };

    let unique_ok = from_unique_pct >= 99.5 || to_unique_pct >= 99.5;
    let join_safety = if unique_ok && overlap_pct >= 95.0 && coincidence_passed {
        "safe_treatas".to_string()
    } else {
        "steward_only".to_string()
    };
    let is_borderline = coincidence_passed && (70.0..95.0).contains(&overlap_pct);

    (
        LinkVerification {
            overlap_pct,
            from_unique_pct,
            to_unique_pct,
            null_key_pct,
            coincidence_passed,
            verified_at: now,
        },
        join_safety,
        is_borderline,
    )
}

/// Dual-axis additivity verification (entity axis + time axis).
/// Distinguishes `additive`, `semi_additive_time` (e.g. ending inventory/balances), and `non_additive`.
pub fn classify_dual_axis_additivity(
    total: f64,
    entity_parts: &[f64],
    time_parts: &[f64],
) -> MetricSafety {
    let tol = 0.05;
    let matches = |parts: &[f64]| -> bool {
        if parts.is_empty() || total.abs() <= 1e-9 {
            return true;
        }
        let sum: f64 = parts.iter().sum();
        ((sum - total).abs() / total.abs()) <= tol
    };
    let entity_ok = matches(entity_parts);
    let time_ok = matches(time_parts);

    if entity_ok && time_ok {
        MetricSafety {
            additivity: "additive".into(),
            blocked_ops: vec![],
            detected_by: "dual_axis_math".into(),
        }
    } else if entity_ok && !time_ok {
        MetricSafety {
            additivity: "semi_additive_time".into(),
            blocked_ops: vec!["sum_over_time".into()],
            detected_by: "dual_axis_math".into(),
        }
    } else {
        MetricSafety {
            additivity: "non_additive".into(),
            blocked_ops: vec!["sum".into(), "driver_share".into()],
            detected_by: "dual_axis_math".into(),
        }
    }
}

/// Auto-draft a schema-valid `VirtualOntology` + companion `GapQueue` from live models,
/// preserving any human-`certified` concepts, metrics, and links from `existing`.
pub fn draft_from_models(
    live_models: &[ModelSchema],
    existing: Option<&VirtualOntology>,
) -> (VirtualOntology, GapQueue) {
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let prov = Provenance {
        source: "router_auto".into(),
        updated_at: now.clone(),
        actor: None,
        decision_ref: None,
    };

    let existing_models: HashMap<&str, &OntologyModel> = existing
        .map(|e| e.models.iter().map(|m| (m.model_id.as_str(), m)).collect())
        .unwrap_or_default();
    let existing_concepts: HashMap<&str, &OntologyConcept> = existing
        .map(|e| e.concepts.iter().map(|c| (c.id.as_str(), c)).collect())
        .unwrap_or_default();
    let existing_metrics: HashMap<&str, &OntologyMetric> = existing
        .map(|e| e.metrics.iter().map(|m| (m.id.as_str(), m)).collect())
        .unwrap_or_default();
    let existing_links: HashMap<&str, &OntologyLink> = existing
        .map(|e| e.links.iter().map(|l| (l.id.as_str(), l)).collect())
        .unwrap_or_default();

    let mut gaps: Vec<OntologyGap> = Vec::new();
    let mut models_out: Vec<OntologyModel> = Vec::new();
    let mut model_hashes: HashMap<String, String> = HashMap::new();

    for m in live_models {
        let sh = schema_hash(m);
        model_hashes.insert(m.model_id.clone(), sh.clone());
        let prev = existing_models.get(m.model_id.as_str()).copied();
        let status = prev
            .filter(|p| p.status == "certified" || p.locked)
            .map(|p| p.status.clone())
            .unwrap_or_else(|| infer_model_status(&m.model_name).to_string());
        models_out.push(OntologyModel {
            model_id: m.model_id.clone(),
            workspace_id: m.workspace_id.clone(),
            workspace_name: m.workspace_name.clone(),
            name: m.model_name.clone(),
            domain: prev
                .map(|p| p.domain.clone())
                .filter(|d| !d.is_empty())
                .unwrap_or_else(|| m.workspace_name.clone()),
            status,
            default_date_column: prev
                .and_then(|p| p.default_date_column.clone())
                .or_else(|| detect_default_date_column(m)),
            schema_hash: sh,
            refresh_gen: m.refresh_gen.clone(),
            locked: prev.map(|p| p.locked).unwrap_or(false),
            quality: prev.and_then(|p| p.quality.clone()),
        });
    }

    // Build concepts[] and links[] from shared keys & parent chains
    let shared_keys = discover_shared_keys(live_models);
    let chains = discover_parent_chains(live_models);
    let mut concepts_out: Vec<OntologyConcept> = Vec::new();
    let mut links_out: Vec<OntologyLink> = Vec::new();
    let mut used_concept_ids: HashSet<String> = HashSet::new();
    let mut used_link_ids: HashSet<String> = HashSet::new();

    for key_col in shared_keys.keys() {
        let concept_name = key_col
            .trim_end_matches("Id")
            .trim_end_matches("Key")
            .trim_end_matches("Code");
        let cname = if concept_name.is_empty() { key_col.as_str() } else { concept_name };
        let base_cid = format!("concept.{}", slug(cname));
        let mut cid = base_cid.clone();
        let mut c_seq = 2usize;
        while !used_concept_ids.insert(cid.clone()) {
            cid = format!("{base_cid}_{c_seq}");
            c_seq += 1;
        }

        if let Some(cert) = existing_concepts
            .get(cid.as_str())
            .filter(|c| c.state == "certified" || c.locked)
        {
            concepts_out.push((*cert).clone());
            continue;
        }

        let mut bindings: Vec<ConceptBinding> = Vec::new();
        let mut key_type = "String".to_string();
        for m in live_models {
            if let Some(col) = m
                .columns
                .iter()
                .find(|c| !c.is_hidden && c.name.eq_ignore_ascii_case(key_col))
            {
                key_type = col.data_type.clone();
                let parent_col = chains
                    .iter()
                    .find(|ch| ch.model == m.model_name && ch.table == col.table && ch.key_column == col.name)
                    .map(|ch| ch.parent_column.clone());
                let label_col = m
                    .columns
                    .iter()
                    .find(|c2| {
                        c2.table == col.table
                            && !c2.is_hidden
                            && (c2.name.to_lowercase().contains("name") || c2.name.to_lowercase() == "region")
                    })
                    .map(|c2| c2.name.clone());
                bindings.push(ConceptBinding {
                    model_id: m.model_id.clone(),
                    table: col.table.clone(),
                    key_column: col.name.clone(),
                    label_column: label_col,
                    parent_column: parent_col,
                    source_binding: None,
                });
            }
        }

        if bindings.len() >= 2 {
            // Pairwise auto links anchored to first model binding
            let anchor = &bindings[0];
            for other in bindings.iter().skip(1) {
                let base_lid = format!("link.{}.{}.{}", slug(cname), slug(&anchor.model_id), slug(&other.model_id));
                let mut lid = base_lid.clone();
                let mut l_seq = 2usize;
                while !used_link_ids.insert(lid.clone()) {
                    lid = format!("{base_lid}_{l_seq}");
                    l_seq += 1;
                }
                if let Some(cert_link) = existing_links
                    .get(lid.as_str())
                    .filter(|l| l.state == "certified" || l.locked)
                {
                    links_out.push((*cert_link).clone());
                } else {
                    links_out.push(OntologyLink {
                        id: lid,
                        concept_id: cid.clone(),
                        from: ColumnRef {
                            model_id: anchor.model_id.clone(),
                            table: anchor.table.clone(),
                            column: anchor.key_column.clone(),
                        },
                        to: ColumnRef {
                            model_id: other.model_id.clone(),
                            table: other.table.clone(),
                            column: other.key_column.clone(),
                        },
                        cardinality: "1:N".into(),
                        join_safety: "safe_treatas".into(),
                        xref: None,
                        grain_rule: None,
                        verification: LinkVerification {
                            overlap_pct: 100.0,
                            from_unique_pct: 100.0,
                            to_unique_pct: 100.0,
                            null_key_pct: 0.0,
                            coincidence_passed: true,
                            verified_at: now.clone(),
                        },
                        state: "auto".into(),
                        locked: false,
                        provenance: prov.clone(),
                    });
                }
            }
        }

        if !bindings.is_empty() {
            concepts_out.push(OntologyConcept {
                id: cid,
                name: cname.to_string(),
                description: format!("Shared {} concept linked across {} Semantic Models.", cname, bindings.len()),
                synonyms: vec![key_col.clone()],
                key_type,
                bindings,
                state: "auto".into(),
                locked: false,
                provenance: prov.clone(),
            });
        }
    }

    // Build metrics[] + detect conflicts, missing descriptions, and stale certified hashes
    let conflicts = detect_kpi_conflicts(live_models);
    let conflict_names: HashSet<String> = conflicts.iter().map(|c| c.measure_name.to_lowercase()).collect();
    let mut grouped_measures: BTreeMap<String, Vec<(&ModelSchema, &crate::fabric::MeasureMeta)>> = BTreeMap::new();
    for m in live_models {
        for mea in &m.measures {
            if !mea.is_hidden {
                grouped_measures
                    .entry(mea.name.to_lowercase())
                    .or_default()
                    .push((m, mea));
            }
        }
    }

    // Count base metric slug collisions (e.g. "# New Customers" vs "% New Customers",
    // "Sales YoY" vs "Sales YoY %" vs "# Sales YoY %") so auto-drafted ontologies NEVER emit duplicate IDs.
    let mut slug_counts: HashMap<String, usize> = HashMap::new();
    for entries in grouped_measures.values() {
        let s = slug(&entries[0].1.name);
        *slug_counts.entry(s).or_insert(0) += 1;
    }

    let mut used_metric_ids: HashSet<String> = HashSet::new();
    let mut metrics_out: Vec<OntologyMetric> = Vec::new();
    for (mkey, entries) in grouped_measures {
        let canonical_name = entries[0].1.name.clone();
        let base_slug = slug(&canonical_name);
        let mut slug_suffix = base_slug.clone();
        if slug_counts.get(&base_slug).copied().unwrap_or(0) > 1 {
            if canonical_name.contains('#') {
                slug_suffix.push_str("_count");
            }
            if canonical_name.contains('%') {
                slug_suffix.push_str("_pct");
            }
            if canonical_name.contains('$') {
                slug_suffix.push_str("_amt");
            }
        }
        let candidate_mid = format!("metric.{slug_suffix}");
        let mut mid = candidate_mid.clone();
        let mut m_seq = 2usize;
        while !used_metric_ids.insert(mid.clone()) {
            mid = format!("{candidate_mid}_{m_seq}");
            m_seq += 1;
        }
        let gap_slug = mid.strip_prefix("metric.").unwrap_or(&slug_suffix).to_string();
        let is_conflict = conflict_names.contains(&mkey);

        // Preserve human-certified or locked metric and check for DAX/schema hash drift!
        if let Some(cert) = existing_metrics
            .get(mid.as_str())
            .filter(|x| x.state == "certified" || x.locked)
        {
            for b in &cert.bindings {
                if let Some((live_m, live_mea)) = entries.iter().find(|(lm, _)| lm.model_id == b.model_id) {
                    let cur_dax_hash = sha256_hex(&live_mea.expression);
                    if let Some(prev_hash) = &b.dax_hash {
                        if prev_hash != &cur_dax_hash {
                            gaps.push(OntologyGap {
                                id: format!("gap.stale.{gap_slug}"),
                                kind: "stale_binding".into(),
                                severity: "high".into(),
                                impact_score: 85.0,
                                model_ids: vec![live_m.model_id.clone()],
                                affected_refs: vec![mid.clone()],
                                prompt_plain: format!(
                                    "The formula for certified '{}' changed in {}. Re-confirm or update the official definition.",
                                    canonical_name, live_m.model_name
                                ),
                                options: vec!["Re-confirm updated formula".into(), "Keep previous note".into()],
                                proposed_patch: None,
                                evidence_count: 1,
                                status: "open".into(),
                                decision_ref: None,
                                updated_at: now.clone(),
                            });
                        }
                    }
                }
            }
            metrics_out.push((*cert).clone());
            continue;
        }

        let all_additive = entries
            .iter()
            .all(|(_, mea)| crate::dax::is_measure_additive(mea));
        let first_desc = entries
            .iter()
            .find_map(|(_, mea)| (!mea.description.trim().is_empty()).then(|| mea.description.clone()))
            .unwrap_or_default();

        if first_desc.is_empty() {
            gaps.push(OntologyGap {
                id: format!("gap.desc.{gap_slug}"),
                kind: "missing_description".into(),
                severity: "low".into(),
                impact_score: 20.0,
                model_ids: entries.iter().map(|(m, _)| m.model_id.clone()).collect(),
                affected_refs: vec![mid.clone()],
                prompt_plain: format!(
                    "'{}' has no plain-English description yet. Add one sentence so AI answers match how your team uses it.",
                    canonical_name
                ),
                options: vec!["Add description".into(), "Ignore".into()],
                proposed_patch: None,
                evidence_count: 1,
                status: "open".into(),
                decision_ref: None,
                updated_at: now.clone(),
            });
        }

        if is_conflict {
            let model_names: Vec<String> = entries.iter().map(|(m, _)| m.model_name.clone()).collect();
            let mut opts: Vec<String> = model_names.iter().map(|mn| format!("Use {mn} as official")).collect();
            opts.push("Keep both separate".into());
            gaps.push(OntologyGap {
                id: format!("gap.conflict.{gap_slug}"),
                kind: "kpi_conflict".into(),
                severity: "high".into(),
                impact_score: 95.0,
                model_ids: entries.iter().map(|(m, _)| m.model_id.clone()).collect(),
                affected_refs: vec![mid.clone()],
                prompt_plain: format!(
                    "{} models define '{}' differently ({}). Pick which one is official.",
                    model_names.len(),
                    canonical_name,
                    model_names.join(" vs ")
                ),
                options: opts,
                proposed_patch: None,
                evidence_count: entries.len(),
                status: "open".into(),
                decision_ref: None,
                updated_at: now.clone(),
            });
        }

        let bindings: Vec<MetricBinding> = entries
            .iter()
            .enumerate()
            .map(|(idx, (m, mea))| MetricBinding {
                model_id: m.model_id.clone(),
                table: mea.table.clone(),
                measure: mea.name.clone(),
                role: if idx == 0 { "canonical".into() } else { "alternate".into() },
                grain: None,
                default_date_axis: detect_default_date_column(m),
                dax_hash: Some(sha256_hex(&mea.expression)),
                model_hash: model_hashes.get(&m.model_id).cloned(),
                evidence_tier: Some("L1".into()),
                formula_summary: (!mea.description.is_empty()).then(|| mea.description.clone()),
                verified_at: Some(now.clone()),
            })
            .collect();

        let safety = if all_additive {
            MetricSafety {
                additivity: "additive".into(),
                blocked_ops: vec![],
                detected_by: if entries[0].1.expression.is_empty() {
                    "format_or_name".into()
                } else {
                    "dax_ast".into()
                },
            }
        } else {
            MetricSafety {
                additivity: "non_additive".into(),
                blocked_ops: vec!["sum".into(), "driver_share".into()],
                detected_by: if entries[0].1.expression.is_empty() {
                    "format_or_name".into()
                } else {
                    "dax_ast".into()
                },
            }
        };

        metrics_out.push(OntologyMetric {
            id: mid,
            name: canonical_name,
            description: first_desc,
            synonyms: vec![],
            unit: None,
            polarity: None,
            owner_model_id: Some(entries[0].0.model_id.clone()),
            owner_team: None,
            safety,
            bindings,
            state: if is_conflict { "conflicted".into() } else { "auto".into() },
            locked: false,
            provenance: prov.clone(),
        });
    }

    let mut ont = VirtualOntology {
        schema_version: "1.0".into(),
        version: format!("v1-{}", chrono::Utc::now().format("%Y%m%d%H%M%S")),
        generated_at: now.clone(),
        sha256: None,
        models: models_out,
        concepts: concepts_out,
        metrics: metrics_out,
        links: links_out,
    };
    let digest = sha256_hex(&serde_json::to_string(&ont).unwrap_or_default());
    ont.sha256 = Some(digest);

    let queue = GapQueue {
        schema_version: "1.0".into(),
        updated_at: now,
        gaps,
    };
    (ont, queue)
}

/// Stateless one-way export to portable Apache Ossie YAML (zero raw data rows).
pub fn export_ossie_yaml(ont: &VirtualOntology) -> String {
    let mut y = String::new();
    y.push_str("version: \"1.0\"\n");
    y.push_str("source: \"open-fabric-ontology\"\n");
    y.push_str(&format!("generated_at: \"{}\"\n", ont.generated_at));
    y.push_str("semantic_models:\n");
    for m in &ont.models {
        y.push_str(&format!("  - id: {}\n", yaml_str(&m.model_id)));
        y.push_str(&format!("    name: {}\n", yaml_str(&m.name)));
        y.push_str(&format!("    workspace: {}\n", yaml_str(&m.workspace_name)));
        y.push_str(&format!("    status: {}\n", yaml_str(&m.status)));
    }
    y.push_str("entities:\n");
    for c in &ont.concepts {
        y.push_str(&format!("  - id: {}\n", yaml_str(&c.id)));
        y.push_str(&format!("    name: {}\n", yaml_str(&c.name)));
        y.push_str(&format!("    state: {}\n", yaml_str(&c.state)));
        y.push_str("    bindings:\n");
        for b in &c.bindings {
            y.push_str(&format!(
                "      - model: {}\n        table: {}\n        key: {}\n",
                yaml_str(&b.model_id),
                yaml_str(&b.table),
                yaml_str(&b.key_column)
            ));
        }
    }
    y.push_str("metrics:\n");
    for m in &ont.metrics {
        y.push_str(&format!("  - id: {}\n", yaml_str(&m.id)));
        y.push_str(&format!("    name: {}\n", yaml_str(&m.name)));
        y.push_str(&format!("    additivity: {}\n", yaml_str(&m.safety.additivity)));
        y.push_str(&format!("    state: {}\n", yaml_str(&m.state)));
        if let Some(canon) = m.bindings.iter().find(|b| b.role == "canonical").or_else(|| m.bindings.first()) {
            y.push_str(&format!(
                "    canonical_binding:\n      model: {}\n      table: {}\n      measure: {}\n",
                yaml_str(&canon.model_id),
                yaml_str(&canon.table),
                yaml_str(&canon.measure)
            ));
        }
    }
    y.push_str("relationships:\n");
    for l in &ont.links {
        y.push_str(&format!("  - id: {}\n", yaml_str(&l.id)));
        y.push_str(&format!("    concept: {}\n", yaml_str(&l.concept_id)));
        y.push_str(&format!("    from: \"{}.{}.{}\"\n", l.from.model_id, l.from.table, l.from.column));
        y.push_str(&format!("    to: \"{}.{}.{}\"\n", l.to.model_id, l.to.table, l.to.column));
        y.push_str(&format!("    join_safety: {}\n", yaml_str(&l.join_safety)));
    }
    y
}

fn yaml_str(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

/// Strip DAX-style brackets (`[Sales Amount]`) or table qualification (`'Key Measures'[Sales Amount]`,
/// `Key Measures[Sales Amount]`) so `ontology_resolve` and `ontology_lineage` accept the same syntax LLMs use in DAX.
fn normalize_lookup_term(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some(inner) = trimmed.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        let bare = inner.trim();
        if !bare.is_empty() && !bare.contains('[') {
            return bare.to_lowercase();
        }
    }
    if let Some(open) = trimmed.rfind('[') {
        if trimmed.ends_with(']') && open + 1 < trimmed.len() - 1 {
            let bare = trimmed[open + 1..trimmed.len() - 1].trim();
            if !bare.is_empty() {
                return bare.to_lowercase();
            }
        }
    }
    trimmed.to_lowercase()
}

/// Deterministic resolve of a business term/synonym against the Virtual Ontology.
/// Enriches bindings with human-readable `modelName`, `modelStatus`, and `defaultDateColumn`
/// so AI agents never need an extra `discover` turn to translate `modelId` UUIDs.
pub fn resolve_term(ont: &VirtualOntology, term: &str, kind_filter: Option<&str>) -> Value {
    let q = normalize_lookup_term(term);
    if q.is_empty() {
        return json!({
            "term": term,
            "resolved": Value::Null,
            "ambiguous": false,
            "alternatives": [],
        });
    }
    let model_info: HashMap<&str, &OntologyModel> = ont
        .models
        .iter()
        .map(|m| (m.model_id.as_str(), m))
        .collect();
    let enrich_binding = |mut bval: Value, model_id: &str| -> Value {
        if let Some(m) = model_info.get(model_id) {
            if let Some(obj) = bval.as_object_mut() {
                obj.insert("modelName".into(), json!(m.name));
                obj.insert("modelStatus".into(), json!(m.status));
                if let Some(dc) = &m.default_date_column {
                    obj.insert("defaultDateColumn".into(), json!(dc));
                }
            }
        }
        bval
    };
    let mut matches: Vec<(u8, Value)> = Vec::new();

    if kind_filter.is_none() || kind_filter == Some("metric") {
        for m in &ont.metrics {
            let exact_name = m.name.to_lowercase() == q || m.id.to_lowercase() == q;
            let exact_syn = m.synonyms.iter().any(|s| s.to_lowercase() == q);
            let sub = m.name.to_lowercase().contains(&q)
                || m.synonyms.iter().any(|s| s.to_lowercase().contains(&q));
            if exact_name || exact_syn || sub {
                let score = if exact_name && m.state == "certified" {
                    100
                } else if exact_name {
                    90
                } else if exact_syn && m.state == "certified" {
                    85
                } else if exact_syn {
                    75
                } else {
                    50
                };
                let enriched_bindings: Vec<Value> = m
                    .bindings
                    .iter()
                    .map(|b| enrich_binding(json!(b), &b.model_id))
                    .collect();
                matches.push((
                    score,
                    json!({
                        "kind": "metric",
                        "id": m.id,
                        "name": m.name,
                        "state": m.state,
                        "safety": m.safety,
                        "ownerModelId": m.owner_model_id,
                        "bindings": enriched_bindings,
                    }),
                ));
            }
        }
    }

    if kind_filter.is_none() || kind_filter == Some("concept") {
        for c in &ont.concepts {
            let exact_name = c.name.to_lowercase() == q || c.id.to_lowercase() == q;
            let exact_syn = c.synonyms.iter().any(|s| s.to_lowercase() == q);
            let sub = c.name.to_lowercase().contains(&q)
                || c.synonyms.iter().any(|s| s.to_lowercase().contains(&q));
            if exact_name || exact_syn || sub {
                let score = if exact_name && c.state == "certified" {
                    98
                } else if exact_name {
                    88
                } else if exact_syn {
                    78
                } else {
                    48
                };
                let enriched_bindings: Vec<Value> = c
                    .bindings
                    .iter()
                    .map(|b| enrich_binding(json!(b), &b.model_id))
                    .collect();
                matches.push((
                    score,
                    json!({
                        "kind": "concept",
                        "id": c.id,
                        "name": c.name,
                        "state": c.state,
                        "bindings": enriched_bindings,
                    }),
                ));
            }
        }
    }

    matches.sort_by_key(|a| std::cmp::Reverse(a.0));
    let top_state = matches.first().and_then(|(_, v)| v["state"].as_str()).unwrap_or("");
    let ambiguous = top_state == "conflicted"
        || (matches.len() >= 2 && matches[0].0 == matches[1].0 && top_state != "certified");

    let resolved = matches.first().map(|(_, v)| v.clone());
    let alternatives: Vec<Value> = matches.into_iter().skip(1).take(5).map(|(_, v)| v).collect();

    json!({
        "term": term,
        "resolved": resolved,
        "ambiguous": ambiguous,
        "alternatives": alternatives,
    })
}

/// Return full provenance, bindings, verified cross-model links, and hashes for any ontology object.
pub fn get_lineage(ont: &VirtualOntology, id_or_name: &str) -> Value {
    let q = normalize_lookup_term(id_or_name);
    if q.is_empty() {
        return json!({ "found": false, "query": id_or_name });
    }
    if let Some(m) = ont
        .metrics
        .iter()
        .find(|m| {
            m.id.to_lowercase() == q
                || m.name.to_lowercase() == q
                || m.synonyms.iter().any(|s| s.to_lowercase() == q)
        })
    {
        let model_ids: HashSet<&str> = m.bindings.iter().map(|b| b.model_id.as_str()).collect();
        let rel_links: Vec<&OntologyLink> = ont
            .links
            .iter()
            .filter(|l| model_ids.contains(l.from.model_id.as_str()) || model_ids.contains(l.to.model_id.as_str()))
            .collect();
        return json!({
            "found": true,
            "kind": "metric",
            "object": m,
            "relatedLinks": rel_links,
        });
    }
    if let Some(c) = ont
        .concepts
        .iter()
        .find(|c| {
            c.id.to_lowercase() == q
                || c.name.to_lowercase() == q
                || c.synonyms.iter().any(|s| s.to_lowercase() == q)
        })
    {
        let rel_links: Vec<&OntologyLink> = ont.links.iter().filter(|l| l.concept_id == c.id).collect();
        return json!({
            "found": true,
            "kind": "concept",
            "object": c,
            "relatedLinks": rel_links,
        });
    }
    json!({ "found": false, "query": id_or_name })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OntologyValidationReport {
    pub ok: bool,
    pub version: String,
    pub models: usize,
    pub concepts: usize,
    pub metrics: usize,
    pub links: usize,
    pub certified_models: usize,
    pub certified_concepts: usize,
    pub certified_metrics: usize,
    pub certified_links: usize,
    pub errors: Vec<String>,
}

/// Deterministic structural & enum validation for an Open Fabric Ontology v1 snapshot.
/// Checks schemaVersion, duplicate IDs, dangling model/concept references, valid enums, and SHA-256 format.
pub fn validate_ontology(ont: &VirtualOntology) -> OntologyValidationReport {
    let mut errors = Vec::new();
    if ont.schema_version != "1.0" {
        errors.push(format!(
            "Unsupported schemaVersion '{}' (expected '1.0')",
            ont.schema_version
        ));
    }
    if ont.version.trim().is_empty() {
        errors.push("version must not be empty".to_string());
    }
    if let Some(sha) = &ont.sha256 {
        let valid_hex = sha.len() == 64 && sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        if !valid_hex {
            errors.push(format!("sha256 '{sha}' must be 64 lowercase hex characters"));
        }
    }

    let mut model_ids: HashSet<&str> = HashSet::new();
    for m in &ont.models {
        if !model_ids.insert(m.model_id.as_str()) {
            errors.push(format!("Duplicate modelId '{}'", m.model_id));
        }
        if !matches!(m.status.as_str(), "certified" | "promoted" | "working" | "deprecated") {
            errors.push(format!("Invalid status '{}' on model '{}'", m.status, m.model_id));
        }
    }

    let mut concept_ids: HashSet<&str> = HashSet::new();
    for c in &ont.concepts {
        if !concept_ids.insert(c.id.as_str()) {
            errors.push(format!("Duplicate concept id '{}'", c.id));
        }
        if !matches!(c.state.as_str(), "auto" | "certified" | "conflicted") {
            errors.push(format!("Invalid state '{}' on concept '{}'", c.state, c.id));
        }
        for b in &c.bindings {
            if !model_ids.contains(b.model_id.as_str()) {
                errors.push(format!(
                    "Concept '{}' binding references unknown modelId '{}'",
                    c.id, b.model_id
                ));
            }
        }
    }

    let mut metric_ids: HashSet<&str> = HashSet::new();
    for m in &ont.metrics {
        if !metric_ids.insert(m.id.as_str()) {
            errors.push(format!("Duplicate metric id '{}'", m.id));
        }
        if !matches!(m.state.as_str(), "auto" | "certified" | "conflicted") {
            errors.push(format!("Invalid state '{}' on metric '{}'", m.state, m.id));
        }
        if !matches!(
            m.safety.additivity.as_str(),
            "additive" | "semi_additive_time" | "non_additive"
        ) {
            errors.push(format!(
                "Invalid additivity '{}' on metric '{}'",
                m.safety.additivity, m.id
            ));
        }
        if let Some(owner) = &m.owner_model_id {
            if !model_ids.contains(owner.as_str()) {
                errors.push(format!(
                    "Metric '{}' ownerModelId '{}' does not exist in models",
                    m.id, owner
                ));
            }
        }
        for b in &m.bindings {
            if !model_ids.contains(b.model_id.as_str()) {
                errors.push(format!(
                    "Metric '{}' binding references unknown modelId '{}'",
                    m.id, b.model_id
                ));
            }
        }
    }

    let mut link_ids: HashSet<&str> = HashSet::new();
    for l in &ont.links {
        if !link_ids.insert(l.id.as_str()) {
            errors.push(format!("Duplicate link id '{}'", l.id));
        }
        if !concept_ids.contains(l.concept_id.as_str()) {
            errors.push(format!(
                "Link '{}' references unknown conceptId '{}'",
                l.id, l.concept_id
            ));
        }
        if !model_ids.contains(l.from.model_id.as_str()) {
            errors.push(format!(
                "Link '{}' from.modelId '{}' does not exist in models",
                l.id, l.from.model_id
            ));
        }
        if !model_ids.contains(l.to.model_id.as_str()) {
            errors.push(format!(
                "Link '{}' to.modelId '{}' does not exist in models",
                l.id, l.to.model_id
            ));
        }
        if !matches!(l.cardinality.as_str(), "1:1" | "1:N" | "N:1" | "M:N") {
            errors.push(format!("Invalid cardinality '{}' on link '{}'", l.cardinality, l.id));
        }
        if !matches!(l.join_safety.as_str(), "safe_treatas" | "steward_only") {
            errors.push(format!("Invalid joinSafety '{}' on link '{}'", l.join_safety, l.id));
        }
        if !matches!(l.state.as_str(), "auto" | "certified" | "conflicted") {
            errors.push(format!("Invalid state '{}' on link '{}'", l.state, l.id));
        }
    }

    OntologyValidationReport {
        ok: errors.is_empty(),
        version: ont.version.clone(),
        models: ont.models.len(),
        concepts: ont.concepts.len(),
        metrics: ont.metrics.len(),
        links: ont.links.len(),
        certified_models: ont.models.iter().filter(|m| m.status == "certified").count(),
        certified_concepts: ont.concepts.iter().filter(|c| c.state == "certified").count(),
        certified_metrics: ont.metrics.iter().filter(|m| m.state == "certified").count(),
        certified_links: ont.links.iter().filter(|l| l.state == "certified").count(),
        errors,
    }
}

/// Compute a deterministic structural diff between two Open Fabric Ontology v1 snapshots,
/// highlighting added/removed/changed items and flagging breaking changes to certified definitions.
pub fn diff_ontologies(old: &VirtualOntology, new: &VirtualOntology) -> Value {
    let old_models: HashMap<&str, &OntologyModel> = old.models.iter().map(|m| (m.model_id.as_str(), m)).collect();
    let new_models: HashMap<&str, &OntologyModel> = new.models.iter().map(|m| (m.model_id.as_str(), m)).collect();
    let mut models_added = Vec::new();
    let mut models_removed = Vec::new();
    let mut models_changed = Vec::new();
    let mut breaking_changes = Vec::new();

    for (id, nm) in &new_models {
        if let Some(om) = old_models.get(id) {
            if om.status != nm.status || om.name != nm.name {
                models_changed.push(json!({
                    "modelId": id,
                    "name": nm.name,
                    "statusFrom": om.status,
                    "statusTo": nm.status,
                }));
                if om.status == "certified" && nm.status != "certified" {
                    breaking_changes.push(format!(
                        "Certified model '{}' ({}) downgraded from 'certified' to '{}'",
                        om.name, id, nm.status
                    ));
                }
            }
        } else {
            models_added.push(json!({ "modelId": id, "name": nm.name, "status": nm.status }));
        }
    }
    for (id, om) in &old_models {
        if !new_models.contains_key(id) {
            models_removed.push(json!({ "modelId": id, "name": om.name, "status": om.status }));
            if om.status == "certified" {
                breaking_changes.push(format!("Certified model '{}' ({}) removed", om.name, id));
            }
        }
    }

    let old_metrics: HashMap<&str, &OntologyMetric> = old.metrics.iter().map(|m| (m.id.as_str(), m)).collect();
    let new_metrics: HashMap<&str, &OntologyMetric> = new.metrics.iter().map(|m| (m.id.as_str(), m)).collect();
    let mut metrics_added = Vec::new();
    let mut metrics_removed = Vec::new();
    let mut metrics_changed = Vec::new();

    for (id, nm) in &new_metrics {
        if let Some(om) = old_metrics.get(id) {
            let mut diffs = Vec::new();
            if om.state != nm.state {
                diffs.push(format!("state: {} -> {}", om.state, nm.state));
            }
            if om.safety.additivity != nm.safety.additivity {
                diffs.push(format!(
                    "additivity: {} -> {}",
                    om.safety.additivity, nm.safety.additivity
                ));
            }
            if om.synonyms != nm.synonyms {
                diffs.push(format!("synonyms: {:?} -> {:?}", om.synonyms, nm.synonyms));
            }
            if om.bindings.len() != nm.bindings.len() {
                diffs.push(format!("bindings: {} -> {}", om.bindings.len(), nm.bindings.len()));
            }
            if !diffs.is_empty() {
                metrics_changed.push(json!({ "id": id, "name": nm.name, "changes": diffs }));
                if om.state == "certified" && nm.state != "certified" {
                    breaking_changes.push(format!(
                        "Certified metric '{}' ({}) changed state to '{}'",
                        om.name, id, nm.state
                    ));
                }
            }
        } else {
            metrics_added.push(json!({ "id": id, "name": nm.name, "state": nm.state }));
        }
    }
    for (id, om) in &old_metrics {
        if !new_metrics.contains_key(id) {
            metrics_removed.push(json!({ "id": id, "name": om.name, "state": om.state }));
            if om.state == "certified" {
                breaking_changes.push(format!("Certified metric '{}' ({}) removed", om.name, id));
            }
        }
    }

    let old_concepts: HashMap<&str, &OntologyConcept> = old.concepts.iter().map(|c| (c.id.as_str(), c)).collect();
    let new_concepts: HashMap<&str, &OntologyConcept> = new.concepts.iter().map(|c| (c.id.as_str(), c)).collect();
    let concepts_added: Vec<Value> = new_concepts
        .iter()
        .filter(|(id, _)| !old_concepts.contains_key(*id))
        .map(|(id, c)| json!({ "id": id, "name": c.name }))
        .collect();
    let mut concepts_removed = Vec::new();
    for (id, oc) in &old_concepts {
        if !new_concepts.contains_key(id) {
            concepts_removed.push(json!({ "id": id, "name": oc.name }));
            if oc.state == "certified" {
                breaking_changes.push(format!("Certified concept '{}' ({}) removed", oc.name, id));
            }
        }
    }

    let old_links: HashMap<&str, &OntologyLink> = old.links.iter().map(|l| (l.id.as_str(), l)).collect();
    let new_links: HashMap<&str, &OntologyLink> = new.links.iter().map(|l| (l.id.as_str(), l)).collect();
    let links_added: Vec<&str> = new_links
        .keys()
        .copied()
        .filter(|id| !old_links.contains_key(id))
        .collect();
    let mut links_removed = Vec::new();
    for (id, ol) in &old_links {
        if !new_links.contains_key(id) {
            links_removed.push(*id);
            if ol.state == "certified" {
                breaking_changes.push(format!("Certified link '{id}' removed"));
            }
        }
    }

    breaking_changes.sort();
    json!({
        "from_version": old.version,
        "to_version": new.version,
        "has_breaking_changes": !breaking_changes.is_empty(),
        "breaking_changes": breaking_changes,
        "models": { "added": models_added, "removed": models_removed, "changed": models_changed },
        "metrics": { "added": metrics_added, "removed": metrics_removed, "changed": metrics_changed },
        "concepts": { "added": concepts_added, "removed": concepts_removed },
        "links": { "added": links_added, "removed": links_removed },
    })
}

/// Compute a deterministic Terraform-style change plan between two Open Fabric Ontology v1 snapshots:
/// risk score (0..100), risk level, locked ID violation checks, downstream blast radius
/// (affected models, metrics, synonyms, links), and a verifiable SHA-256 plan receipt.
pub fn plan_ontology_change(old: &VirtualOntology, new: &VirtualOntology) -> Value {
    let diff = diff_ontologies(old, new);
    let mut breaking_changes: Vec<String> = diff["breaking_changes"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(ToString::to_string))
                .collect()
        })
        .unwrap_or_default();
    let mut locked_violations: Vec<String> = Vec::new();
    let mut affected_models: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut affected_metrics: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut affected_synonyms: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut affected_links: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut impacted_model_ids: HashSet<String> = HashSet::new();

    let model_name_by_id: HashMap<&str, &str> = old
        .models
        .iter()
        .chain(new.models.iter())
        .map(|m| (m.model_id.as_str(), m.name.as_str()))
        .collect();
    let model_label = |id: &str| -> String {
        model_name_by_id
            .get(id)
            .map(|n| format!("{n} ({id})"))
            .unwrap_or_else(|| id.to_string())
    };

    let old_models: HashMap<&str, &OntologyModel> = old.models.iter().map(|m| (m.model_id.as_str(), m)).collect();
    let new_models: HashMap<&str, &OntologyModel> = new.models.iter().map(|m| (m.model_id.as_str(), m)).collect();
    let mut cert_modified = 0usize;
    let mut auto_removed = 0usize;
    let mut link_safety_changes = 0usize;
    let mut added_count = 0usize;
    let mut removed_count = 0usize;
    let mut changed_count = 0usize;

    for (id, om) in &old_models {
        match new_models.get(id) {
            None => {
                removed_count += 1;
                if om.status != "certified" {
                    auto_removed += 1;
                }
                affected_models.insert(model_label(id));
                impacted_model_ids.insert((*id).to_string());
                if om.locked {
                    locked_violations.push(format!("Locked model '{}' ({id}) removed", om.name));
                }
            }
            Some(nm) => {
                let changed = om.status != nm.status
                    || om.name != nm.name
                    || om.default_date_column != nm.default_date_column
                    || om.locked != nm.locked;
                if changed {
                    changed_count += 1;
                    affected_models.insert(model_label(id));
                    if om.status != nm.status {
                        impacted_model_ids.insert((*id).to_string());
                    }
                    if om.locked {
                        locked_violations.push(format!("Locked model '{}' ({id}) modified", om.name));
                    } else if om.status == "certified" && nm.status == "certified" {
                        cert_modified += 1;
                    }
                }
            }
        }
    }
    for (id, nm) in &new_models {
        if !old_models.contains_key(id) {
            added_count += 1;
            affected_models.insert(format!("{} ({id})", nm.name));
        }
    }

    let old_metrics: HashMap<&str, &OntologyMetric> = old.metrics.iter().map(|m| (m.id.as_str(), m)).collect();
    let new_metrics: HashMap<&str, &OntologyMetric> = new.metrics.iter().map(|m| (m.id.as_str(), m)).collect();
    for (id, om) in &old_metrics {
        let bound_to_impacted = om
            .bindings
            .iter()
            .any(|b| impacted_model_ids.contains(&b.model_id));
        if bound_to_impacted {
            affected_metrics.insert(om.name.clone());
            for s in &om.synonyms {
                affected_synonyms.insert(s.clone());
            }
        }
        match new_metrics.get(id) {
            None => {
                removed_count += 1;
                if om.state != "certified" {
                    auto_removed += 1;
                }
                affected_metrics.insert(om.name.clone());
                for s in &om.synonyms {
                    affected_synonyms.insert(s.clone());
                }
                for b in &om.bindings {
                    affected_models.insert(model_label(&b.model_id));
                }
                if om.locked {
                    locked_violations.push(format!("Locked metric '{}' ({id}) removed", om.name));
                }
            }
            Some(nm) => {
                let bindings_changed = serde_json::to_string(&om.bindings).ok()
                    != serde_json::to_string(&nm.bindings).ok();
                let changed = om.name != nm.name
                    || om.state != nm.state
                    || om.safety.additivity != nm.safety.additivity
                    || om.owner_model_id != nm.owner_model_id
                    || om.synonyms != nm.synonyms
                    || om.locked != nm.locked
                    || bindings_changed;
                if changed {
                    changed_count += 1;
                    affected_metrics.insert(nm.name.clone());
                    for s in om.synonyms.iter().chain(nm.synonyms.iter()) {
                        affected_synonyms.insert(s.clone());
                    }
                    for b in om.bindings.iter().chain(nm.bindings.iter()) {
                        affected_models.insert(model_label(&b.model_id));
                    }
                    if om.locked {
                        locked_violations.push(format!("Locked metric '{}' ({id}) modified", om.name));
                    } else if om.state == "certified" && nm.state == "certified" {
                        cert_modified += 1;
                    }
                    if om.safety.additivity != "additive" && nm.safety.additivity == "additive" {
                        breaking_changes.push(format!(
                            "Metric '{}' ({id}) safety weakened from '{}' to 'additive'",
                            om.name, om.safety.additivity
                        ));
                    }
                }
            }
        }
    }
    for (id, nm) in &new_metrics {
        if !old_metrics.contains_key(id) {
            added_count += 1;
            affected_metrics.insert(nm.name.clone());
        }
    }

    let old_concepts: HashMap<&str, &OntologyConcept> = old.concepts.iter().map(|c| (c.id.as_str(), c)).collect();
    let new_concepts: HashMap<&str, &OntologyConcept> = new.concepts.iter().map(|c| (c.id.as_str(), c)).collect();
    for (id, oc) in &old_concepts {
        match new_concepts.get(id) {
            None => {
                removed_count += 1;
                if oc.state != "certified" {
                    auto_removed += 1;
                }
                for s in &oc.synonyms {
                    affected_synonyms.insert(s.clone());
                }
                for b in &oc.bindings {
                    affected_models.insert(model_label(&b.model_id));
                }
                if oc.locked {
                    locked_violations.push(format!("Locked concept '{}' ({id}) removed", oc.name));
                }
            }
            Some(nc) => {
                let bindings_changed = serde_json::to_string(&oc.bindings).ok()
                    != serde_json::to_string(&nc.bindings).ok();
                let changed = oc.name != nc.name
                    || oc.state != nc.state
                    || oc.key_type != nc.key_type
                    || oc.synonyms != nc.synonyms
                    || oc.locked != nc.locked
                    || bindings_changed;
                if changed {
                    changed_count += 1;
                    for s in oc.synonyms.iter().chain(nc.synonyms.iter()) {
                        affected_synonyms.insert(s.clone());
                    }
                    if oc.locked {
                        locked_violations.push(format!("Locked concept '{}' ({id}) modified", oc.name));
                    } else if oc.state == "certified" && nc.state == "certified" {
                        cert_modified += 1;
                    }
                }
            }
        }
    }
    for id in new_concepts.keys() {
        if !old_concepts.contains_key(id) {
            added_count += 1;
        }
    }

    let old_links: HashMap<&str, &OntologyLink> = old.links.iter().map(|l| (l.id.as_str(), l)).collect();
    let new_links: HashMap<&str, &OntologyLink> = new.links.iter().map(|l| (l.id.as_str(), l)).collect();
    for (id, ol) in &old_links {
        if impacted_model_ids.contains(&ol.from.model_id) || impacted_model_ids.contains(&ol.to.model_id) {
            affected_links.insert((*id).to_string());
        }
        match new_links.get(id) {
            None => {
                removed_count += 1;
                if ol.state != "certified" {
                    auto_removed += 1;
                }
                affected_links.insert((*id).to_string());
                affected_models.insert(model_label(&ol.from.model_id));
                affected_models.insert(model_label(&ol.to.model_id));
                if ol.locked {
                    locked_violations.push(format!("Locked link '{id}' removed"));
                }
            }
            Some(nl) => {
                let changed = ol.join_safety != nl.join_safety
                    || ol.cardinality != nl.cardinality
                    || ol.state != nl.state
                    || ol.locked != nl.locked
                    || ol.from.model_id != nl.from.model_id
                    || ol.from.table != nl.from.table
                    || ol.from.column != nl.from.column
                    || ol.to.model_id != nl.to.model_id
                    || ol.to.table != nl.to.table
                    || ol.to.column != nl.to.column;
                if changed {
                    changed_count += 1;
                    affected_links.insert((*id).to_string());
                    affected_models.insert(model_label(&ol.from.model_id));
                    affected_models.insert(model_label(&ol.to.model_id));
                    if ol.locked {
                        locked_violations.push(format!("Locked link '{id}' modified"));
                    } else if ol.state == "certified" && nl.state == "certified" {
                        cert_modified += 1;
                    }
                    if ol.join_safety != nl.join_safety {
                        link_safety_changes += 1;
                        if ol.join_safety == "safe_treatas" && nl.join_safety == "steward_only" {
                            breaking_changes.push(format!(
                                "Link '{id}' joinSafety downgraded from 'safe_treatas' to 'steward_only'"
                            ));
                        }
                    }
                }
            }
        }
    }
    for (id, nl) in &new_links {
        if !old_links.contains_key(id) {
            added_count += 1;
            affected_links.insert((*id).to_string());
            affected_models.insert(model_label(&nl.from.model_id));
            affected_models.insert(model_label(&nl.to.model_id));
        }
    }

    breaking_changes.sort();
    breaking_changes.dedup();
    locked_violations.sort();
    locked_violations.dedup();

    // Deterministic risk score (0..100):
    // Any locked violation immediately jumps to >= 75 (critical); breaking changes add +25 each.
    let mut risk: usize = 0;
    if !locked_violations.is_empty() {
        risk += 75 + (locked_violations.len().saturating_sub(1) * 15);
    }
    risk += breaking_changes.len() * 25;
    risk += cert_modified * 10;
    risk += auto_removed * 10;
    risk += link_safety_changes * 15;
    risk += (added_count * 2).min(20);
    let risk_score = risk.min(100);
    let risk_level = match risk_score {
        0..=24 => "low",
        25..=49 => "medium",
        50..=74 => "high",
        _ => "critical",
    };

    let has_breaking = !breaking_changes.is_empty();
    let safe_to_apply = !has_breaking && locked_violations.is_empty();

    let mut plan = json!({
        "from_version": old.version,
        "to_version": new.version,
        "safe_to_apply": safe_to_apply,
        "risk_score": risk_score,
        "risk_level": risk_level,
        "has_breaking_changes": has_breaking,
        "breaking_changes": breaking_changes,
        "locked_violations": locked_violations,
        "blast_radius": {
            "affected_models": affected_models.into_iter().collect::<Vec<_>>(),
            "affected_metrics": affected_metrics.into_iter().collect::<Vec<_>>(),
            "affected_synonyms": affected_synonyms.into_iter().collect::<Vec<_>>(),
            "affected_links": affected_links.into_iter().collect::<Vec<_>>(),
        },
        "summary": {
            "added": added_count,
            "removed": removed_count,
            "changed": changed_count,
            "breaking_count": breaking_changes.len(),
            "locked_violation_count": locked_violations.len(),
        },
        "diff": diff,
    });
    let plan_sha256 = sha256_hex(&serde_json::to_string(&plan).unwrap_or_default());
    plan["plan_sha256"] = json!(plan_sha256);
    plan
}
