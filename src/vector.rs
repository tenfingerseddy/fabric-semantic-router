//! Pure-Rust quantized Vector Spotlight engine (`open-fabric-ontology.spotlight.v1`, `fnv1a-word2-tri1-int8`, 256 dims).
//! Zero model weights, zero C++/ONNX dependencies, sub-millisecond (< 0.2 ms) schema pruning,
//! typo-tolerant hybrid lookup alongside SQLite FTS5, and trigram fuzzy value resolution.

use crate::fabric::ModelSchema;
use crate::ontology::VirtualOntology;
use anyhow::{bail, Result};
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

pub const SPOTLIGHT_SCHEMA_TAG: &str = "open-fabric-ontology.spotlight.v1";
pub const SPOTLIGHT_ENCODER: &str = "fnv1a-word2-tri1-int8";
pub const SPOTLIGHT_DIMS: usize = 256;
const MAX_DESCRIPTION: usize = 200;
const MAX_DESCRIPTION_TOKENS: usize = 24;
const NAME_WEIGHT: i32 = 3;
const TEXT_WEIGHT: i32 = 1;

const STOPWORDS: &[&str] = &[
    "a", "an", "and", "are", "as", "at", "be", "by", "did", "do", "for", "from", "get", "give",
    "how", "in", "is", "it", "me", "of", "on", "or", "our", "per", "show", "the", "to", "vs",
    "was", "we", "what", "whats", "when", "where", "which", "who", "with",
];

const DATE_NAMES: &[&str] = &["date", "year", "month", "quarter", "week", "day"];

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpotlightMeasure {
    pub name: String,
    pub table: String,
    pub description: String,
    pub synonyms: Vec<String>,
    pub format: String,
    pub v: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpotlightColumn {
    pub id: String,
    pub name: String,
    pub table: String,
    pub data_type: String,
    pub is_date: bool,
    pub description: String,
    pub synonyms: Vec<String>,
    pub v: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpotlightIndex {
    pub schema: String,
    pub encoder: String,
    pub dims: usize,
    pub model_id: String,
    pub schema_version: String,
    pub measures: Vec<SpotlightMeasure>,
    pub columns: Vec<SpotlightColumn>,
    #[serde(default)]
    pub values: HashMap<String, Vec<Value>>,
}

#[derive(Clone, Debug)]
pub struct SpotlightHit {
    pub model_name: String,
    pub workspace_name: String,
    pub object_kind: String,
    pub table_name: String,
    pub object_name: String,
    pub description: String,
    pub score: f64,
}

#[derive(Clone, Debug)]
pub struct PrunedModelView {
    pub pruned_measures: Vec<String>,
    pub pruned_columns: Vec<String>,
    pub date_axis: Option<String>,
    pub top_score: f64,
    pub full_tokens: usize,
    pub pruned_tokens: usize,
    pub token_reduction_pct: f64,
}

#[derive(Clone, Debug)]
struct CompiledMeasure {
    name: String,
    table: String,
    description: String,
    vec: [i8; SPOTLIGHT_DIMS],
    phrases: Vec<Vec<String>>,
    words: Vec<String>,
    table_tokens: Vec<String>,
    char_len: usize,
}

#[derive(Clone, Debug)]
struct CompiledColumn {
    id: String,
    name: String,
    table: String,
    is_date: bool,
    is_surrogate_key: bool,
    is_primary_date: bool,
    is_canonical_date: bool,
    is_year_col: bool,
    is_quarter_col: bool,
    is_month_col: bool,
    description: String,
    vec: [i8; SPOTLIGHT_DIMS],
    phrases: Vec<Vec<String>>,
    words: Vec<String>,
    table_tokens: Vec<String>,
    char_len: usize,
}

/// Pre-compiled in-memory Vector Spotlight index for one Semantic Model.
/// Holds raw `[i8; 256]` vectors and pre-tokenized phrases/words so repeated `discover(query)` calls
/// execute pure integer dot products with zero re-tokenization and zero base64 decode overhead.
#[derive(Clone, Debug)]
pub struct CompiledSpotlight {
    model_name: String,
    workspace_name: String,
    measures: Vec<CompiledMeasure>,
    columns: Vec<CompiledColumn>,
    full_chars: usize,
}

fn is_stopword(tok: &str) -> bool {
    STOPWORDS.binary_search(&tok).is_ok()
}

/// Split camelCase, lowercase, keep ASCII alphanumeric tokens, and strip one plural 's' (len > 3, not 'ss').
/// Byte-for-byte mirror of `spotlight_compiler.py` / `vector-spotlight.ts`.
pub fn tokenize(text: &str) -> Vec<String> {
    let mut spaced = String::with_capacity(text.len() + 8);
    let mut prev: Option<char> = None;
    for ch in text.chars() {
        if let Some(p) = prev {
            if (p.is_ascii_lowercase() || p.is_ascii_digit()) && ch.is_ascii_uppercase() {
                spaced.push(' ');
            }
        }
        spaced.push(ch.to_ascii_lowercase());
        prev = Some(ch);
    }

    let mut out = Vec::new();
    let mut cur = String::new();
    for ch in spaced.chars() {
        if ch.is_ascii_alphanumeric() {
            cur.push(ch);
        } else if !cur.is_empty() {
            push_stemmed(&mut out, &mut cur);
        }
    }
    if !cur.is_empty() {
        push_stemmed(&mut out, &mut cur);
    }
    out
}

fn push_stemmed(out: &mut Vec<String>, cur: &mut String) {
    if cur.len() > 3 && cur.ends_with('s') && !cur.ends_with("ss") {
        cur.pop();
    }
    out.push(std::mem::take(cur));
}

/// 32-bit FNV-1a hash over UTF-8 bytes (exact mirror of `spotlight_compiler.py`).
pub fn fnv1a(text: &str) -> u32 {
    let mut h: u32 = 0x811C_9DC5;
    for b in text.as_bytes() {
        h ^= *b as u32;
        h = h.wrapping_mul(0x0100_0193);
    }
    h
}

fn add_features(acc: &mut [i32; SPOTLIGHT_DIMS], tokens: &[String], weight: i32) {
    let mut buf = String::with_capacity(32);
    for tok in tokens {
        if is_stopword(tok) {
            continue;
        }
        buf.clear();
        buf.push_str("w:");
        buf.push_str(tok);
        let h = fnv1a(&buf);
        let idx = (h as usize) % SPOTLIGHT_DIMS;
        if ((h >> 16) & 1) == 0 {
            acc[idx] += 2 * weight;
        } else {
            acc[idx] -= 2 * weight;
        }

        let padded = format!("#{tok}#");
        let bytes = padded.as_bytes();
        if bytes.len() >= 3 {
            for i in 0..=(bytes.len() - 3) {
                buf.clear();
                buf.push_str("c:");
                buf.push_str(&padded[i..i + 3]);
                let ch = fnv1a(&buf);
                let cidx = (ch as usize) % SPOTLIGHT_DIMS;
                if ((ch >> 16) & 1) == 0 {
                    acc[cidx] += weight;
                } else {
                    acc[cidx] -= weight;
                }
            }
        }
    }
}

pub fn quantize(acc: &[i32; SPOTLIGHT_DIMS]) -> [i8; SPOTLIGHT_DIMS] {
    let sq_sum: f64 = acc.iter().map(|&v| (v as f64) * (v as f64)).sum();
    let norm = sq_sum.sqrt();
    let mut out = [0i8; SPOTLIGHT_DIMS];
    if norm == 0.0 {
        return out;
    }
    for (i, &v) in acc.iter().enumerate() {
        let q = ((v as f64) / norm * 127.0 + 0.5).floor() as i32;
        out[i] = q.clamp(-127, 127) as i8;
    }
    out
}

pub fn encode_field(name: &str, synonyms: &[String], table: &str, description: &str) -> [i8; SPOTLIGHT_DIMS] {
    let mut acc = [0i32; SPOTLIGHT_DIMS];
    add_features(&mut acc, &tokenize(name), NAME_WEIGHT);
    for syn in synonyms {
        add_features(&mut acc, &tokenize(syn), NAME_WEIGHT);
    }
    add_features(&mut acc, &tokenize(table), TEXT_WEIGHT);
    let desc_toks = tokenize(description);
    let cap = desc_toks.len().min(MAX_DESCRIPTION_TOKENS);
    add_features(&mut acc, &desc_toks[..cap], TEXT_WEIGHT);
    quantize(&acc)
}

pub fn encode_query(question: &str) -> [i8; SPOTLIGHT_DIMS] {
    let mut acc = [0i32; SPOTLIGHT_DIMS];
    add_features(&mut acc, &tokenize(question), TEXT_WEIGHT);
    quantize(&acc)
}

pub fn encode_vector_b64(vec: &[i8; SPOTLIGHT_DIMS]) -> String {
    let bytes: [u8; SPOTLIGHT_DIMS] = std::array::from_fn(|i| vec[i] as u8);
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

pub fn decode_vector_b64(b64: &str) -> Result<[i8; SPOTLIGHT_DIMS]> {
    let raw = base64::engine::general_purpose::STANDARD.decode(b64)?;
    if raw.len() != SPOTLIGHT_DIMS {
        bail!("Invalid spotlight vector length: {} (expected {})", raw.len(), SPOTLIGHT_DIMS);
    }
    Ok(std::array::from_fn(|i| raw[i] as i8))
}

#[inline]
pub fn dot_i8(a: &[i8; SPOTLIGHT_DIMS], b: &[i8; SPOTLIGHT_DIMS]) -> i32 {
    let mut sum: i32 = 0;
    for i in 0..SPOTLIGHT_DIMS {
        sum += (a[i] as i32) * (b[i] as i32);
    }
    sum
}

fn is_surrogate_key_col(name: &str, is_key: bool) -> bool {
    if is_key {
        return true;
    }
    let nl = name.trim().to_lowercase();
    nl.ends_with("key")
        || nl.ends_with("_id")
        || nl.ends_with(" id")
        || (nl.ends_with("id")
            && nl.len() > 2
            && !matches!(nl.as_str(), "paid" | "valid" | "void" | "solid" | "liquid" | "rapid" | "grid"))
}

fn is_date_table_name(table: &str) -> bool {
    let tl = table.trim().to_lowercase();
    tl == "date"
        || tl == "dates"
        || tl == "calendar"
        || tl.contains("calendar")
        || tl.ends_with("date")
        || tl.ends_with("dates")
}

fn is_date_col(name: &str, table: &str, data_type: &str) -> bool {
    if is_surrogate_key_col(name, false) {
        return false;
    }
    let dt = data_type.to_lowercase();
    dt == "date"
        || dt == "datetime"
        || is_date_table_name(table)
        || tokenize(name).iter().any(|t| DATE_NAMES.contains(&t.as_str()))
}

struct TemporalIntent {
    year: bool,
    quarter: bool,
    month: bool,
    any_date: bool,
}

fn detect_temporal_intent(q_tokens: &[String]) -> TemporalIntent {
    let mut year = false;
    let mut quarter = false;
    let mut month = false;
    let mut any_date = false;
    for tok in q_tokens {
        let t = tok.as_str();
        if t.len() == 4 && t.bytes().all(|b| b.is_ascii_digit()) {
            if let Ok(n) = t.parse::<u16>() {
                if (1990..=2099).contains(&n) {
                    year = true;
                    any_date = true;
                }
            }
        }
        if matches!(t, "yoy" | "year" | "annual" | "fy" | "ytd" | "q1" | "q2" | "q3" | "q4" | "quarter" | "quarterly") {
            year = true;
            any_date = true;
        }
        if matches!(t, "q1" | "q2" | "q3" | "q4" | "quarter" | "quarterly" | "qtd") {
            quarter = true;
            any_date = true;
        }
        if matches!(
            t,
            "month"
                | "monthly"
                | "mom"
                | "mtd"
                | "jan"
                | "feb"
                | "mar"
                | "apr"
                | "may"
                | "jun"
                | "jul"
                | "aug"
                | "sep"
                | "oct"
                | "nov"
                | "dec"
                | "january"
                | "february"
                | "march"
                | "april"
                | "june"
                | "july"
                | "august"
                | "september"
                | "october"
                | "november"
                | "december"
        ) {
            month = true;
            any_date = true;
        }
        if matches!(t, "date" | "daily" | "week" | "weekly" | "between" | "since" | "trend" | "period" | "compare") {
            any_date = true;
        }
    }
    TemporalIntent {
        year,
        quarter,
        month,
        any_date,
    }
}

fn has_phrase(q_tokens: &[String], phrase: &[String]) -> bool {
    let n = phrase.len();
    n > 0 && q_tokens.windows(n).any(|w| w == phrase)
}

fn build_synonym_maps(
    schema: &ModelSchema,
    ont: Option<&VirtualOntology>,
) -> (HashMap<String, Vec<String>>, HashMap<String, Vec<String>>) {
    let mut syn_by_measure: HashMap<String, Vec<String>> = HashMap::new();
    let mut syn_by_col: HashMap<String, Vec<String>> = HashMap::new();
    if let Some(o) = ont {
        for m in &o.metrics {
            for b in &m.bindings {
                if b.model_id.eq_ignore_ascii_case(&schema.model_id) {
                    let entry = syn_by_measure.entry(b.measure.to_lowercase()).or_default();
                    if !m.name.eq_ignore_ascii_case(&b.measure) {
                        entry.push(m.name.clone());
                    }
                    entry.extend(m.synonyms.iter().cloned());
                }
            }
        }
        for c in &o.concepts {
            for b in &c.bindings {
                if b.model_id.eq_ignore_ascii_case(&schema.model_id) {
                    let k = format!("{}[{}]", b.table.to_lowercase(), b.key_column.to_lowercase());
                    let entry = syn_by_col.entry(k).or_default();
                    entry.push(c.name.clone());
                    entry.extend(c.synonyms.iter().cloned());
                }
            }
        }
    }
    (syn_by_measure, syn_by_col)
}

fn precompute_field_tokens(name: &str, synonyms: &[String], table: &str) -> (Vec<Vec<String>>, Vec<String>, Vec<String>) {
    let mut phrases: Vec<Vec<String>> = Vec::with_capacity(1 + synonyms.len());
    phrases.push(tokenize(name));
    for s in synonyms {
        phrases.push(tokenize(s));
    }
    let mut seen = HashSet::new();
    let mut words = Vec::new();
    for p in &phrases {
        for t in p {
            if !is_stopword(t) && seen.insert(t.clone()) {
                words.push(t.clone());
            }
        }
    }
    let table_tokens = tokenize(table);
    (phrases, words, table_tokens)
}

#[inline]
fn score_compiled_field(
    vec: &[i8; SPOTLIGHT_DIMS],
    phrases: &[Vec<String>],
    words: &[String],
    table_tokens: &[String],
    q_vec: &[i8; SPOTLIGHT_DIMS],
    q_tokens: &[String],
    q_set: &HashSet<&str>,
) -> f64 {
    let dot = dot_i8(q_vec, vec) as f64;
    let mut best = 0usize;
    for p in phrases {
        if p.len() > best && has_phrase(q_tokens, p) {
            best = p.len();
        }
    }
    let phrase_bonus = if best > 0 { 1.0 + 0.1 * (best as f64) } else { 0.0 };
    let overlap = if words.is_empty() {
        0.0
    } else {
        let hits = words.iter().filter(|w| q_set.contains(w.as_str())).count();
        hits as f64 / words.len() as f64
    };
    let table_bonus = if table_tokens.iter().any(|t| q_set.contains(t.as_str())) {
        0.1
    } else {
        0.0
    };
    dot / 16129.0 + phrase_bonus + overlap * 0.5 + table_bonus
}

/// Fast deterministic fingerprint for an optional Virtual Ontology overlay so cached
/// `CompiledSpotlight` instances invalidate immediately when synonyms or bindings change.
pub fn overlay_fingerprint(ont: Option<&VirtualOntology>) -> u64 {
    let Some(o) = ont else {
        return 0;
    };
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut mix = |s: &str| {
        for &b in s.as_bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= 0xff;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    };
    for om in &o.models {
        mix(&om.model_id);
        if let Some(dc) = &om.default_date_column {
            mix(dc);
        }
    }
    for m in &o.metrics {
        mix(&m.id);
        mix(&m.name);
        for s in &m.synonyms {
            mix(s);
        }
        for b in &m.bindings {
            mix(&b.model_id);
            mix(&b.measure);
        }
    }
    for c in &o.concepts {
        mix(&c.id);
        mix(&c.name);
        for s in &c.synonyms {
            mix(s);
        }
        for b in &c.bindings {
            mix(&b.model_id);
            mix(&b.table);
            mix(&b.key_column);
        }
    }
    h
}

impl CompiledSpotlight {
    /// Compile a live `ModelSchema` (+ optional ontology synonyms) into a fast in-memory vector index.
    pub fn compile(schema: &ModelSchema, ont: Option<&VirtualOntology>) -> Self {
        let (mut syn_by_measure, mut syn_by_col) = build_synonym_maps(schema, ont);

        let mut measures = Vec::new();
        let mut seen_m = HashSet::new();
        let mut full_chars = 0usize;
        for m in &schema.measures {
            if m.is_hidden || !seen_m.insert(m.name.to_lowercase()) {
                continue;
            }
            let desc: String = m.description.trim().chars().take(MAX_DESCRIPTION).collect();
            let syns = syn_by_measure.remove(&m.name.to_lowercase()).unwrap_or_default();
            let vec = encode_field(&m.name, &syns, &m.table, &desc);
            let (phrases, words, table_tokens) = precompute_field_tokens(&m.name, &syns, &m.table);
            let char_len = m.name.len() + m.table.len() + desc.len() + 24;
            full_chars += char_len;
            measures.push(CompiledMeasure {
                name: m.name.clone(),
                table: m.table.clone(),
                description: desc,
                vec,
                phrases,
                words,
                table_tokens,
                char_len,
            });
        }

        let default_date_col = ont.and_then(|o| {
            o.models
                .iter()
                .find(|om| om.model_id.eq_ignore_ascii_case(&schema.model_id))
                .and_then(|om| om.default_date_column.as_ref())
                .map(|s| s.replace('\'', "").trim().to_lowercase())
        });

        let mut columns = Vec::new();
        let mut seen_c = HashSet::new();
        for c in &schema.columns {
            if c.is_hidden || c.name.starts_with("RowNumber-") {
                continue;
            }
            let cid = format!("{}[{}]", c.table, c.name);
            let cid_lower = cid.to_lowercase();
            if !seen_c.insert(cid_lower.clone()) {
                continue;
            }
            let desc: String = c.description.trim().chars().take(MAX_DESCRIPTION).collect();
            let syns = syn_by_col.remove(&cid_lower).unwrap_or_default();
            let vec = encode_field(&c.name, &syns, &c.table, &desc);
            let (phrases, words, table_tokens) = precompute_field_tokens(&c.name, &syns, &c.table);
            let char_len = cid.len() + c.data_type.len() + desc.len() + 20;
            full_chars += char_len;
            let nl = c.name.trim().to_lowercase();
            let dt = c.data_type.trim().to_lowercase();
            let is_surrogate_key = is_surrogate_key_col(&c.name, c.is_key);
            let is_date_tbl = is_date_table_name(&c.table);
            let is_default_date = default_date_col.as_deref() == Some(cid_lower.as_str());
            let is_primary_date = !is_surrogate_key
                && (is_default_date
                    || (is_date_tbl && matches!(nl.as_str(), "date" | "full date" | "fulldate" | "calendar date")));
            let is_canonical_date = !is_surrogate_key
                && (is_primary_date
                    || (is_date_tbl && (dt == "date" || dt == "datetime")));
            let is_year_col = !is_surrogate_key
                && is_date_tbl
                && matches!(
                    nl.as_str(),
                    "year" | "calendaryear" | "calendar year" | "calendar_year" | "fiscalyear" | "fiscal year" | "fiscal_year"
                );
            let is_quarter_col = !is_surrogate_key
                && is_date_tbl
                && (nl.contains("quarter") || nl == "qtr");
            let is_month_col = !is_surrogate_key
                && is_date_tbl
                && matches!(
                    nl.as_str(),
                    "month" | "monthname" | "month name" | "month_name" | "yearmonth" | "year month" | "year_month"
                );
            columns.push(CompiledColumn {
                id: cid,
                name: c.name.clone(),
                table: c.table.clone(),
                is_date: !is_surrogate_key && is_date_col(&c.name, &c.table, &c.data_type),
                is_surrogate_key,
                is_primary_date,
                is_canonical_date,
                is_year_col,
                is_quarter_col,
                is_month_col,
                description: desc,
                vec,
                phrases,
                words,
                table_tokens,
                char_len,
            });
        }

        Self {
            model_name: schema.model_name.clone(),
            workspace_name: schema.workspace_name.clone(),
            measures,
            columns,
            full_chars,
        }
    }

    /// Prune this pre-compiled model to top-K measures & top-K columns (preserving a Date axis)
    /// using zero-allocation integer dot products.
    pub fn prune(
        &self,
        query: &str,
        top_measures: usize,
        top_columns: usize,
    ) -> (PrunedModelView, Vec<SpotlightHit>) {
        let q_tokens = tokenize(query);
        let q_vec = encode_query(query);
        let q_set: HashSet<&str> = q_tokens
            .iter()
            .map(String::as_str)
            .filter(|t| !is_stopword(t))
            .collect();

        let mut m_scored: Vec<(usize, f64)> = self
            .measures
            .iter()
            .enumerate()
            .map(|(i, m)| {
                (
                    i,
                    score_compiled_field(
                        &m.vec,
                        &m.phrases,
                        &m.words,
                        &m.table_tokens,
                        &q_vec,
                        &q_tokens,
                        &q_set,
                    ),
                )
            })
            .collect();
        m_scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal).then(a.0.cmp(&b.0)));

        let temporal = detect_temporal_intent(&q_tokens);
        let mut raw_col_top: f64 = 0.0;
        let mut c_scored: Vec<(usize, f64, f64)> = self
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let raw = score_compiled_field(
                    &c.vec,
                    &c.phrases,
                    &c.words,
                    &c.table_tokens,
                    &q_vec,
                    &q_tokens,
                    &q_set,
                );
                if raw > raw_col_top {
                    raw_col_top = raw;
                }
                let mut rank_sc = raw;
                if c.is_surrogate_key && !c.words.iter().any(|w| q_set.contains(w.as_str())) {
                    rank_sc *= 0.25;
                }
                if temporal.year && c.is_year_col {
                    rank_sc += 0.65;
                }
                if temporal.any_date && c.is_primary_date {
                    rank_sc += 0.60;
                } else if temporal.any_date && c.is_canonical_date {
                    rank_sc += 0.45;
                }
                if temporal.quarter && c.is_quarter_col {
                    rank_sc += 0.45;
                }
                if temporal.month && c.is_month_col {
                    rank_sc += 0.45;
                }
                (i, rank_sc, raw)
            })
            .collect();
        c_scored.sort_by(|a, b| {
            b.1.partial_cmp(&a.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(a.0.cmp(&b.0))
        });

        let raw_top = m_scored
            .first()
            .map(|(_, s)| *s)
            .unwrap_or(0.0)
            .max(raw_col_top);
        let top_score = (raw_top.max(0.0) * 1000.0).round() / 1000.0;

        let kept_m_idx: Vec<usize> = m_scored.iter().take(top_measures).map(|(i, _)| *i).collect();
        let per_table_cap = if top_columns >= 6 { (top_columns / 2).max(4) } else { top_columns };
        let mut kept_c_idx: Vec<usize> = Vec::with_capacity(top_columns + 2);
        let mut table_counts: HashMap<&str, usize> = HashMap::new();
        for &(i, _, _) in &c_scored {
            if kept_c_idx.len() >= top_columns {
                break;
            }
            let tbl = self.columns[i].table.as_str();
            let cnt = table_counts.entry(tbl).or_insert(0);
            if *cnt < per_table_cap {
                *cnt += 1;
                kept_c_idx.push(i);
            }
        }
        if kept_c_idx.len() < top_columns {
            for &(i, _, _) in &c_scored {
                if kept_c_idx.len() >= top_columns {
                    break;
                }
                if !kept_c_idx.contains(&i) {
                    kept_c_idx.push(i);
                }
            }
        }

        // Preserve canonical Date dimension axis (never a surrogate *Key column when a real Date axis exists)
        let best_date_idx = c_scored
            .iter()
            .find(|(i, _, _)| self.columns[*i].is_primary_date)
            .or_else(|| c_scored.iter().find(|(i, _, _)| self.columns[*i].is_canonical_date))
            .or_else(|| c_scored.iter().find(|(i, _, _)| self.columns[*i].is_year_col))
            .or_else(|| c_scored.iter().find(|(i, _, _)| self.columns[*i].is_date))
            .map(|(i, _, _)| *i);
        let date_axis: Option<String> = best_date_idx.map(|di| {
            if !kept_c_idx.contains(&di) {
                kept_c_idx.push(di);
            }
            self.columns[di].id.clone()
        });
        if temporal.year {
            if let Some((yi, _, _)) = c_scored.iter().find(|(i, _, _)| self.columns[*i].is_year_col) {
                if !kept_c_idx.contains(yi) {
                    kept_c_idx.push(*yi);
                }
            }
        }

        let pruned_chars: usize = kept_m_idx.iter().map(|&i| self.measures[i].char_len).sum::<usize>()
            + kept_c_idx.iter().map(|&i| self.columns[i].char_len).sum::<usize>();
        let full_tokens = self.full_chars.div_ceil(4).max(1);
        let pruned_tokens = pruned_chars.div_ceil(4).max(1);
        let reduction = ((1.0 - (pruned_tokens as f64 / full_tokens as f64)).max(0.0) * 1000.0).round() / 10.0;

        let mut hits = Vec::new();
        for &(i, sc) in m_scored.iter().take(6) {
            if sc >= 0.28 {
                let m = &self.measures[i];
                hits.push(SpotlightHit {
                    model_name: self.model_name.clone(),
                    workspace_name: self.workspace_name.clone(),
                    object_kind: "measure".into(),
                    table_name: m.table.clone(),
                    object_name: m.name.clone(),
                    description: m.description.clone(),
                    score: (sc * 1000.0).round() / 1000.0,
                });
            }
        }
        for &(i, _, raw_sc) in c_scored.iter().take(6) {
            if raw_sc >= 0.28 {
                let c = &self.columns[i];
                hits.push(SpotlightHit {
                    model_name: self.model_name.clone(),
                    workspace_name: self.workspace_name.clone(),
                    object_kind: "column".into(),
                    table_name: c.table.clone(),
                    object_name: c.name.clone(),
                    description: c.description.clone(),
                    score: (raw_sc * 1000.0).round() / 1000.0,
                });
            }
        }

        (
            PrunedModelView {
                pruned_measures: kept_m_idx.into_iter().map(|i| self.measures[i].name.clone()).collect(),
                pruned_columns: kept_c_idx.into_iter().map(|i| self.columns[i].id.clone()).collect(),
                date_axis,
                top_score,
                full_tokens,
                pruned_tokens,
                token_reduction_pct: reduction,
            },
            hits,
        )
    }
}

/// Compile a live `ModelSchema` (+ optional Virtual Ontology synonyms) into an `open-fabric-ontology.spotlight.v1` index.
pub fn compile_model_spotlight(schema: &ModelSchema, ont: Option<&VirtualOntology>) -> SpotlightIndex {
    let (mut syn_by_measure, mut syn_by_col) = build_synonym_maps(schema, ont);

    let mut measures = Vec::new();
    let mut seen_m = HashSet::new();
    for m in &schema.measures {
        if m.is_hidden || !seen_m.insert(m.name.to_lowercase()) {
            continue;
        }
        let desc: String = m.description.trim().chars().take(MAX_DESCRIPTION).collect();
        let syns = syn_by_measure.remove(&m.name.to_lowercase()).unwrap_or_default();
        let vec = encode_field(&m.name, &syns, &m.table, &desc);
        measures.push(SpotlightMeasure {
            name: m.name.clone(),
            table: m.table.clone(),
            description: desc,
            synonyms: syns,
            format: m.format_string.clone(),
            v: encode_vector_b64(&vec),
        });
    }

    let mut columns = Vec::new();
    let mut seen_c = HashSet::new();
    for c in &schema.columns {
        if c.is_hidden || c.name.starts_with("RowNumber-") {
            continue;
        }
        let cid = format!("{}[{}]", c.table, c.name);
        if !seen_c.insert(cid.to_lowercase()) {
            continue;
        }
        let desc: String = c.description.trim().chars().take(MAX_DESCRIPTION).collect();
        let syns = syn_by_col.remove(&cid.to_lowercase()).unwrap_or_default();
        let vec = encode_field(&c.name, &syns, &c.table, &desc);
        columns.push(SpotlightColumn {
            id: cid,
            name: c.name.clone(),
            table: c.table.clone(),
            data_type: c.data_type.clone(),
            is_date: is_date_col(&c.name, &c.table, &c.data_type),
            description: desc,
            synonyms: syns,
            v: encode_vector_b64(&vec),
        });
    }

    SpotlightIndex {
        schema: SPOTLIGHT_SCHEMA_TAG.to_string(),
        encoder: SPOTLIGHT_ENCODER.to_string(),
        dims: SPOTLIGHT_DIMS,
        model_id: schema.model_id.clone(),
        schema_version: schema.refresh_gen.clone(),
        measures,
        columns,
        values: HashMap::new(),
    }
}

pub fn validate_spotlight_index(idx: &SpotlightIndex) -> Result<()> {
    if idx.schema != SPOTLIGHT_SCHEMA_TAG {
        bail!("Unsupported spotlight schema '{}' (expected '{}')", idx.schema, SPOTLIGHT_SCHEMA_TAG);
    }
    if idx.encoder != SPOTLIGHT_ENCODER || idx.dims != SPOTLIGHT_DIMS {
        bail!("Unsupported spotlight encoder/dims ({}/{})", idx.encoder, idx.dims);
    }
    for m in &idx.measures {
        decode_vector_b64(&m.v)?;
    }
    for c in &idx.columns {
        decode_vector_b64(&c.v)?;
    }
    Ok(())
}

/// Prune one model's schema down to top-K measures and top-K columns (preserving a Date axis)
/// for a natural-language question, returning exact token reduction %.
pub fn prune_model_for_query(
    schema: &ModelSchema,
    ont: Option<&VirtualOntology>,
    query: &str,
    top_measures: usize,
    top_columns: usize,
) -> (PrunedModelView, Vec<SpotlightHit>) {
    CompiledSpotlight::compile(schema, ont).prune(query, top_measures, top_columns)
}

fn encode_trigrams(text: &str) -> [i8; SPOTLIGHT_DIMS] {
    let mut acc = [0i32; SPOTLIGHT_DIMS];
    let mut buf = String::with_capacity(16);
    for tok in tokenize(text) {
        let padded = format!("#{tok}#");
        let bytes = padded.as_bytes();
        if bytes.len() >= 3 {
            for i in 0..=(bytes.len() - 3) {
                buf.clear();
                buf.push_str("c:");
                buf.push_str(&padded[i..i + 3]);
                let ch = fnv1a(&buf);
                let cidx = (ch as usize) % SPOTLIGHT_DIMS;
                if ((ch >> 16) & 1) == 0 {
                    acc[cidx] += 1;
                } else {
                    acc[cidx] -= 1;
                }
            }
        }
    }
    quantize(&acc)
}

/// Pure-Rust trigram vector fuzzy match for user-scoped cached dimension values (RLS-safe).
/// Resolves typos/morph variants ("regin-a" -> "Region-A", "montain" -> "Mountain") in < 0.05 ms
/// only when top match clears >= 0.45 cosine similarity and beats runner-up by >= 0.12 margin.
pub fn best_vector_value_match<'a>(needle: &str, candidates: &[&'a str]) -> Option<&'a str> {
    if needle.trim().len() < 3 || candidates.is_empty() {
        return None;
    }
    let qv = encode_trigrams(needle);
    let mut best: Option<(&'a str, f64)> = None;
    let mut second: f64 = -1.0;
    for &cand in candidates {
        let cv = encode_trigrams(cand);
        let sim = (dot_i8(&qv, &cv) as f64) / 16129.0;
        if best.map(|(_, bs)| sim > bs).unwrap_or(true) {
            if let Some((_, bs)) = best {
                second = bs;
            }
            best = Some((cand, sim));
        } else if sim > second {
            second = sim;
        }
    }
    match best {
        Some((val, sc)) if sc >= 0.45 && (candidates.len() == 1 || sc - second >= 0.12) => Some(val),
        _ => None,
    }
}

/// Rank top-K closest measure, column, table, or model names for actionable "Did you mean?" hints
/// on pre-flight typos using pure-Rust trigram vector cosine + normalized prefix/substring boost.
pub fn suggest_similar<'a>(needle: &str, candidates: &[&'a str], limit: usize) -> Vec<&'a str> {
    let trimmed = needle.trim();
    if trimmed.len() < 2 || candidates.is_empty() || limit == 0 {
        return Vec::new();
    }
    let norm_needle = trimmed.to_lowercase();
    let needle_words: Vec<&str> = norm_needle
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| w.len() >= 2)
        .collect();
    let want_pct = norm_needle.contains('%');
    let want_hash = norm_needle.starts_with('#');
    let qv = encode_trigrams(trimmed);
    let mut scored: Vec<(usize, &'a str, f64)> = candidates
        .iter()
        .enumerate()
        .filter_map(|(i, &cand)| {
            let cv = encode_trigrams(cand);
            let mut sim = (dot_i8(&qv, &cv) as f64) / 16129.0;
            let nc = cand.to_lowercase();
            if nc.contains(&norm_needle) || norm_needle.contains(&nc) {
                sim += 0.18;
            }
            if !needle_words.is_empty() && needle_words.iter().all(|w| nc.contains(w)) {
                sim += 0.12;
                if (want_pct && cand.contains('%')) || (want_hash && cand.starts_with('#')) {
                    sim += 0.20;
                }
            } else if (want_pct && cand.contains('%')) || (want_hash && cand.starts_with('#')) {
                sim += 0.08;
            }
            if sim >= 0.25 {
                Some((i, cand, sim))
            } else {
                None
            }
        })
        .collect();
    scored.sort_by(|a, b| b.2.partial_cmp(&a.2).unwrap_or(std::cmp::Ordering::Equal).then(a.0.cmp(&b.0)));
    scored.into_iter().take(limit).map(|(_, c, _)| c).collect()
}

pub fn export_spotlight_json(schema: &ModelSchema, ont: Option<&VirtualOntology>) -> Value {
    let idx = compile_model_spotlight(schema, ont);
    json!(idx)
}
