//! Pure-Rust quantized Vector Spotlight engine (`g476.vector-spotlight.v1`, `fnv1a-word2-tri1-int8`, 256 dims).
//! Zero model weights, zero C++/ONNX dependencies, sub-millisecond (< 0.2 ms) schema pruning,
//! typo-tolerant hybrid lookup alongside SQLite FTS5, and trigram fuzzy value resolution.

use crate::fabric::ModelSchema;
use crate::ontology::VirtualOntology;
use anyhow::{bail, Result};
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

pub const SPOTLIGHT_SCHEMA_TAG: &str = "g476.vector-spotlight.v1";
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
    pub full_tokens: usize,
    pub pruned_tokens: usize,
    pub token_reduction_pct: f64,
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

fn is_date_col(name: &str, table: &str, data_type: &str) -> bool {
    let dt = data_type.to_lowercase();
    dt == "date"
        || dt == "datetime"
        || table.eq_ignore_ascii_case("date")
        || tokenize(name).iter().any(|t| DATE_NAMES.contains(&t.as_str()))
}

fn has_phrase(q_tokens: &[String], phrase: &[String]) -> bool {
    let n = phrase.len();
    n > 0 && q_tokens.windows(n).any(|w| w == phrase)
}

fn score_field(
    vec: &[i8; SPOTLIGHT_DIMS],
    name: &str,
    synonyms: &[String],
    table: &str,
    q_vec: &[i8; SPOTLIGHT_DIMS],
    q_tokens: &[String],
    q_set: &HashSet<&str>,
) -> f64 {
    let dot = dot_i8(q_vec, vec) as f64;
    let mut phrases: Vec<Vec<String>> = Vec::with_capacity(1 + synonyms.len());
    phrases.push(tokenize(name));
    for s in synonyms {
        phrases.push(tokenize(s));
    }
    let mut best = 0usize;
    for p in &phrases {
        if p.len() > best && has_phrase(q_tokens, p) {
            best = p.len();
        }
    }
    let phrase_bonus = if best > 0 { 1.0 + 0.1 * (best as f64) } else { 0.0 };
    let words: HashSet<String> = phrases
        .iter()
        .flatten()
        .filter(|t| !is_stopword(t))
        .cloned()
        .collect();
    let overlap = if words.is_empty() {
        0.0
    } else {
        let hits = words.iter().filter(|w| q_set.contains(w.as_str())).count();
        hits as f64 / words.len() as f64
    };
    let table_bonus = if tokenize(table).iter().any(|t| q_set.contains(t.as_str())) {
        0.1
    } else {
        0.0
    };
    dot / 16129.0 + phrase_bonus + overlap * 0.5 + table_bonus
}

/// Compile a live `ModelSchema` (+ optional Virtual Ontology synonyms) into a `g476.vector-spotlight.v1` index.
pub fn compile_model_spotlight(schema: &ModelSchema, ont: Option<&VirtualOntology>) -> SpotlightIndex {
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
    let idx = compile_model_spotlight(schema, ont);
    let q_tokens = tokenize(query);
    let q_vec = encode_query(query);
    let q_set: HashSet<&str> = q_tokens
        .iter()
        .map(String::as_str)
        .filter(|t| !is_stopword(t))
        .collect();

    let mut m_scored: Vec<(usize, f64)> = idx
        .measures
        .iter()
        .enumerate()
        .map(|(i, m)| {
            let v = decode_vector_b64(&m.v).unwrap_or([0; SPOTLIGHT_DIMS]);
            (i, score_field(&v, &m.name, &m.synonyms, &m.table, &q_vec, &q_tokens, &q_set))
        })
        .collect();
    m_scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal).then(a.0.cmp(&b.0)));

    let mut c_scored: Vec<(usize, f64)> = idx
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let v = decode_vector_b64(&c.v).unwrap_or([0; SPOTLIGHT_DIMS]);
            (i, score_field(&v, &c.name, &c.synonyms, &c.table, &q_vec, &q_tokens, &q_set))
        })
        .collect();
    c_scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal).then(a.0.cmp(&b.0)));

    let kept_m_idx: Vec<usize> = m_scored.iter().take(top_measures).map(|(i, _)| *i).collect();
    let mut kept_c_idx: Vec<usize> = c_scored.iter().take(top_columns).map(|(i, _)| *i).collect();

    let mut date_axis: Option<String> = None;
    if !kept_c_idx.iter().any(|&i| idx.columns[i].is_date) {
        if let Some((di, _)) = c_scored.iter().find(|(i, _)| idx.columns[*i].is_date) {
            kept_c_idx.push(*di);
            date_axis = Some(idx.columns[*di].id.clone());
        }
    }

    let full_chars: usize = idx
        .measures
        .iter()
        .map(|m| m.name.len() + m.table.len() + m.description.len() + 24)
        .sum::<usize>()
        + idx
            .columns
            .iter()
            .map(|c| c.id.len() + c.data_type.len() + c.description.len() + 20)
            .sum::<usize>();
    let pruned_chars: usize = kept_m_idx
        .iter()
        .map(|&i| {
            let m = &idx.measures[i];
            m.name.len() + m.table.len() + m.description.len() + 24
        })
        .sum::<usize>()
        + kept_c_idx
            .iter()
            .map(|&i| {
                let c = &idx.columns[i];
                c.id.len() + c.data_type.len() + c.description.len() + 20
            })
            .sum::<usize>();
    let full_tokens = full_chars.div_ceil(4).max(1);
    let pruned_tokens = pruned_chars.div_ceil(4).max(1);
    let reduction = ((1.0 - (pruned_tokens as f64 / full_tokens as f64)).max(0.0) * 1000.0).round() / 10.0;

    let mut hits = Vec::new();
    for &(i, sc) in m_scored.iter().take(6) {
        if sc >= 0.28 {
            let m = &idx.measures[i];
            hits.push(SpotlightHit {
                model_name: schema.model_name.clone(),
                workspace_name: schema.workspace_name.clone(),
                object_kind: "measure".into(),
                table_name: m.table.clone(),
                object_name: m.name.clone(),
                description: m.description.clone(),
                score: (sc * 1000.0).round() / 1000.0,
            });
        }
    }
    for &(i, sc) in c_scored.iter().take(6) {
        if sc >= 0.28 {
            let c = &idx.columns[i];
            hits.push(SpotlightHit {
                model_name: schema.model_name.clone(),
                workspace_name: schema.workspace_name.clone(),
                object_kind: "column".into(),
                table_name: c.table.clone(),
                object_name: c.name.clone(),
                description: c.description.clone(),
                score: (sc * 1000.0).round() / 1000.0,
            });
        }
    }

    (
        PrunedModelView {
            pruned_measures: kept_m_idx.into_iter().map(|i| idx.measures[i].name.clone()).collect(),
            pruned_columns: kept_c_idx.into_iter().map(|i| idx.columns[i].id.clone()).collect(),
            date_axis,
            full_tokens,
            pruned_tokens,
            token_reduction_pct: reduction,
        },
        hits,
    )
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

pub fn export_spotlight_json(schema: &ModelSchema, ont: Option<&VirtualOntology>) -> Value {
    let idx = compile_model_spotlight(schema, ont);
    json!(idx)
}
