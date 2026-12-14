// mesodb-core/src/pull.rs

use ahash::{AHashMap, AHashSet};
use arrow::array::StringArray as ArrowStringArray;
use std::collections::{BTreeMap, HashSet};

use crate::{
    ast::{PullAttribute, PullPattern, PullRecursion},
    db::{OutputFormat, WorldView},
    error::MesoError,
    schema::{Cardinality, SchemaMap},
    temporal::{self, ScanFilter},
    types::{AttributeId, EntityId, Value, canonicalize_f64, format_decimal},
};

#[cfg(test)]
#[path = "pull_tests.rs"]
mod tests;

pub const MAX_PULL_DEPTH: usize = 64;

#[derive(Clone, Debug, PartialEq)]
enum PullDocValue {
    Scalar(Value),
    Object(BTreeMap<String, PullDocValue>),
    Many(Vec<PullDocValue>),
}

pub struct PullEngine<'a> {
    pub view: &'a WorldView,
    pub schema: &'a SchemaMap,
    pub format: &'a OutputFormat,
    pub as_of: Option<i64>,
    pub as_of_tx: Option<u64>,
}

impl<'a> PullEngine<'a> {
    pub fn new(
        view: &'a WorldView,
        schema: &'a SchemaMap,
        format: &'a OutputFormat,
        as_of: Option<i64>,
        as_of_tx: Option<u64>,
    ) -> Self {
        Self {
            view,
            schema,
            format,
            as_of,
            as_of_tx,
        }
    }

    pub async fn execute_pull(
        &self,
        entity_ids: &[u64],
        pattern: &PullPattern,
    ) -> Result<ArrowStringArray, MesoError> {
        self.execute_pull_sync(entity_ids, pattern)
    }

    pub fn execute_pull_sync(
        &self,
        entity_ids: &[u64],
        pattern: &PullPattern,
    ) -> Result<ArrowStringArray, MesoError> {
        if *self.format == OutputFormat::Tabular {
            return Err(MesoError::InvalidQuery(
                "Cannot return nested 'pull' data in Tabular format.".into(),
            ));
        }

        if entity_ids.is_empty() {
            return Ok(ArrowStringArray::from(Vec::<String>::new()));
        }

        let many_attrs: AHashSet<AttributeId> = if self.is_time_travel() {
            self.view.schema.many_attribute_ids().into_iter().collect()
        } else {
            AHashSet::new()
        };

        let mut entity_cache: AHashMap<EntityId, Vec<(AttributeId, Value)>> = AHashMap::new();
        self.prefetch_entities(entity_ids, &many_attrs, &mut entity_cache)?;

        let mut results = Vec::with_capacity(entity_ids.len());
        let mut built_docs: AHashMap<EntityId, BTreeMap<String, PullDocValue>> =
            AHashMap::with_capacity(entity_cache.len());

        for &e in entity_ids {
            if !built_docs.contains_key(&e) {
                let mut ancestors = HashSet::new();
                let doc = self.build_entity_doc(
                    e,
                    pattern,
                    0,
                    &mut ancestors,
                    &many_attrs,
                    &mut entity_cache,
                )?;
                built_docs.insert(e, doc);
            }

            let doc = built_docs.get(&e).cloned().unwrap_or_default();
            let doc_val = PullDocValue::Object(doc);

            let serialized = match self.format {
                OutputFormat::Edn => {
                    let mut out = String::new();
                    Self::write_edn(&doc_val, &mut out);
                    out
                }
                OutputFormat::Json | OutputFormat::Arrow => {
                    let mut out = String::new();
                    Self::write_json(&doc_val, &mut out);
                    out
                }
                OutputFormat::Tabular => {
                    return Err(MesoError::InvalidQuery(
                        "Cannot return nested 'pull' data in Tabular format.".into(),
                    ));
                }
            };
            results.push(serialized);
        }

        Ok(ArrowStringArray::from(results))
    }

    #[inline]
    fn is_time_travel(&self) -> bool {
        self.as_of.is_some() || self.as_of_tx.is_some()
    }

    fn prefetch_entities(
        &self,
        e_ids: &[EntityId],
        many_attrs: &AHashSet<AttributeId>,
        cache: &mut AHashMap<EntityId, Vec<(AttributeId, Value)>>,
    ) -> Result<(), MesoError> {
        let mut missing = Vec::new();
        let mut missing_set = AHashSet::new();
        for &e in e_ids {
            if !cache.contains_key(&e) && missing_set.insert(e) {
                missing.push(e);
            }
        }

        if missing.is_empty() {
            return Ok(());
        }

        if !self.is_time_travel() {
            for e in missing {
                let pairs = self.view.now_scan_entity(e)?;
                cache.insert(e, pairs);
            }
            return Ok(());
        }

        if missing.len() <= 16 {
            for e in missing {
                let filter = ScanFilter {
                    entity_id: Some(e),
                    valid_at: self.as_of,
                    as_of_tx: self.as_of_tx,
                    history: false,
                    ..Default::default()
                };
                let rows = temporal::scan_temporal(
                    &self.view.compacted_files,
                    &self.view.volatile_files,
                    &self.view.ram_batches,
                    many_attrs,
                    &filter,
                )?;
                let pairs = rows.into_iter().map(|r| (r.a, r.v)).collect();
                cache.insert(e, pairs);
            }
        } else {
            let mut min_e = u64::MAX;
            let mut max_e = 0u64;
            for &e in &missing {
                min_e = min_e.min(e);
                max_e = max_e.max(e);
                cache.insert(e, Vec::new());
            }

            let filter = ScanFilter {
                entity_range: Some((min_e, max_e)),
                valid_at: self.as_of,
                as_of_tx: self.as_of_tx,
                history: false,
                ..Default::default()
            };
            let rows = temporal::scan_temporal(
                &self.view.compacted_files,
                &self.view.volatile_files,
                &self.view.ram_batches,
                many_attrs,
                &filter,
            )?;

            for row in rows {
                if missing_set.contains(&row.e)
                    && let Some(vec) = cache.get_mut(&row.e)
                {
                    vec.push((row.a, row.v));
                }
            }
        }

        Ok(())
    }

    fn build_entity_doc(
        &self,
        e: EntityId,
        pattern: &PullPattern,
        depth: usize,
        ancestors: &mut HashSet<(u64, usize)>,
        many_attrs: &AHashSet<AttributeId>,
        cache: &mut AHashMap<EntityId, Vec<(AttributeId, Value)>>,
    ) -> Result<BTreeMap<String, PullDocValue>, MesoError> {
        if depth >= MAX_PULL_DEPTH {
            return Ok(BTreeMap::new());
        }

        let pat_key = (e, std::ptr::from_ref(pattern) as usize);
        if !ancestors.insert(pat_key) {
            return Ok(BTreeMap::new());
        }

        let res = (|| {
            if !cache.contains_key(&e) {
                self.prefetch_entities(&[e], many_attrs, cache)?;
            }

            let mut requested_wildcard = false;
            let mut requested_simples: AHashSet<&str> = AHashSet::new();
            let mut requested_maps: AHashMap<&str, &PullPattern> = AHashMap::new();

            for attr in &pattern.0 {
                match attr {
                    PullAttribute::Wildcard => requested_wildcard = true,
                    PullAttribute::Simple(spec) => {
                        requested_simples.insert(spec.ident.as_str());
                    }
                    PullAttribute::Map(spec, PullRecursion::SubPattern(sub)) => {
                        requested_maps.insert(spec.ident.as_str(), sub);
                    }
                    PullAttribute::Map(_, PullRecursion::Bounded(_) | PullRecursion::Unbounded) => {
                    }
                }
            }

            let pairs = cache.get(&e).cloned().unwrap_or_default();

            // Batch-prefetch any referenced child entities before recursing
            if !requested_maps.is_empty() && depth + 1 < MAX_PULL_DEPTH {
                let mut child_ids = Vec::new();
                for &(a_id, ref val) in &pairs {
                    if let Value::Ref(target_e) = val
                        && let Some(meta) = self.schema.get_by_id(a_id)
                        && requested_maps.contains_key(meta.ident.as_str())
                    {
                        child_ids.push(*target_e);
                    }
                }
                if !child_ids.is_empty() {
                    self.prefetch_entities(&child_ids, many_attrs, cache)?;
                }
            }

            let mut doc: BTreeMap<String, PullDocValue> = BTreeMap::new();
            let mut seen_many_refs: AHashMap<AttributeId, AHashSet<EntityId>> = AHashMap::new();

            for (a_id, val) in pairs {
                let Some(attr_meta) = self.schema.get_by_id(a_id) else {
                    continue;
                };
                let ident = attr_meta.ident.as_str();

                if let Some(&sub_pattern) = requested_maps.get(ident) {
                    if let Value::Ref(target_e) = val {
                        if attr_meta.cardinality == Cardinality::Many {
                            if !seen_many_refs.entry(a_id).or_default().insert(target_e) {
                                continue;
                            }
                            let sub_doc = self.build_entity_doc(
                                target_e,
                                sub_pattern,
                                depth + 1,
                                ancestors,
                                many_attrs,
                                cache,
                            )?;
                            let entry = doc
                                .entry(attr_meta.ident.clone())
                                .or_insert_with(|| PullDocValue::Many(Vec::new()));
                            if let PullDocValue::Many(items) = entry {
                                items.push(PullDocValue::Object(sub_doc));
                            }
                        } else {
                            let sub_doc = self.build_entity_doc(
                                target_e,
                                sub_pattern,
                                depth + 1,
                                ancestors,
                                many_attrs,
                                cache,
                            )?;
                            doc.insert(attr_meta.ident.clone(), PullDocValue::Object(sub_doc));
                        }
                    }
                    continue;
                }

                if !requested_wildcard && !requested_simples.contains(ident) {
                    continue;
                }

                let scalar = PullDocValue::Scalar(val);
                if attr_meta.cardinality == Cardinality::Many {
                    let entry = doc
                        .entry(attr_meta.ident.clone())
                        .or_insert_with(|| PullDocValue::Many(Vec::new()));
                    if let PullDocValue::Many(items) = entry
                        && !items.contains(&scalar)
                    {
                        items.push(scalar);
                    }
                } else {
                    doc.insert(attr_meta.ident.clone(), scalar);
                }
            }

            Ok(doc)
        })();

        ancestors.remove(&pat_key);
        res
    }

    fn write_json(val: &PullDocValue, out: &mut String) {
        match val {
            PullDocValue::Scalar(v) => Self::write_json_scalar(v, out),
            PullDocValue::Many(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    Self::write_json(item, out);
                }
                out.push(']');
            }
            PullDocValue::Object(map) => {
                out.push('{');
                for (i, (k, v)) in map.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    let clean_key = k.strip_prefix(':').unwrap_or(k);
                    Self::write_escaped_str(clean_key, true, out);
                    out.push(':');
                    Self::write_json(v, out);
                }
                out.push('}');
            }
        }
    }

    fn write_json_scalar(val: &Value, out: &mut String) {
        match val {
            Value::Boolean(b) => out.push_str(if *b { "true" } else { "false" }),
            Value::Int64(i) => out.push_str(&i.to_string()),
            Value::Ref(r) => out.push_str(&r.to_string()),
            Value::Float64(f) => {
                let cf = canonicalize_f64(*f);
                if cf.is_finite()
                    && let Some(num) = serde_json::Number::from_f64(cf)
                {
                    out.push_str(&num.to_string());
                } else {
                    out.push_str("null");
                }
            }
            Value::String(s) => Self::write_escaped_str(s, true, out),
            Value::Timestamp(us) => out.push_str(&us.to_string()),
            Value::Uuid(u) => {
                out.push('"');
                Self::write_uuid_hex(u, out);
                out.push('"');
            }
            Value::Keyword(k) => Self::write_escaped_str(k, true, out),
            Value::Decimal { mantissa, scale } => {
                out.push('"');
                out.push_str(&format_decimal(*mantissa, *scale));
                out.push('"');
            }
            Value::Bytes(b) => {
                out.push('"');
                Self::write_hex_bytes(b, out);
                out.push('"');
            }
            Value::List(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    Self::write_json_scalar(item, out);
                }
                out.push(']');
            }
        }
    }

    fn write_edn(val: &PullDocValue, out: &mut String) {
        match val {
            PullDocValue::Scalar(v) => Self::write_edn_scalar(v, out),
            PullDocValue::Many(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(' ');
                    }
                    Self::write_edn(item, out);
                }
                out.push(']');
            }
            PullDocValue::Object(map) => {
                out.push('{');
                for (i, (k, v)) in map.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    if k.starts_with(':') {
                        out.push_str(k);
                    } else {
                        out.push(':');
                        out.push_str(k);
                    }
                    out.push(' ');
                    Self::write_edn(v, out);
                }
                out.push('}');
            }
        }
    }

    fn write_edn_scalar(val: &Value, out: &mut String) {
        match val {
            Value::Boolean(b) => out.push_str(if *b { "true" } else { "false" }),
            Value::Int64(i) => out.push_str(&i.to_string()),
            Value::Ref(r) => out.push_str(&r.to_string()),
            Value::Float64(f) => {
                let cf = canonicalize_f64(*f);
                if cf.is_finite() {
                    let s = cf.to_string();
                    out.push_str(&s);
                    if !s.contains('.') && !s.contains('e') && !s.contains('E') {
                        out.push_str(".0");
                    }
                } else {
                    out.push_str("nil");
                }
            }
            Value::String(s) => Self::write_escaped_str(s, false, out),
            Value::Timestamp(us) => {
                out.push_str("#inst \"");
                Self::write_rfc3339_micros(*us, out);
                out.push('"');
            }
            Value::Uuid(u) => {
                out.push_str("#uuid \"");
                Self::write_uuid_hex(u, out);
                out.push('"');
            }
            Value::Keyword(k) => {
                if k.starts_with(':') {
                    out.push_str(k);
                } else {
                    out.push(':');
                    out.push_str(k);
                }
            }
            Value::Decimal { mantissa, scale } => {
                out.push_str(&format_decimal(*mantissa, *scale));
                out.push('M');
            }
            Value::Bytes(b) => {
                out.push_str("#bytes \"");
                Self::write_hex_bytes(b, out);
                out.push('"');
            }
            Value::List(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(' ');
                    }
                    Self::write_edn_scalar(item, out);
                }
                out.push(']');
            }
        }
    }

    fn write_escaped_str(s: &str, json_mode: bool, out: &mut String) {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        out.push('"');
        for ch in s.chars() {
            match ch {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                '\u{0008}' if json_mode => out.push_str("\\b"),
                '\u{000C}' if json_mode => out.push_str("\\f"),
                c if (c as u32) < 0x20 => {
                    let v = c as u32;
                    out.push_str("\\u00");
                    out.push(HEX[((v >> 4) & 0xF) as usize] as char);
                    out.push(HEX[(v & 0xF) as usize] as char);
                }
                c => out.push(c),
            }
        }
        out.push('"');
    }

    fn write_uuid_hex(u: &[u8; 16], out: &mut String) {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for (idx, &b) in u.iter().enumerate() {
            if idx == 4 || idx == 6 || idx == 8 || idx == 10 {
                out.push('-');
            }
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }

    fn write_hex_bytes(bytes: &[u8], out: &mut String) {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for &b in bytes {
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }

    /// Formats microsecond Unix timestamps into exact UTC RFC3339 (`YYYY-MM-DDTHH:MM:SS.ffffffZ`).
    fn write_rfc3339_micros(us: i64, out: &mut String) {
        let secs = us.div_euclid(1_000_000);
        let micros = us.rem_euclid(1_000_000);

        let days = secs.div_euclid(86_400);
        let sec_of_day = secs.rem_euclid(86_400);

        let hour = sec_of_day / 3_600;
        let min = (sec_of_day % 3_600) / 60;
        let sec = sec_of_day % 60;

        // Howard Hinnant's civil-from-days algorithm
        let z = days + 719_468;
        let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
        let doe = (z - era * 146_097) as u64;
        let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
        let y = (yoe as i64) + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let day = doy - (153 * mp + 2) / 5 + 1;
        let month = if mp < 10 { mp + 3 } else { mp - 9 };
        let year = if month <= 2 { y + 1 } else { y };

        use std::fmt::Write;
        if (0..=9999).contains(&year) {
            let _ = write!(
                out,
                "{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}.{micros:06}Z"
            );
        } else {
            let _ = write!(
                out,
                "{year:+05}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}.{micros:06}Z"
            );
        }
    }
}
