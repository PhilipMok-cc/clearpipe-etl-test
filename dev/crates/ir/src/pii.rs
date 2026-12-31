use std::collections::{HashMap, HashSet};

use crate::compiler::{PipelineIR, StageKind};
use crate::lineage::{lineage, Column};
use crate::sql_columns::Seen;

/// Added to a right-hand column of a join or lookup whose name is already taken.
pub const RIGHT_SUFFIX: &str = "_right";

/// PII lineage propagation report across every stage and output port in a pipeline.
#[derive(Debug, Clone, Default)]
pub struct PiiLineageReport {
    pub enabled: bool,
    /// Raw (unprotected) PII columns keyed by canonical `stage_id` or `stage_id.port`.
    pub stage_pii: HashMap<String, HashSet<String>>,
    /// Source stages that originate PII fields declared in `[schema]`.
    pub pii_sources: HashSet<String>,
    /// Stages or output ports whose PII was protected via `pii_policy = "tokenize" | "mask"`.
    pub protected_ports: HashMap<String, String>,
}

impl PiiLineageReport {
    /// Return raw PII-tainted columns for a stage or port (`stage.port` or `stage_port`), falling back
    /// to the root stage id only if no explicit port key exists.
    pub fn columns_for(&self, target: &str) -> HashSet<String> {
        if let Some(cols) = self.stage_pii.get(target) {
            return cols.clone();
        }
        // Normalize `stage_port` lookups (used by SQL table names) against canonical `stage.port` keys.
        if !target.contains('.') {
            if let Some(found) = self.stage_pii.iter().find_map(|(k, v)| {
                if k.contains('.') && k.replace('.', "_") == target {
                    Some(v.clone())
                } else {
                    None
                }
            }) {
                return found;
            }
        }
        let root = target.split('.').next().unwrap_or(target);
        self.stage_pii.get(root).cloned().unwrap_or_default()
    }

    /// Return the protection policy (`"tokenize"` / `"mask"`) applied to a stage or port, if any.
    pub fn protection_for(&self, target: &str) -> Option<&str> {
        if let Some(p) = self.protected_ports.get(target) {
            return Some(p.as_str());
        }
        if !target.contains('.') {
            if let Some(p) = self.protected_ports.iter().find_map(|(k, v)| {
                if k.contains('.') && k.replace('.', "_") == target {
                    Some(v.as_str())
                } else {
                    None
                }
            }) {
                return Some(p);
            }
        }
        let root = target.split('.').next().unwrap_or(target);
        self.protected_ports.get(root).map(|s| s.as_str())
    }
}

/// Analyze PII column taint propagation forward along the compiled DAG.
///
/// Honors `ir.defaults.pii_propagation` (defaults to `true` per ClearPipe banking rules).
/// Wrapping an expression in `mask_pii(...)`, `tokenize_pii(...)`, or `hash_pii(...)`, OR setting
/// `pii_policy = "tokenize" | "mask"` on a `transform.map` output port clears raw PII taint and
/// records the protection method in `protected_ports`.
pub fn analyze_pii_lineage(ir: &PipelineIR) -> PiiLineageReport {
    if !ir.defaults.pii_propagation {
        return PiiLineageReport {
            enabled: false,
            stage_pii: HashMap::new(),
            pii_sources: HashSet::new(),
            protected_ports: HashMap::new(),
        };
    }

    let lineage = lineage(ir);
    let mut stage_pii: HashMap<String, HashSet<String>> = HashMap::new();
    let mut pii_sources: HashSet<String> = HashSet::new();
    let mut protected_ports: HashMap<String, String> = HashMap::new();
    for stage_id in &ir.topo_order {
        let Some(node) = ir.stages.get(stage_id) else { continue };
        let of_stage = |k: &str| k == stage_id || k.strip_prefix(stage_id.as_str()).is_some_and(|r| r.starts_with('.'));
        let mut all: HashSet<String> = HashSet::new();
        let mut whole = false;
        for (key, port) in lineage.ports.range(stage_id.clone()..).take_while(|(k, _)| k.starts_with(stage_id.as_str())).filter(|(k, _)| of_stage(k)) {
            whole |= key == stage_id;
            if let Some(policy) = &port.policy {
                protected_ports.insert(key.clone(), policy.clone());
                stage_pii.insert(key.clone(), HashSet::new());
                continue;
            }
            let tainted = |place: &str, column: &str| lookup_pii(&stage_pii, place).is_some_and(|c| c.iter().any(|t| t.eq_ignore_ascii_case(column)));
            let holds = |c: &Column| {
                c.pii
                    || c.from.iter().any(|((place, column), seen)| *seen == Seen::Raw && tainted(place, column))
                    || c.same_as.iter().any(|(place, column)| tainted(place, column))
            };
            let cols: HashSet<String> = port.columns.iter().filter(|c| holds(c)).map(|c| c.name.clone()).collect();
            if !cols.is_empty() {
                if node.kind.is_source() {
                    pii_sources.insert(stage_id.clone());
                }
                if !key.ends_with(".reject") {
                    all.extend(cols.iter().cloned());
                }
                stage_pii.insert(key.clone(), cols);
            }
        }
        // An output without personal data must not be taken for the whole node.
        for key in lineage.ports.range(stage_id.clone()..).map(|(k, _)| k).take_while(|k| k.starts_with(stage_id.as_str())).filter(|k| *k != stage_id && of_stage(k)) {
            if stage_pii.contains_key(stage_id) || !all.is_empty() {
                stage_pii.entry(key.clone()).or_default();
            }
        }
        // By its own name a node stands for all its outputs.
        if !whole && !all.is_empty() {
            stage_pii.insert(stage_id.clone(), all);
        }
        let passes_on = node.kind.is_sink()
            || matches!(node.kind, StageKind::TransformDedup { .. } | StageKind::TransformScd2 { .. } | StageKind::TransformFsm { .. });
        if let (true, [(_, input)]) = (passes_on, node.kind.inputs().as_slice()) {
            if let Some(how) = lookup_protection(&protected_ports, input) {
                protected_ports.insert(stage_id.clone(), how);
                stage_pii.insert(stage_id.clone(), HashSet::new());
            }
        }
    }

    // What a subflow gives goes by the names in the pipeline's own file too.
    for (name, actual) in &ir.aliases {
        let root = actual.split('.').next().unwrap_or(actual);
        if let Some(cols) = stage_pii.get(actual).or_else(|| stage_pii.get(root)).cloned() {
            stage_pii.insert(name.clone(), cols);
        }
        if let Some(how) = protected_ports.get(actual).cloned() {
            protected_ports.insert(name.clone(), how);
        }
    }

    PiiLineageReport {
        enabled: true,
        stage_pii,
        pii_sources,
        protected_ports,
    }
}

fn lookup_pii(map: &HashMap<String, HashSet<String>>, src_ref: &str) -> Option<HashSet<String>> {
    if let Some(c) = map.get(src_ref) {
        return Some(c.clone());
    }
    if !src_ref.contains('.') {
        if let Some(found) = map.iter().find_map(|(k, v)| {
            if k.contains('.') && k.replace('.', "_") == src_ref {
                Some(v.clone())
            } else {
                None
            }
        }) {
            return Some(found);
        }
    }
    let root = src_ref.split('.').next().unwrap_or(src_ref);
    map.get(root).cloned()
}

fn lookup_protection(map: &HashMap<String, String>, src_ref: &str) -> Option<String> {
    if let Some(p) = map.get(src_ref) {
        return Some(p.clone());
    }
    if !src_ref.contains('.') {
        if let Some(p) = map.iter().find_map(|(k, v)| {
            if k.contains('.') && k.replace('.', "_") == src_ref {
                Some(v.clone())
            } else {
                None
            }
        }) {
            return Some(p);
        }
    }
    None
}
