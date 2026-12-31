//! How long each node of a run took, and how many rows it gave out.

use std::time::Instant;

use serde::{Deserialize, Serialize};

use super::*;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeTime {
    pub node: String,
    /// With the time to load its table or to send its file, which happens at the end of the run.
    pub ms: u64,
    /// Rows given out or written, all outputs together, without rejected ones. `None` if nobody
    /// counted them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub rejected: u64,
    /// It worked at the same time as this node, whose time includes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub within: Option<String>,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// In the order in which the nodes were computed.
#[derive(Debug, Default)]
pub(super) struct Times(Vec<NodeTime>);

impl Times {
    pub fn add(&mut self, t: NodeTime) {
        self.0.push(t);
    }

    pub fn of(&mut self, node: &str) -> Option<&mut NodeTime> {
        self.0.iter_mut().find(|t| t.node == node)
    }

    /// Something that a node does after the calculation.
    pub fn later(&mut self, node: &str, since: Instant) {
        let ms = since.elapsed().as_millis() as u64;
        match self.of(node) {
            // From now on it has a time of its own.
            Some(t) => t.ms += ms,
            None => self.add(NodeTime { node: node.to_string(), ms, ..NodeTime::default() }),
        }
    }

    pub fn take(&mut self) -> Vec<NodeTime> {
        std::mem::take(&mut self.0)
    }
}

impl Executor<'_> {
    /// The rows of all outputs of a node, and those it rejected.
    fn rows_given(&self, stage: &StageNode) -> (Option<u64>, u64) {
        let count = |t: &str| self.row_counts.get(t).copied();
        let rejects = format!("{}_reject", stage.id);
        let mut all: HashSet<String> = HashSet::from([stage.id.clone()]);
        for s in self.ir.stages.values() {
            let inputs = s.kind.inputs();
            all.extend(inputs.iter().filter(|(_, i)| i.split('.').next() == Some(stage.id.as_str())).map(|(_, i)| normalize_table_ref(i)));
        }
        all.remove(&rejects);
        let rows = all.iter().filter_map(|t| count(t)).reduce(|a, b| a + b);
        let rejected = self.source_counts.get(&stage.id).map(|c| c.reject_rows).or_else(|| count(&rejects));
        (rows, rejected.unwrap_or(0))
    }

    /// Called when a node is done and its inputs are still there.
    pub(super) fn note_time(&mut self, stage: &StageNode, since: Instant, written: Option<u64>) {
        // A file that was read meanwhile has its counts only now.
        for id in &stage.dependencies {
            let Some(s) = self.ir.stages.get(id).filter(|s| s.kind.is_source()) else { continue };
            let (rows, rejected) = self.rows_given(s);
            let Some(t) = self.out.times.of(id) else { continue };
            if t.rows.is_none() && t.within.is_none() {
                (t.rows, t.rejected, t.within) = (rows, rejected, Some(stage.id.clone()));
            }
        }
        let (rows, rejected) = if stage.kind.is_sink() { (written, 0) } else { self.rows_given(stage) };
        let within = self.alongside.remove(&stage.id);
        self.out.times.add(NodeTime { node: stage.id.clone(), ms: since.elapsed().as_millis() as u64, rows, rejected, within });
    }
}
