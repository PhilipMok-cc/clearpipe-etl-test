//! Which columns could be the key: those whose values are there only once on both sides.

use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::NaiveDate;
use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::record_batch::RecordBatch;
use engine::{EngineConfig, Progress};
use serde::Serialize;

use crate::def::{Def, SIDES};
use crate::parity::{as_text, canonical_text};
use crate::run::Place;

/// Rows of each side that are looked at.
const LOOK: usize = 500_000;
/// Columns that are tried together.
const TOGETHER: usize = 10;

#[derive(Debug, Clone, Default, Serialize)]
pub struct Suggested {
    /// What both sides have, in the order of the old one.
    pub columns: Vec<String>,
    pub only_old: Vec<String>,
    pub only_new: Vec<String>,
    pub old_rows: usize,
    pub new_rows: usize,
    /// Every row was looked at.
    pub whole: bool,
    /// Empty when nothing is there only once.
    pub key: Vec<String>,
    /// Old rows with this key whose key the new side has too.
    pub matched: usize,
}

struct Looked {
    names: Vec<String>,
    /// Hashes of the values, by column.
    values: Vec<Vec<u64>>,
    empty: Vec<bool>,
    amount: Vec<bool>,
    rows: usize,
    whole: bool,
}

pub async fn suggest(p: Place<'_>, def: &Def, day: NaiveDate) -> Result<Suggested> {
    let ir = def.compile(p.defaults)?;
    let resolved = p.resolve(&ir, day)?;
    let mut sides = Vec::new();
    for (id, name) in SIDES.iter().zip(["old", "new"]) {
        let cfg = EngineConfig { progress: Arc::<Progress>::default(), ..EngineConfig::default() };
        let mut l = Looked { names: Vec::new(), values: Vec::new(), empty: Vec::new(), amount: Vec::new(), rows: 0, whole: true };
        let read = Box::pin(engine::read_source(&ir, &resolved, &cfg, id, &mut |b| l.take(b))).await;
        if l.whole {
            read.with_context(|| format!("the {name} side cannot be read"))?;
        }
        sides.push(l);
    }
    let (new, old) = (sides.pop().context("no side")?, sides.pop().context("no side")?);
    let place = |l: &Looked, n: &str| l.names.iter().position(|x| x.eq_ignore_ascii_case(n));
    let skipped = |n: &str| def.skip.iter().any(|s| s.eq_ignore_ascii_case(n));
    let mut out = Suggested {
        columns: old.names.iter().filter(|n| place(&new, n).is_some()).cloned().collect(),
        only_old: old.names.iter().filter(|n| place(&new, n).is_none() && !skipped(n)).cloned().collect(),
        only_new: new.names.iter().filter(|n| place(&old, n).is_none() && !skipped(n)).cloned().collect(),
        old_rows: old.rows,
        new_rows: new.rows,
        whole: old.whole && new.whole,
        ..Suggested::default()
    };
    if old.rows == 0 || new.rows == 0 {
        return Ok(out);
    }
    let pairs: Vec<(usize, usize)> = old
        .names
        .iter()
        .enumerate()
        .filter(|(_, n)| !skipped(n))
        .filter_map(|(i, n)| Some((i, place(&new, n)?)))
        .filter(|(i, j)| !(old.empty[*i] || new.empty[*j] || old.amount[*i] || new.amount[*j]))
        .collect();
    let mut best: Option<(usize, Vec<usize>)> = None;
    let mut consider = |columns: Vec<(usize, usize)>| {
        let (a, b): (Vec<usize>, Vec<usize>) = columns.into_iter().unzip();
        let (Some(x), Some(y)) = (old.once(&a), new.once(&b)) else { return false };
        let matched = x.intersection(&y).count();
        if matched > 0 && best.as_ref().is_none_or(|(m, _)| matched > *m) {
            best = Some((matched, a));
        }
        matched > 0
    };
    let one = pairs.iter().fold(false, |found, c| consider(vec![*c]) | found);
    if !one {
        // The columns with the most different values, first two of them together, then three.
        let mut by: Vec<(usize, (usize, usize))> = pairs.iter().map(|c| (old.values[c.0].iter().collect::<HashSet<_>>().len(), *c)).collect();
        by.sort_by_key(|(n, c)| (std::cmp::Reverse(*n), c.0));
        let mut few: Vec<(usize, usize)> = by.into_iter().filter(|(n, _)| *n > 1).take(TOGETHER).map(|x| x.1).collect();
        few.sort();
        let mut found = false;
        for (i, a) in few.iter().enumerate() {
            for b in &few[i + 1..] {
                found |= consider(vec![*a, *b]);
            }
        }
        if !found {
            for (i, a) in few.iter().enumerate() {
                for (j, b) in few.iter().enumerate().skip(i + 1) {
                    for c in &few[j + 1..] {
                        consider(vec![*a, *b, *c]);
                    }
                }
            }
        }
    }
    if let Some((matched, key)) = best {
        (out.matched, out.key) = (matched, key.into_iter().map(|i| old.names[i].clone()).collect());
    }
    Ok(out)
}

impl Looked {
    fn take(&mut self, b: &RecordBatch) -> Result<()> {
        if self.names.is_empty() {
            self.names = b.schema().fields().iter().map(|f| f.name().clone()).collect();
            let n = self.names.len();
            (self.values, self.empty, self.amount) = (vec![Vec::new(); n], vec![false; n], vec![false; n]);
        }
        let room = LOOK - self.rows;
        let b = as_text(&b.slice(0, b.num_rows().min(room)))?;
        for (i, c) in b.columns().iter().enumerate() {
            let c = c.as_any().downcast_ref::<StringArray>().context("not text")?;
            for r in 0..c.len() {
                let v = if c.is_valid(r) { c.value(r) } else { "" };
                self.empty[i] |= v.is_empty();
                // A number with decimals is not a name for a row.
                self.amount[i] |= v.contains('.') && v.parse::<f64>().is_ok();
                let mut h = DefaultHasher::new();
                canonical_text(v).hash(&mut h);
                self.values[i].push(h.finish());
            }
        }
        self.rows += b.num_rows();
        if self.rows == LOOK {
            self.whole = false;
            anyhow::bail!("enough");
        }
        Ok(())
    }

    /// The values of these columns together, if each is there only once.
    fn once(&self, columns: &[usize]) -> Option<HashSet<u64>> {
        let mut seen = HashSet::with_capacity(self.rows);
        for r in 0..self.rows {
            let mut h = DefaultHasher::new();
            columns.iter().for_each(|c| self.values[*c][r].hash(&mut h));
            if !seen.insert(h.finish()) {
                return None;
            }
        }
        Some(seen)
    }
}
