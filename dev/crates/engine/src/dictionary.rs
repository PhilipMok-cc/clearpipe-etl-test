//! The data dictionary with what only the engine and past runs can tell: types, and the files and
//! tables that were really read and written.

use std::path::Path;

use anyhow::Result;
use ir::dictionary::{Dictionary, Project};
use ir::{resolve_params, ProjectDefaults};

use crate::runner::{observed, output_types, run_records, stand_ins, RunRecord, Used};

/// Runs of each pipeline that are looked at.
const RUNS: usize = 5;

pub struct Found {
    pub dictionary: Dictionary,
    pub records: Vec<RunRecord>,
    /// Pipelines whose types the engine could not work out, and why.
    pub untyped: Vec<(String, String)>,
}

pub async fn find(root: &Path, env: &str, defaults: &ProjectDefaults) -> Result<Found> {
    let mut project = Project::load(defaults);
    let (mut types, mut untyped) = (Vec::new(), Vec::new());
    for ir in project.pipelines() {
        // Types are a help; a pipeline that cannot be prepared here is still described.
        let found = match resolve_params(root, &ir.param_sets, &ir.params, env, &stand_ins(ir), None) {
            Ok(r) => output_types(ir, &r).await,
            Err(e) => Err(e.into()),
        };
        match found {
            Ok(t) => types.push((ir.id.clone(), t)),
            Err(e) => untyped.push((ir.id.clone(), format!("{e:#}"))),
        }
    }
    for (id, t) in types {
        project.set_types(&id, t);
    }
    let records = run_records(&ir::state_dir(root, env)?, RUNS);
    project.link(&observed(root, &records));
    let mut dictionary = project.dictionary();
    fill_types(&mut dictionary, &records);
    Ok(Found { dictionary, records, untyped })
}

/// Types that no pipeline tells, from the last run that wrote the column.
fn fill_types(found: &mut Dictionary, records: &[RunRecord]) {
    for o in &mut found.outputs {
        let writes = |r: &&RunRecord, u: &&Used| o.writers.iter().any(|w| w.pipeline == r.pipeline && w.node == u.node);
        let used: Vec<&Used> = records.iter().flat_map(|r| r.written.iter().filter(move |u| writes(&r, u))).collect();
        for c in o.columns.iter_mut().filter(|c| c.kind.is_empty()) {
            let seen = used.iter().flat_map(|u| &u.columns).find(|(n, _)| n.eq_ignore_ascii_case(&c.name));
            c.kind = seen.map(|(_, t)| t.clone()).unwrap_or_default();
        }
    }
}
