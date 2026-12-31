//! Totals of earlier loads, for conditions such as `count(*) >= 0.7 * last.count`.
//!
//! One small file for each load that such a condition was judged for:
//! `<state>/loads/<format>/<name without its date>/<date>.json`. It is written after everything
//! else of the run is in place, so a load that failed is never compared with.

use std::collections::BTreeMap;
use std::io::Write;

use chrono::NaiveDate;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use ir::format::FormatFile;
use serde_json::{json, Value};

use super::*;

/// How many loads are kept for each kind of file: more than a year of working days.
const KEPT: usize = 400;

/// SQL literals by the aggregate they are of, such as `sum(balance)`.
pub(super) type Totals = BTreeMap<String, String>;

/// Where the totals of one file go, and those of the load before it.
#[derive(Debug, Clone)]
pub(super) struct Load {
    folder: PathBuf,
    day: NaiveDate,
    file: String,
    pub before: Totals,
}

/// Totals to be written when the run has succeeded.
#[derive(Debug)]
pub(super) struct NewTotals {
    load: Load,
    totals: Totals,
}

impl Load {
    /// `format` is the path of the format without its version. Nothing when the name has no date.
    pub fn find(resolved: &ResolvedParams, format: &str, version: &FormatFile, file: &str) -> Result<Option<Self>> {
        let Some((series, day)) = version.name.as_ref().and_then(|n| n.series(file)) else { return Ok(None) };
        Self::of(resolved, format, &series, day, file).map(Some)
    }

    /// The load of `file` for `day`, of what `series` names in the format or rules at `format`.
    pub fn of(resolved: &ResolvedParams, format: &str, series: &str, day: NaiveDate, file: &str) -> Result<Self> {
        let state = match resolved.state_dir.as_os_str().is_empty() {
            true => resolved.project_root.join(".clearpipe"),
            false => resolved.state_dir.clone(),
        };
        let format = format.trim_end_matches(".format.md").replace(['/', '\\'], ".");
        let folder = state.join("loads").join(format).join(series);
        let earlier = days(&folder)?.into_iter().rev().find(|d| *d < day);
        let before = match earlier {
            None => Totals::new(),
            Some(d) => {
                let path = file_of(&folder, d);
                let text = fs::read(&path).with_context(|| format!("cannot read '{}'", path.display()))?;
                read(&text).with_context(|| format!("'{}' is damaged; delete it to compare with the load before it", path.display()))?
            }
        };
        Ok(Self { folder, day, file: file.to_string(), before })
    }

    /// Keep `totals` of this load. The kinds of records of a file come one by one.
    pub fn keep(&self, totals: Totals, all: &mut Vec<NewTotals>) {
        match all.iter_mut().find(|t| t.load.folder == self.folder && t.load.day == self.day) {
            Some(t) => t.totals.extend(totals),
            None => all.push(NewTotals { load: self.clone(), totals }),
        }
    }
}

impl NewTotals {
    pub fn write(&self, run_id: &str) -> Result<()> {
        let l = &self.load;
        fs::create_dir_all(&l.folder)?;
        let content = json!({ "file": l.file, "run_id": run_id, "totals": self.totals });
        // A reader sees the old file or the new one, never half of it.
        let mut f = tempfile::NamedTempFile::new_in(&l.folder)?;
        f.write_all(serde_json::to_string_pretty(&content)?.as_bytes())?;
        f.persist(file_of(&l.folder, l.day))?;
        let all = days(&l.folder)?;
        for d in all.iter().take(all.len().saturating_sub(KEPT)) {
            let _ = fs::remove_file(file_of(&l.folder, *d));
        }
        Ok(())
    }
}

fn file_of(folder: &Path, day: NaiveDate) -> PathBuf {
    folder.join(format!("{}.json", day.format("%Y%m%d")))
}

/// The oldest first.
fn days(folder: &Path) -> Result<Vec<NaiveDate>> {
    let listed = match fs::read_dir(folder) {
        Ok(l) => l,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e).with_context(|| format!("cannot list '{}'", folder.display())),
    };
    let day = |e: fs::DirEntry| NaiveDate::parse_from_str(e.file_name().to_str()?.strip_suffix(".json")?, "%Y%m%d").ok();
    let mut out: Vec<NaiveDate> = listed.flatten().filter_map(day).collect();
    out.sort();
    Ok(out)
}

fn read(text: &[u8]) -> Result<Totals> {
    let v: Value = serde_json::from_slice(text)?;
    let all = v.get("totals").and_then(Value::as_object).context("'totals' is missing")?;
    all.iter().map(|(k, v)| Ok((k.clone(), v.as_str().context("a total must be a text")?.to_string()))).collect()
}

/// A value as SQL that gives it back exactly; `None` when there is no value.
pub(super) fn literal(column: &ArrayRef) -> Option<String> {
    if column.is_empty() || column.is_null(0) {
        return None;
    }
    let to = match column.data_type() {
        DataType::Decimal128(p, s) => format!("decimal({p}, {s})"),
        DataType::Float32 | DataType::Float64 => "double".to_string(),
        DataType::Date32 => "date".to_string(),
        DataType::Timestamp(TimeUnit::Microsecond, None) => "timestamp".to_string(),
        DataType::Boolean => "boolean".to_string(),
        t if t.is_integer() => "bigint".to_string(),
        _ => "varchar".to_string(),
    };
    Some(format!("cast('{}' as {to})", format_cell(column, 0).replace('\'', "''")))
}

/// The value in a [`literal`], for messages.
pub(super) fn shown(literal: &str) -> &str {
    literal.strip_prefix("cast('").and_then(|l| l.rsplit_once("' as ")).map_or(literal, |(v, _)| v)
}
