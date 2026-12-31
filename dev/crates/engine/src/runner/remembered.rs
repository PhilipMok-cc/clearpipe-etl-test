//! Parameters that take the value which an earlier business date left in a dataset, such as how far
//! the last load came.
//!
//! The value always comes from the newest day before the business date of the run. So a day that is
//! run again gets the same value, an old day does not see newer ones, and a run that fails leaves
//! nothing, because its dataset is not published.

use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::parquet::arrow::ProjectionMask;
use ir::dataset::{dataset_nodes, known_columns, known_pii, DatasetNodes, LATEST};
use ir::{ParamDef, ParamFrom, ParamSource, ParamValue};

use super::dataset::{expected_columns, marks_in};
use super::parquet::Footer;
use super::*;

/// Give the parameters with `from` their values. Everything that reads real data does this first.
pub fn with_remembered(ir: &PipelineIR, mut resolved: ResolvedParams) -> Result<ResolvedParams> {
    for def in &ir.params {
        let Some(from) = &def.from else { continue };
        let first = match resolved.params.get(&def.name).map(|p| &p.source) {
            None => None,
            Some(ParamSource::FirstRun) => resolved.params.get(&def.name).map(|p| p.value.clone()),
            // Somebody gave it a value.
            Some(_) => continue,
        };
        let at = || format!("parameter '{}' (from = \"{}.{}\")", def.name, from.dataset, from.column);
        let (value, source) = match value_before(ir, &resolved, from, first.is_some()).with_context(at)? {
            Some((day, value)) => (value, ParamSource::Dataset { name: from.dataset.clone(), day }),
            None => (first.expect("without one, value_before fails"), ParamSource::Default),
        };
        let value = ir::checked_value(&def.name, &value, &def.param_type).with_context(at)?;
        resolved.params.insert(def.name.clone(), ParamValue { value, param_type: def.param_type.clone(), source });
    }
    Ok(resolved)
}

/// Stop a run whose values were not read: it would start again from the first value, and nobody
/// would notice.
pub(super) fn check_read(ir: &PipelineIR, resolved: &ResolvedParams) -> Result<()> {
    let open = |d: &&ParamDef| d.from.is_some() && resolved.params.get(&d.name).is_none_or(|p| p.source == ParamSource::FirstRun);
    match ir.params.iter().find(open) {
        Some(d) => bail!("the value of parameter '{}' was not read from its dataset before the run", d.name),
        None => Ok(()),
    }
}

/// The value and its day. `None`: this is the first run, and there is a value for that.
fn value_before(ir: &PipelineIR, resolved: &ResolvedParams, from: &ParamFrom, has_first: bool) -> Result<Option<(String, String)>> {
    let given = resolved.params.get(&from.day).and_then(|p| ir::dates::parse_day(&p.value));
    let today = given.with_context(|| format!("it is taken from the newest day before '{}', which has no value", from.day))?;
    let today = today.format("%Y%m%d").to_string();
    let part = from.part.as_ref().map(|p| expand_uri_template(p, resolved)).transpose()?;
    let places = DatasetPlaces::new(&ir.defaults, resolved);
    let folder = places.folder(&from.dataset)?;
    let days = dataset_days(&folder)?;
    if days.iter().any(|d| d.day == LATEST) {
        bail!("'{}' has a file without a date, so nobody can tell which run its value is of; the pipeline that writes it needs the parameter biz_date", folder.display());
    }
    let files = |d: &DatasetDay| -> Vec<PathBuf> {
        let wanted = |p: &Option<String>| part.is_none() || *p == part;
        d.files.iter().filter(|(p, _)| wanted(p)).map(|(_, f)| f.clone()).collect()
    };
    let earlier = days.iter().rev().filter(|d| d.day < today).map(|d| (d, files(d))).find(|(_, f)| !f.is_empty());
    let Some((day, files)) = earlier else {
        if let Some(note) = places.left_behind_note(&from.dataset) {
            bail!("the dataset has nothing before {today}; {note}");
        }
        let newer = days.iter().find(|d| !files(d).is_empty());
        if let (Some(d), Some(_)) = (newer.filter(|d| d.day > today), ir.defaults.dataset.keep_of(&from.dataset)) {
            bail!(
                "the dataset has nothing before {today}; its oldest day is {}, and older ones are deleted because of 'keep' in [dataset]. \
                 Give the value yourself with -p",
                d.day
            );
        }
        if !has_first {
            bail!("the dataset has nothing before {today}. For the first run, give the value with -p, or write default = \"...\" for it");
        }
        return Ok(None);
    };
    Ok(Some((day.day.clone(), the_value(&files, &from.column).with_context(|| format!("day {}", day.day))?)))
}

/// The value of the only row.
fn the_value(files: &[PathBuf], column: &str) -> Result<String> {
    let mut found = None;
    let mut rows = 0;
    for path in files {
        let footer = Footer::read(path)?;
        let field = footer.schema.fields().iter().find(|f| f.name().eq_ignore_ascii_case(column));
        let Some(field) = field else {
            let has: Vec<&str> = footer.schema.fields().iter().map(|f| f.name().as_str()).collect();
            bail!("'{}' has no column '{column}'; it has: {}", path.display(), has.join(", "));
        };
        no_personal(&marks_in(&footer), column)?;
        if matches!(field.data_type(), DataType::Timestamp(_, Some(_))) {
            bail!("'{column}' is a time with a time zone; write it with sink.file of a pipeline here");
        }
        rows += footer.meta.file_metadata().num_rows();
        if rows > 1 {
            break;
        }
        let b = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(path)?)?;
        let mask = ProjectionMask::columns(b.parquet_schema(), [field.name().as_str()]);
        for batch in b.with_projection(mask).build()? {
            let batch = batch?;
            if batch.num_rows() > 0 {
                let c = batch.column(0);
                found = (!c.is_null(0)).then(|| format_cell(c, 0));
            }
        }
    }
    if rows != 1 {
        let many = if rows == 0 { "no row" } else { "more than one row" };
        bail!("the dataset must have exactly one row, but there is {many}. Write one row, such as max(...) of transform.sql; with 'part', name the part here too");
    }
    found.with_context(|| format!("'{column}' is NULL. For a day without rows keep the old value, such as COALESCE(max(ts), $last_ts)"))
}

fn no_personal(marks: &[String], column: &str) -> Result<()> {
    if marks.iter().any(|m| m.eq_ignore_ascii_case(column)) {
        bail!("'{column}' is personal data; the values of parameters are kept in the records of runs, so it cannot be one");
    }
    Ok(())
}

/// Stop for a dataset or a column that is not there, before the first run would take it for a
/// first run every day.
pub(super) fn check_from(p: &PipelineIR, resolved: &ResolvedParams) -> Result<()> {
    if p.params.iter().all(|d| d.from.is_none()) {
        return Ok(());
    }
    let all = dataset_nodes(&p.defaults);
    for (def, from) in p.params.iter().filter_map(|d| Some((d, d.from.as_ref()?))) {
        check_one(p, resolved, from, all.get(&from.dataset))
            .with_context(|| format!("parameter '{}' (from = \"{}.{}\")", def.name, from.dataset, from.column))?;
    }
    Ok(())
}

fn check_one(p: &PipelineIR, resolved: &ResolvedParams, from: &ParamFrom, nodes: Option<&DatasetNodes>) -> Result<()> {
    let name = &from.dataset;
    let writers = nodes.map_or(&[][..], |n| &n.writers);
    // A pipeline that is not in pipelines/ yet knows its own nodes only.
    let own = p.stages.values().filter(|s| s.kind.is_sink()).filter_map(|s| s.dataset.as_ref()).find(|d| d.name == *name);
    if writers.is_empty() && own.is_none() {
        let days = DatasetPlaces::new(&p.defaults, resolved).folder(name).and_then(|f| dataset_days(&f));
        if days.is_ok_and(|d| d.is_empty()) {
            bail!("no pipeline in pipelines/ writes dataset '{name}'");
        }
    }
    if let Some(w) = writers.iter().find(|w| !w.dated) {
        bail!("'{}' writes the dataset without a date; it needs the parameter biz_date, so that there is a value for each day", w.pipeline);
    }
    let parts = writers.iter().map(|w| w.part.is_some()).chain(own.map(|d| d.part.is_some())).next();
    match (parts, &from.part) {
        (Some(true), None) => bail!("the dataset is written with 'part'; name the part here too, such as part = \"${{param.region}}\""),
        (Some(false), Some(_)) => bail!("the dataset is written without 'part'; leave it out here"),
        _ => {}
    }
    let mut columns = known_columns(name, writers, &p.defaults);
    if columns.is_empty() {
        columns = expected_columns(&ir::DatasetUse { name: name.clone(), ..Default::default() }, &p.defaults);
    }
    if !columns.is_empty() && !columns.iter().any(|(c, _)| c.eq_ignore_ascii_case(&from.column)) {
        let has: Vec<&str> = columns.iter().map(|(c, _)| c.as_str()).collect();
        bail!("dataset '{name}' has no column '{}'; it has: {}", from.column, has.join(", "));
    }
    no_personal(&known_pii(name, writers, &p.defaults), &from.column)
}
