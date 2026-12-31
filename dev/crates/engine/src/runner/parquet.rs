//! Parquet sources: `[schema]` is compared with what each file really holds, before anything is
//! calculated from it.

use std::fs::File;

use datafusion::arrow::datatypes::TimeUnit;
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use datafusion::parquet::file::metadata::ParquetMetaData;

use super::*;
use crate::convert::field_type_to_arrow;

/// The end of a Parquet file, where its columns are written down.
pub(crate) struct Footer {
    pub path: PathBuf,
    pub schema: SchemaRef,
    pub meta: Arc<ParquetMetaData>,
}

impl Footer {
    pub fn read(path: &Path) -> Result<Self> {
        let load = || -> Result<ArrowReaderMetadata> {
            Ok(ArrowReaderMetadata::load(&File::open(path)?, ArrowReaderOptions::new())?)
        };
        let found = load().with_context(|| format!("'{}' is not a Parquet file that can be read", path.display()))?;
        Ok(Self { path: path.to_path_buf(), schema: found.schema().clone(), meta: found.metadata().clone() })
    }

    /// How many rows have no value in this column, if the file says so.
    fn nulls(&self, column: &str) -> Option<u64> {
        let leaves = self.meta.file_metadata().schema_descr();
        let at = leaves.columns().iter().position(|c| c.path().parts() == [column])?;
        self.meta.row_groups().iter().map(|g| g.column(at).statistics()?.null_count_opt()).sum()
    }
}

/// A type in the words of `[schema]`.
pub(crate) fn type_words(t: &DataType) -> String {
    match t {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string".to_string(),
        DataType::Dictionary(_, v) => type_words(v),
        t if t.is_integer() => "int".to_string(),
        DataType::Boolean => "boolean".to_string(),
        DataType::Date32 | DataType::Date64 => "date".to_string(),
        DataType::Timestamp(_, None) => "timestamp".to_string(),
        DataType::Timestamp(_, Some(_)) => "timestamp with a time zone".to_string(),
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => {
            format!("decimal({p}, {s})")
        }
        t if t.is_floating() => "double".to_string(),
        t => t.to_string(),
    }
}

/// Can every value be kept as it is in a column of type `want`? One that is too large for it stops
/// the run when it is read.
fn keeps_values(have: &DataType, want: &FieldType) -> bool {
    match (have, want) {
        (DataType::Dictionary(_, v), _) => keeps_values(v, want),
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, FieldType::String) => true,
        (DataType::Date32 | DataType::Date64, FieldType::Date) => true,
        (DataType::Timestamp(..), FieldType::Timestamp) => true,
        (DataType::Boolean, FieldType::Boolean) => true,
        (have, FieldType::Int64 | FieldType::Decimal { .. }) if have.is_integer() => true,
        (
            DataType::Decimal32(_, s) | DataType::Decimal64(_, s) | DataType::Decimal128(_, s) | DataType::Decimal256(_, s),
            FieldType::Decimal { scale, .. },
        ) => s <= scale,
        (DataType::Float32 | DataType::Float64, FieldType::Double) => true,
        // Whole numbers of 64 bits may have more digits than a double.
        (have, FieldType::Double) => have.is_integer() && have.primitive_width().is_some_and(|w| w <= 4),
        _ => false,
    }
}

/// Stop when a file is not what `[schema]` says. All that is wrong with a file is told at once.
pub(crate) fn check_file(f: &Footer, declared: &[ColumnSpec]) -> Result<()> {
    let mut wrong = Vec::new();
    for c in declared {
        let Ok(field) = f.schema.field_with_name(&c.name) else {
            let near = f.schema.fields().iter().find(|n| n.name().eq_ignore_ascii_case(&c.name));
            wrong.push(match near {
                Some(n) => format!("no column '{}'; it is written '{}' there", c.name, n.name()),
                None => format!("no column '{}'", c.name),
            });
            continue;
        };
        if !keeps_values(field.data_type(), &c.field_type) {
            let hint = match field.data_type().is_floating() {
                true => "; write double for a rate, and for an amount leave out [schema] and round it in a map",
                false => "",
            };
            let want = type_words(&field_type_to_arrow(&c.field_type));
            wrong.push(format!("column '{}' is {}, not {want}{hint}", c.name, type_words(field.data_type())));
        } else if let (false, Some(n @ 1..)) = (c.nullable, f.nulls(&c.name)) {
            wrong.push(format!("column '{}' has no value in {n} rows; write '?' after its type if that is right", c.name));
        }
    }
    if wrong.is_empty() {
        return Ok(());
    }
    let has: Vec<&str> = f.schema.fields().iter().map(|c| c.name().as_str()).collect();
    bail!("SCHEMA_MISMATCH: '{}' is not what [schema] says: {} (the file has: {})", f.path.display(), wrong.join("; "), has.join(", "))
}

/// Columns that only some of the files have: rows of the other files get no value there.
fn uneven_columns(files: &[Footer]) -> Option<String> {
    let mut seen = HashSet::new();
    let mut found = Vec::new();
    for name in files.iter().flat_map(|f| f.schema.fields().iter()).map(|c| c.name()) {
        if !seen.insert(name.as_str()) {
            continue;
        }
        if let Some(without) = files.iter().find(|f| f.schema.field_with_name(name).is_err()) {
            found.push(format!("'{name}' (not in '{}')", without.path.display()));
        }
    }
    (!found.is_empty()).then(|| {
        format!("the files do not all have the same columns, so some rows have no value in {}; write [schema] to have this checked", found.join(", "))
    })
}

impl Executor<'_> {
    /// Look at the files before `cached` copies of them are read. With `[schema]` the result has
    /// its columns only, in its order, as with the other formats.
    pub(super) async fn read_parquet_files(
        &mut self,
        id: &str,
        files: &[PathBuf],
        cached: &[PathBuf],
        declared: &[ColumnSpec],
    ) -> Result<DataFrame> {
        let footers = files.iter().map(|p| Footer::read(p)).collect::<Result<Vec<_>>>()?;
        let options = ParquetReadOptions::default();
        if declared.is_empty() {
            let uneven = uneven_columns(&footers);
            self.out.warnings.extend(uneven.map(|n| format!("source '{id}': {n}")));
            return Ok(crate::moments::in_micros(self.ctx.read_parquet(path_strings(cached)?, options).await?)?);
        }
        for f in &footers {
            check_file(f, declared)?;
        }
        // Times with a zone become times of the pipeline's own zone, as those of databases do.
        let zone: Arc<str> = self.ir.defaults.timezone.as_str().into();
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for c in declared {
            let zoned = |f: &Footer| matches!(f.schema.field_with_name(&c.name).map(|f| f.data_type()), Ok(DataType::Timestamp(_, Some(_))));
            let with_zone = footers.iter().filter(|f| zoned(f)).count();
            if with_zone > 0 && with_zone < footers.len() {
                bail!("SCHEMA_MISMATCH: column '{}' has times with a time zone in some files and without one in others", c.name);
            }
            let column = Expr::Column(Column::new_unqualified(&c.name));
            let (kind, column) = match with_zone {
                0 => (field_type_to_arrow(&c.field_type), column),
                _ => {
                    let local = datafusion::functions::datetime::to_local_time().call(vec![column]);
                    (DataType::Timestamp(TimeUnit::Microsecond, Some(zone.clone())), local.alias(&c.name))
                }
            };
            fields.push(Field::new(&c.name, kind, true));
            columns.push(column);
        }
        let schema = Schema::new(fields);
        let df = self.ctx.read_parquet(path_strings(cached)?, options.schema(&schema)).await?;
        let df = df.select(columns)?;
        // Not every program that writes Parquet counts the missing values.
        let unsure = declared.iter().filter(|c| !c.nullable && footers.iter().any(|f| f.nulls(&c.name).is_none()));
        for c in unsure {
            let missing = Expr::Column(Column::new_unqualified(&c.name)).is_null();
            let n = df.clone().filter(missing)?.count().await?;
            if n > 0 {
                bail!("SCHEMA_MISMATCH: column '{}' has no value in {n} rows; write '?' after its type if that is right", c.name);
            }
        }
        Ok(df)
    }
}
