//! `transform.pivot` (rows to columns) and `transform.unpivot` (columns to rows).

use datafusion::arrow::array::{ArrayRef, Int64Array};
use datafusion::arrow::compute::{filter_record_batch, interleave, is_not_null, or, take};

use super::*;
use crate::relational::column;

impl Executor<'_> {
    pub(super) async fn run_pivot(&mut self, stage: &StageNode) -> Result<()> {
        let StageKind::TransformPivot { input, keys, names_from, values_from, values, function, ignore_others } = &stage.kind
        else {
            bail!("not a transform.pivot stage");
        };
        let (table, schema) = self.input_schema(input).await?;
        let from = quote(&table);
        let groups = keys
            .iter()
            .map(|k| Ok(quote(column(&schema, k, "input")?.name())))
            .collect::<Result<Vec<_>>>()?;
        // Padding of char(n) columns is not part of the value.
        let name = format!("rtrim(CAST({} AS VARCHAR))", quote(column(&schema, names_from, "input")?.name()));
        let text = |v: &str| format!("'{}'", v.replace('\'', "''"));
        let listed = values.iter().map(|(v, _)| text(v)).collect::<Vec<_>>().join(", ");
        for v in values_from {
            let t = column(&schema, v, "input")?.data_type();
            if matches!(function.as_deref(), Some("sum" | "avg")) && !t.is_numeric() {
                bail!("{} of '{v}' needs a number, but it is {t}", function.as_deref().unwrap_or_default());
            }
        }

        if !ignore_others {
            let other = self
                .first_row(&format!(
                    "SELECT count(*), count(DISTINCT coalesce({name}, 'NULL')), min(coalesce({name}, 'NULL')) FROM {from} \
                     WHERE {name} IS NULL OR {name} NOT IN ({listed})"
                ))
                .await?;
            if other[0] != "0" {
                bail!(
                    "PIVOT_UNLISTED_VALUE: {} rows have one of {} values of '{names_from}' that 'values' does not list, such as '{}'; \
                     add them, or set unlisted = \"ignore\"",
                    other[0],
                    other[1],
                    other[2]
                );
            }
        }
        if function.is_none() {
            let shown: Vec<String> =
                groups.iter().map(|k| format!("coalesce(CAST({k} AS VARCHAR), 'NULL')")).chain([name.clone()]).collect();
            let twice = self
                .first_row(&format!(
                    "SELECT count(*), min(example) FROM (SELECT concat_ws(' / ', {}) AS example FROM {from} \
                     WHERE {name} IN ({listed}) GROUP BY {}, {name} HAVING count(*) > 1)",
                    shown.join(", "),
                    groups.join(", ")
                ))
                .await?;
            if twice[0] != "0" {
                bail!(
                    "PIVOT_DUPLICATE_ROWS: {} cells would get more than one row, such as '{}'; set 'function' to combine them",
                    twice[0],
                    twice[1]
                );
            }
        }
        let mut items = groups.clone();
        for (out, from, value) in stage.kind.pivot_columns() {
            let (Some(from), Some(value)) = (from, value) else { continue };
            let f = column(&schema, from, "input")?;
            let mut v = quote(f.name());
            if function.as_deref() == Some("avg") && f.data_type().is_integer() {
                // The average of whole numbers would otherwise be floating-point.
                v = format!("CAST({v} AS DECIMAL(20, 0))");
            }
            let how = function.as_deref().unwrap_or("max");
            items.push(format!("{how}(CASE WHEN {name} = {} THEN {v} END) AS {}", text(value), quote(&out)));
        }
        // Adding floating-point numbers in another order can change the last digit.
        let floats = values_from.iter().any(|v| column(&schema, v, "input").is_ok_and(|f| f.data_type().is_floating()));
        if floats && matches!(function.as_deref(), Some("sum" | "avg")) {
            bail!("sum and avg of floating-point numbers can differ from run to run; convert the column to a decimal first");
        }
        let by = groups.join(", ");
        let sql = format!("SELECT {} FROM {from} GROUP BY {by} ORDER BY {by}", items.join(", "));
        let out = self.sql_to_stage(&sql).await?;
        self.register(&stage.id, out)
    }

    pub(super) async fn run_unpivot(&mut self, stage: &StageNode) -> Result<()> {
        let StageKind::TransformUnpivot { input, values, name_to, index_to, skip_empty } = &stage.kind else {
            bail!("not a transform.unpivot stage");
        };
        let mut rows = self.open(input).await?;
        let schema = rows.schema();
        let mut fields = Vec::new();
        let mut sources = Vec::new();
        for (out, from) in values {
            let first = column(&schema, &from[0], "input")?;
            let mut at = Vec::with_capacity(from.len());
            for c in from {
                let f = column(&schema, c, "input")?;
                if f.data_type() != first.data_type() {
                    bail!(
                        "'{out}' would mix types: '{}' is {}, but '{c}' is {}; convert them first",
                        first.name(),
                        first.data_type(),
                        f.data_type()
                    );
                }
                at.push(schema.index_of(f.name())?);
            }
            fields.push(Field::new(out, first.data_type().clone(), true));
            sources.push(at);
        }
        let used: Vec<usize> = sources.iter().flatten().copied().collect();
        let kept: Vec<usize> = (0..schema.fields().len()).filter(|i| !used.contains(i)).collect();
        let mut all: Vec<Field> = kept.iter().map(|&i| schema.field(i).clone()).collect();
        all.extend(name_to.iter().map(|n| Field::new(n, DataType::Utf8, false)));
        all.extend(index_to.iter().map(|n| Field::new(n, DataType::Int64, false)));
        all.extend(fields);
        for (i, f) in all.iter().enumerate() {
            if all[..i].iter().any(|o| o.name().eq_ignore_ascii_case(f.name())) {
                bail!("there would be two columns named '{}'", f.name());
            }
        }
        let target: SchemaRef = Arc::new(Schema::new(all));
        let n = values[0].1.len();
        let mut out = self.store.writer();
        out.push(RecordBatch::new_empty(target.clone()))?;
        while let Some(whole) = rows.next().await? {
            // Every row becomes n rows; keep the batches at their usual size.
            let step = (whole.num_rows() / n).max(1);
            for from in (0..whole.num_rows()).step_by(step) {
                let b = whole.slice(from, step.min(whole.num_rows() - from));
                let count = b.num_rows() * n;
                let which: UInt32Array = (0..count).map(|i| (i / n) as u32).collect::<Vec<_>>().into();
                let mut columns: Vec<ArrayRef> =
                    kept.iter().map(|&i| Ok(take(b.column(i), &which, None)?)).collect::<Result<_>>()?;
                if name_to.is_some() {
                    columns.push(Arc::new((0..count).map(|i| Some(values[0].1[i % n].as_str())).collect::<StringArray>()));
                }
                if index_to.is_some() {
                    columns.push(Arc::new((0..count).map(|i| (i % n) as i64 + 1).collect::<Int64Array>()));
                }
                let picks: Vec<(usize, usize)> = (0..count).map(|i| (i % n, i / n)).collect();
                let first_value = columns.len();
                for at in &sources {
                    let arrays: Vec<&dyn Array> = at.iter().map(|&i| b.column(i).as_ref()).collect();
                    columns.push(interleave(&arrays, &picks)?);
                }
                let mut done = RecordBatch::try_new(target.clone(), columns)?;
                if *skip_empty {
                    let mut filled = is_not_null(done.column(first_value))?;
                    for c in &done.columns()[first_value + 1..] {
                        filled = or(&filled, &is_not_null(c)?)?;
                    }
                    done = filter_record_batch(&done, &filled)?;
                }
                out.push(done)?;
            }
        }
        self.register(&stage.id, out.finish()?)
    }
}
