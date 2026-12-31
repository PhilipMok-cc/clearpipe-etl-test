//! Rows a table would refuse: found before anything is written, and sent to `<sink>.reject`.

use connectors::rules::{EmptyKeys, TableRules, UniqueKey};
use datafusion::arrow::array::BooleanArray;
use datafusion::arrow::row::{RowConverter, SortField};

use super::*;

const NO_REASONS: &[&str] = &[];

/// Keys that several rows of the input have.
struct Repeated {
    columns: Vec<usize>,
    converter: RowConverter,
    keys: HashSet<Box<[u8]>>,
    reason: String,
}

impl Repeated {
    fn has(&self, b: &RecordBatch, rules: &TableRules) -> Result<Vec<bool>> {
        let columns = self.columns.iter().map(|c| rules.stored(b.column(*c))).collect::<Result<Vec<_>>>()?;
        let rows = self.converter.convert_columns(&columns)?;
        Ok(rows.iter().map(|r| self.keys.contains(r.as_ref())).collect())
    }
}

impl Executor<'_> {
    /// The rows of `data` that fit the table. The others become the output `<sink>.reject` when
    /// `routed`; otherwise they stop the run.
    pub(super) async fn rows_that_fit(
        &mut self,
        id: &str,
        data: StageData,
        rules: &TableRules,
        routed: bool,
    ) -> Result<StageData> {
        let mut bad = 0;
        let mut examples = Vec::new();
        if rules.may_refuse(data.schema()) {
            let mut before = 0;
            for b in data.read()? {
                let b = b?;
                for (row, why) in rules.check(&b)? {
                    bad += 1;
                    if examples.len() < 3 {
                        examples.push(format!("row {}: {why}", before + row + 1));
                    }
                }
                before += b.num_rows();
            }
        }
        if !routed {
            // The database itself finds repeated keys.
            if bad > 0 {
                bail!(
                    "BAD_TARGET_ROW: {bad} rows do not fit the table ({}); connect a node to '{id}.reject' to write the others",
                    examples.join(" | ")
                );
            }
            return Ok(data);
        }
        let (mut valid, mut reject) = match bad {
            0 => (data.clone(), self.write_all(vec![with_reasons(&RecordBatch::new_empty(data.schema().clone()), NO_REASONS)?])?),
            _ => self.split_rows(&data, rules, &[])?,
        };
        self.register(id, valid.clone())?;
        let mut repeated = Vec::new();
        for key in &rules.unique {
            repeated.extend(self.repeated_keys(id, key, rules.empty_is_null, data.schema()).await?);
        }
        if !repeated.is_empty() {
            (valid, reject) = self.split_rows(&data, rules, &repeated)?;
            self.register(id, valid.clone())?;
        }
        if reject.rows() > 0 {
            self.warn(format!("{id}: {} rows do not fit the table and went to '{id}.reject'", reject.rows()));
        }
        self.register(&format!("{id}_reject"), reject)?;
        Ok(valid)
    }

    /// Which row of several with one key is right cannot be told, and "the first" would depend on
    /// the order of the input. So none of them is written.
    async fn repeated_keys(&self, table: &str, key: &UniqueKey, empty_is_null: bool, schema: &SchemaRef) -> Result<Option<Repeated>> {
        let stored = |c: &String| match schema.field_with_name(c) {
            Ok(f) if empty_is_null && f.data_type().is_string() => format!("NULLIF({}, '')", quote(c)),
            _ => quote(c),
        };
        let names: Vec<String> = key.columns.iter().map(stored).collect();
        let filled = |how: &str| names.iter().map(|n| format!("{n} IS NOT NULL")).collect::<Vec<_>>().join(how);
        let only = match key.empty {
            EmptyKeys::Differ => format!(" WHERE {}", filled(" AND ")),
            EmptyKeys::AllEmptyDiffer => format!(" WHERE {}", filled(" OR ")),
            EmptyKeys::Same => String::new(),
        };
        let list = names.join(", ");
        let sql = format!("SELECT {list} FROM {}{only} GROUP BY {list} HAVING count(*) > 1", quote(table));
        let columns = key.columns.iter().map(|c| Ok(schema.index_of(c)?)).collect::<Result<Vec<_>>>()?;
        let types: Vec<DataType> = columns.iter().map(|c| schema.field(*c).data_type().clone()).collect();
        let converter = RowConverter::new(types.iter().cloned().map(SortField::new).collect())?;
        let mut keys = HashSet::new();
        for b in self.sql_to_stage(&sql).await?.read()? {
            let b = b?;
            let values = b.columns().iter().zip(&types).map(|(c, t)| Ok(cast(c, t)?)).collect::<Result<Vec<_>>>()?;
            keys.extend(converter.convert_columns(&values)?.iter().map(|r| Box::from(r.as_ref())));
        }
        let shown = match key.columns.len() {
            1 => key.columns[0].clone(),
            _ => format!("({})", key.columns.join(", ")),
        };
        let reason = format!("{shown}: must be unique, but several rows have the same value");
        Ok((!keys.is_empty()).then_some(Repeated { columns, converter, keys, reason }))
    }

    fn split_rows(&self, data: &StageData, rules: &TableRules, repeated: &[Repeated]) -> Result<(StageData, StageData)> {
        let (mut valid, mut reject) = (self.store.writer(), self.store.writer());
        let none = RecordBatch::new_empty(data.schema().clone());
        reject.push(with_reasons(&none, NO_REASONS)?)?;
        valid.push(none)?;
        for b in data.read()? {
            let b = b?;
            let mut why: Vec<Option<String>> = vec![None; b.num_rows()];
            for (row, reason) in rules.check(&b)? {
                why[row] = Some(reason);
            }
            // Rows that are refused anyway were not counted when looking for repeated keys.
            let checked: Vec<bool> = why.iter().map(Option::is_none).collect();
            for r in repeated {
                for (row, _) in r.has(&b, rules)?.into_iter().enumerate().filter(|(row, found)| *found && checked[*row]) {
                    match &mut why[row] {
                        Some(w) => *w = format!("{w}; {}", r.reason),
                        w => *w = Some(r.reason.clone()),
                    }
                }
            }
            let good: BooleanArray = why.iter().map(|w| Some(w.is_none())).collect();
            if good.false_count() == 0 {
                valid.push(b)?;
                continue;
            }
            let reasons: Vec<String> = why.into_iter().flatten().collect();
            reject.push(with_reasons(&filter_record_batch(&b, &not(&good)?)?, &reasons)?)?;
            valid.push(filter_record_batch(&b, &good)?)?;
        }
        Ok((valid.finish()?, reject.finish()?))
    }
}
