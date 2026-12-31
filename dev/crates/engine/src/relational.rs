//! SQL for `transform.join`, `.lookup`, `.aggregate` and `.union`.
//!
//! Everything that can go wrong with column names and types is checked here, against the actual
//! input schemas and before any row is read. SQL itself would convert silently: `'001' = 1` is
//! true, and a union of numbers and text becomes text.
//!
//! Every output has a fixed row order, whatever the number of threads or the memory: a later step
//! that keeps the first or last row must not pick another one on the next run.

use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{new_null_array, RecordBatch};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use ir::{AggregateResult, JoinKey, RIGHT_SUFFIX};

/// Column that tells whether a row of a join found a partner. Always the last one.
pub const HIT: &str = "__hit";
/// Place of a joined row in the output. Rows with the same place are already in order.
pub const ORDER: &str = "__order";
/// Position of a row in its input, added to both sides of a join.
pub const SEQ: &str = "__seq";

/// Quote an identifier for DataFusion.
pub fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

pub fn column<'s>(schema: &'s Schema, name: &str, side: &str) -> Result<&'s Field> {
    if let Some((_, f)) = schema.column_with_name(name) {
        return Ok(f);
    }
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    match names.iter().find(|n| n.eq_ignore_ascii_case(name)) {
        Some(n) => bail!("{side} has no column '{name}'; did you mean '{n}'?"),
        None => bail!("{side} has no column '{name}'; it has: {}", names.join(", ")),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Family {
    Text,
    Number,
    Date,
    Timestamp,
    Boolean,
    Unknown,
}

fn family(t: &DataType) -> Family {
    match t {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Family::Text,
        DataType::Date32 | DataType::Date64 => Family::Date,
        DataType::Timestamp(_, _) => Family::Timestamp,
        DataType::Boolean => Family::Boolean,
        t if t.is_numeric() => Family::Number,
        _ => Family::Unknown,
    }
}

fn describe(t: &DataType) -> String {
    match (family(t), t) {
        (Family::Text, _) => "text".into(),
        (Family::Date, _) => "date".into(),
        (Family::Timestamp, _) => "timestamp".into(),
        (Family::Boolean, _) => "true/false".into(),
        (_, DataType::Decimal128(p, s)) => format!("decimal({p}, {s})"),
        (Family::Number, t) if t.is_integer() => "whole number".into(),
        (Family::Number, _) => "floating-point number".into(),
        (_, t) => t.to_string(),
    }
}

// --- Join keys ----------------------------------------------------------------------------------

/// How one pair of key columns is compared.
#[derive(Debug, Clone)]
pub struct KeyPlan {
    /// Key as the user knows it, for messages.
    pub label: String,
    pub left: String,
    pub right: String,
    pub risk: KeyRisk,
}

/// Values that the join would silently fail to match. Each side has a condition that finds them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyRisk {
    None,
    /// Text with spaces around it on one side only.
    Spaces(String, String),
    /// Text that cannot be read as the number or date it is compared as.
    Unreadable(String, String),
}

/// Decide how every key is compared, or explain why it cannot be.
pub fn plan_keys(keys: &[JoinKey], left: &Schema, right: &Schema, trim: bool, sides: (&str, &str)) -> Result<Vec<KeyPlan>> {
    keys.iter()
        .map(|k| {
            let (l, r) = (column(left, &k.left, sides.0)?, column(right, &k.right, sides.1)?);
            plan_key(k, l.data_type(), r.data_type(), trim)
        })
        .collect()
}

fn plan_key(k: &JoinKey, l: &DataType, r: &DataType, trim: bool) -> Result<KeyPlan> {
    use Family::*;
    let label = if k.left == k.right { k.left.clone() } else { format!("{} = {}", k.left, k.right) };
    let (fl, fr) = (family(l), family(r));
    let differ = |hint: &str| {
        format!(
            "KEY_TYPE_MISMATCH: '{}' is {} but '{}' is {}; {hint}",
            k.left,
            describe(l),
            k.right,
            describe(r)
        )
    };
    let clean = |name: &str, f: Family| match (f, trim) {
        (Text, true) => format!("btrim({})", quote(name)),
        _ => quote(name),
    };
    let (cl, cr) = (clean(&k.left, fl), clean(&k.right, fr));
    let same = |l: String, r: String| {
        let spaces = |e: &str, f: Family| if f == Text { format!("{e} <> btrim({e})") } else { "false".into() };
        let risk = match trim || (fl != Text && fr != Text) {
            true => KeyRisk::None,
            false => KeyRisk::Spaces(spaces(&l, fl), spaces(&r, fr)),
        };
        KeyPlan { label: label.clone(), left: l, right: r, risk }
    };
    let convert = |target: &str| {
        let side = |name: &str, f: Family| {
            let q = quote(name);
            match f {
                Text => {
                    let e = format!("TRY_CAST(btrim({q}) AS {target})");
                    let bad = format!("btrim({q}) <> '' AND {e} IS NULL");
                    (e, bad)
                }
                _ => (format!("CAST({q} AS {target})"), "false".to_string()),
            }
        };
        let ((l, bad_l), (r, bad_r)) = (side(&k.left, fl), side(&k.right, fr));
        KeyPlan { label: label.clone(), left: l, right: r, risk: KeyRisk::Unreadable(bad_l, bad_r) }
    };
    Ok(match k.compare_as.as_deref() {
        Some("text") => {
            let cast = |c: &str| format!("CAST({c} AS VARCHAR)");
            same(cast(&cl), cast(&cr))
        }
        // Room for account numbers of 28 digits and 10 decimal places.
        Some("number") if [fl, fr].iter().all(|f| matches!(f, Text | Number)) => convert("DECIMAL(38, 10)"),
        Some("date") if [fl, fr].iter().all(|f| matches!(f, Text | Date | Timestamp)) => convert("DATE"),
        Some(other) => bail!(differ(&format!("they cannot be compared as {other}"))),
        None => match (fl, fr) {
            (Unknown, _) | (_, Unknown) => bail!(differ("such columns cannot be keys")),
            (a, b) if a == b => same(cl, cr),
            (Text, Number) | (Number, Text) => bail!(differ(&format!(
                "write the key as \"{label} as text\" ('001' and 1 differ) or \"{label} as number\" ('001' and 1 match)"
            ))),
            (Date, Timestamp) | (Timestamp, Date) => {
                bail!(differ(&format!("write the key as \"{label} as date\" to ignore the time of day")))
            }
            (Text, Date | Timestamp) | (Date | Timestamp, Text) => {
                bail!(differ(&format!("write the key as \"{label} as date\" to read the text as a date")))
            }
            _ => bail!(differ("they cannot be compared")),
        },
    })
}

impl KeyPlan {
    /// The conditions that find risky values, on the left and on the right.
    pub fn risky(&self) -> Option<(&str, &str)> {
        match &self.risk {
            KeyRisk::None => None,
            KeyRisk::Spaces(l, r) | KeyRisk::Unreadable(l, r) => Some((l, r)),
        }
    }
}

/// Counts the rows of `from` that meet each condition.
pub fn count_each_sql(conditions: &[&str], from: &str) -> String {
    let counts: Vec<String> = conditions
        .iter()
        .enumerate()
        .map(|(i, c)| format!("count(*) FILTER (WHERE {c}) AS c{i}"))
        .collect();
    format!("SELECT {} FROM {from}", counts.join(", "))
}

/// Keys that appear more than once: how many there are, and one of them.
pub fn duplicate_keys_sql(exprs: &[String], from: &str) -> String {
    let named = exprs.iter().enumerate().map(|(i, e)| format!("{e} AS k{i}")).collect::<Vec<_>>().join(", ");
    let names: Vec<String> = (0..exprs.len()).map(|i| format!("k{i}")).collect();
    let filled: Vec<String> = names.iter().map(|n| format!("{n} IS NOT NULL")).collect();
    let text: Vec<String> = names.iter().map(|n| format!("CAST({n} AS VARCHAR)")).collect();
    format!(
        "SELECT count(*), min(example) FROM (SELECT concat_ws(' / ', {}) AS example \
         FROM (SELECT {named} FROM {from}) WHERE {} GROUP BY {} HAVING count(*) > 1)",
        text.join(", "),
        filled.join(" AND "),
        names.join(", ")
    )
}

/// Narrows `from` to one row per key: the first by `order_by`. Rows that are equal there are told
/// apart by all their other columns, so the choice never depends on the order they arrive in.
/// Rows without a key match nothing and stay. The second query counts the keys that `order_by`
/// alone does not decide.
pub fn keep_first(
    keys: &[String],
    from: &str,
    schema: &Schema,
    order_by: &[(String, bool)],
    side: &str,
) -> Result<(String, String)> {
    let mut order = Vec::new();
    let mut chosen = Vec::new();
    for (name, descending) in order_by {
        let name = column(schema, name, side)?.name();
        chosen.push(name);
        order.push(format!("{} {} NULLS LAST", quote(name), if *descending { "DESC" } else { "ASC" }));
    }
    let keys_only = keys.join(", ");
    let empty = keys.iter().map(|k| format!("{k} IS NULL")).collect::<Vec<_>>().join(" OR ");
    let undecided = format!(
        "SELECT count(*), '' FROM (SELECT 1 FROM (SELECT {}, rank() OVER (PARTITION BY {keys_only} ORDER BY {}) AS __place \
         FROM {from} WHERE NOT ({empty})) WHERE __place = 1 GROUP BY {} HAVING count(*) > 1)",
        keys.iter().enumerate().map(|(i, k)| format!("{k} AS k{i}")).collect::<Vec<_>>().join(", "),
        order.join(", "),
        (0..keys.len()).map(|i| format!("k{i}")).collect::<Vec<_>>().join(", "),
    );
    let rest = schema.fields().iter().filter(|f| {
        f.name() != SEQ && !chosen.contains(&f.name()) && !f.data_type().is_nested()
    });
    order.extend(rest.map(|f| format!("{} NULLS LAST", quote(f.name()))));
    order.push(SEQ.to_string());
    let first = format!(
        "(SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY {keys_only} ORDER BY {}) AS __place FROM {from}) \
         WHERE __place = 1 OR {empty})",
        order.join(", ")
    );
    Ok((first, undecided))
}

/// A table, narrowed by an optional filter before anything is joined to it.
pub fn filtered(table: &str, filter: Option<&str>) -> String {
    match filter {
        // The line break ends a trailing `--` comment.
        Some(f) => format!("(SELECT * FROM {} WHERE ({f}\n))", quote(table)),
        None => quote(table),
    }
}

// --- Join ---------------------------------------------------------------------------------------

/// Right-hand columns to add, as `(source column, output name)`.
pub fn right_columns(
    left: &Schema,
    right: &Schema,
    keys: &[JoinKey],
    select: &[String],
    leave_out: &[&str],
    side: &str,
) -> Result<Vec<(String, String)>> {
    let wanted: Vec<String> = if select.is_empty() {
        let shared_key = |c: &str| keys.iter().any(|k| k.right == c && k.left == c);
        right
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| !shared_key(n) && !leave_out.contains(&n.as_str()))
            .collect()
    } else {
        for s in select {
            column(right, s, side)?;
        }
        select.to_vec()
    };
    let mut taken: Vec<String> = left.fields().iter().map(|f| f.name().to_ascii_lowercase()).collect();
    wanted
        .into_iter()
        .map(|name| {
            let out = match taken.contains(&name.to_ascii_lowercase()) {
                true => format!("{name}{RIGHT_SUFFIX}"),
                false => name.clone(),
            };
            if taken.contains(&out.to_ascii_lowercase()) {
                bail!("two output columns would be called '{out}'; list the columns you need in select");
            }
            taken.push(out.to_ascii_lowercase());
            Ok((name, out))
        })
        .collect()
}

/// Join two tables or subqueries that carry [`SEQ`]. `how` is `inner`, `left` or `full`. Rows come in the order
/// of the left input, then of the right. The output ends with [`HIT`] and [`ORDER`].
pub fn join_sql(
    left: (&str, &Schema),
    right_from: &str,
    keys: &[JoinKey],
    plans: &[KeyPlan],
    columns: &[(String, String)],
    how: &str,
) -> String {
    let mut out: Vec<String> = left
        .1
        .fields()
        .iter()
        .map(|f| {
            let c = quote(f.name());
            // A row that only exists on the right still has its key.
            let shared = keys.iter().any(|k| k.left == *f.name() && k.right == k.left);
            match shared && how == "full" {
                true => format!("COALESCE(l.{c}, r.{c}) AS {c}"),
                false => format!("l.{c} AS {c}"),
            }
        })
        .collect();
    out.extend(columns.iter().map(|(c, name)| format!("r.{} AS {}", quote(c), quote(name))));
    out.push(format!("(l.{SEQ} IS NOT NULL AND r.{SEQ} IS NOT NULL) AS {HIT}"));
    out.push(order_column());
    join_on_keys(&out, left.0, right_from, plans, how, "")
}

/// Rows that only exist on the right come after all others.
fn order_column() -> String {
    format!("COALESCE(l.{SEQ}, r.{SEQ} + {}) AS {ORDER}", 1u64 << 63)
}

fn join_on_keys(items: &[String], left_from: &str, right_from: &str, plans: &[KeyPlan], how: &str, filter: &str) -> String {
    let with_keys = |exprs: Vec<&String>, from: &str| {
        let keys: Vec<String> = exprs.iter().enumerate().map(|(i, e)| format!("{e} AS __k{i}")).collect();
        format!("(SELECT *, {} FROM {from})", keys.join(", "))
    };
    let on: Vec<String> = (0..plans.len()).map(|i| format!("l.__k{i} = r.__k{i}")).collect();
    format!(
        "SELECT {} FROM {} l {} JOIN {} r ON {} {filter} ORDER BY l.{SEQ} NULLS LAST, r.{SEQ} NULLS LAST",
        items.join(", "),
        with_keys(plans.iter().map(|p| &p.left).collect(), left_from),
        how.to_ascii_uppercase(),
        with_keys(plans.iter().map(|p| &p.right).collect(), right_from),
        on.join(" AND ")
    )
}

// --- Change capture -----------------------------------------------------------------------------

pub const CHANGE_TYPE: &str = "change_type";
pub const CHANGED_COLUMNS: &str = "changed_columns";

/// Which columns count as a change.
pub fn compared_columns(schema: &Schema, keys: &[String], compare: &[String], ignore: &[String]) -> Result<Vec<String>> {
    for c in keys.iter().chain(compare).chain(ignore) {
        column(schema, c, "input")?;
    }
    if let Some(c) = [CHANGE_TYPE, CHANGED_COLUMNS].iter().find(|c| schema.column_with_name(c).is_some()) {
        bail!("the inputs already have a column '{c}', which this node adds; rename it first");
    }
    if let Some(k) = keys.iter().find(|k| compare.contains(k)) {
        bail!("'{k}' is a key, so it cannot change; take it out of compare");
    }
    let names = schema.fields().iter().map(|f| f.name()).filter(|n| !keys.contains(n) && !ignore.contains(n));
    Ok(names.filter(|n| compare.is_empty() || compare.contains(n)).cloned().collect())
}

/// Compare `after` (left) with `before` (right), which have the same columns. Rows of `after` keep
/// their order; deleted rows follow in the order of `before`. [`HIT`] marks keys found on both sides.
pub fn changes_sql(
    after: &str,
    before: &str,
    schema: &Schema,
    plans: &[KeyPlan],
    compared: &[String],
    keep_unchanged: bool,
) -> String {
    let (no_after, no_before) = (format!("l.{SEQ} IS NULL"), format!("r.{SEQ} IS NULL"));
    let mut items: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| {
            let c = quote(f.name());
            format!("CASE WHEN {no_after} THEN r.{c} ELSE l.{c} END AS {c}")
        })
        .collect();
    let differs = |c: &String| format!("(l.{0} IS DISTINCT FROM r.{0})", quote(c));
    let any = match compared.is_empty() {
        true => "false".to_string(),
        false => compared.iter().map(differs).collect::<Vec<_>>().join(" OR "),
    };
    items.push(format!(
        "CASE WHEN {no_before} THEN 'insert' WHEN {no_after} THEN 'delete' WHEN {any} THEN 'update' ELSE 'unchanged' END \
         AS {CHANGE_TYPE}"
    ));
    let names: Vec<String> = compared
        .iter()
        .map(|c| format!("CASE WHEN {} THEN '{}' END", differs(c), c.replace('\'', "''")))
        .collect();
    items.push(match names.is_empty() {
        true => format!("CAST(NULL AS VARCHAR) AS {CHANGED_COLUMNS}"),
        false => format!(
            "CASE WHEN {no_before} OR {no_after} OR NOT ({any}) THEN NULL ELSE concat_ws(',', {}) END AS {CHANGED_COLUMNS}",
            names.join(", ")
        ),
    });
    items.push(format!("NOT ({no_after} OR {no_before}) AS {HIT}"));
    items.push(order_column());
    let filter = match keep_unchanged {
        true => String::new(),
        false => format!("WHERE {no_before} OR {no_after} OR {any}"),
    };
    join_on_keys(&items, after, before, plans, "full", &filter)
}

/// A key column with empty values, as two expressions that are never NULL, so that a row with an
/// empty part in its key is still recognised the next day.
pub fn key_with_nulls(left: &str, right: &str) -> [KeyPlan; 2] {
    let text = |e: &str| format!("COALESCE(CAST({e} AS VARCHAR), '')");
    let empty = |e: &str| format!("{e} IS NULL");
    [(text(left), text(right)), (empty(left), empty(right))]
        .map(|(l, r)| KeyPlan { label: right.to_string(), left: l, right: r, risk: KeyRisk::None })
}

// --- Aggregate ----------------------------------------------------------------------------------

/// Whether a result adds up floating-point numbers.
pub fn sums_floats(schema: &Schema, results: &[AggregateResult]) -> bool {
    results.iter().any(|r| {
        let column = r.column.as_deref().and_then(|c| schema.field_with_name(c).ok());
        matches!(r.function.as_str(), "sum" | "avg") && column.is_some_and(|f| f.data_type().is_floating())
    })
}

pub fn aggregate_sql(table: &str, schema: &Schema, group_by: &[String], results: &[AggregateResult]) -> Result<String> {
    let mut items = Vec::new();
    for g in group_by {
        items.push(quote(column(schema, g, "input")?.name()));
    }
    let groups = items.join(", ");
    for r in results {
        let expr = match &r.column {
            None => "count(*)".to_string(),
            Some(c) => {
                let f = column(schema, c, "input")?;
                let q = quote(f.name());
                let number = family(f.data_type()) == Family::Number;
                match r.function.as_str() {
                    "sum" | "avg" if !number => {
                        bail!("{}: {}({c}) needs a number, but '{c}' is {}", r.name, r.function, describe(f.data_type()))
                    }
                    // The average of whole numbers would otherwise be floating-point.
                    "avg" if f.data_type().is_integer() => format!("avg(CAST({q} AS DECIMAL(20, 0)))"),
                    "count_distinct" => format!("count(DISTINCT {q})"),
                    other => format!("{other}({q})"),
                }
            }
        };
        items.push(format!("{expr} AS {}", quote(&r.name)));
    }
    let tail = if groups.is_empty() { String::new() } else { format!(" GROUP BY {groups} ORDER BY {groups}") };
    Ok(format!("SELECT {} FROM {}{tail}", items.join(", "), quote(table)))
}

// --- Union --------------------------------------------------------------------------------------

/// Output schema of a union by column name; the first input sets the column order.
/// `inputs` holds the name to show and the schema of each.
pub fn union_schema(inputs: &[(&str, &Schema)], fill_missing: bool) -> Result<Schema> {
    let mut names: Vec<&str> = Vec::new();
    for (_, s) in inputs {
        for f in s.fields() {
            if !names.contains(&f.name().as_str()) {
                names.push(f.name());
            }
        }
    }
    let mut problems = Vec::new();
    for (label, s) in inputs {
        let missing: Vec<&str> = names.iter().copied().filter(|n| s.column_with_name(n).is_none()).collect();
        if !missing.is_empty() && !fill_missing {
            problems.push(format!("'{label}' has no {}", missing.join(", ")));
        }
    }
    if !problems.is_empty() {
        bail!(
            "UNION_COLUMN_MISMATCH: {}; add them, or set missing_columns = \"null_fill\"",
            problems.join("; ")
        );
    }
    let mut fields = Vec::with_capacity(names.len());
    for n in &names {
        let mut common: Option<(&str, DataType)> = None;
        for (label, s) in inputs {
            let Some((_, f)) = s.column_with_name(n) else { continue };
            common = Some(match common {
                None => (*label, f.data_type().clone()),
                Some((first, t)) => {
                    let c = common_type(&t, f.data_type()).with_context(|| {
                        format!(
                            "UNION_TYPE_MISMATCH: '{n}' is {} in '{first}' but {} in '{label}'; convert one of them first",
                            describe(&t),
                            describe(f.data_type())
                        )
                    })?;
                    (first, c)
                }
            });
        }
        fields.push(Field::new(*n, common.map_or(DataType::Null, |(_, t)| t), true));
    }
    Ok(Schema::new(fields))
}

/// Bring one batch to the schema of the union.
pub fn align(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    let options = CastOptions { safe: false, ..Default::default() };
    let columns = target
        .fields()
        .iter()
        .map(|f| match batch.column_by_name(f.name()) {
            Some(c) => Ok(cast_with_options(c, f.data_type(), &options)?),
            None => Ok(new_null_array(f.data_type(), batch.num_rows())),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(target.clone(), columns)?)
}

/// Drop rows that are the same in every column.
pub fn distinct_sql(table: &str, schema: &Schema) -> String {
    let cols: Vec<String> = schema.fields().iter().map(|f| quote(f.name())).collect();
    format!("SELECT DISTINCT * FROM {} ORDER BY {}", quote(table), cols.join(", "))
}

/// The type that holds the values of both without losing anything, if there is one.
fn common_type(a: &DataType, b: &DataType) -> Option<DataType> {
    if a == b {
        return Some(a.clone());
    }
    let digits = |t: &DataType| match t {
        DataType::Decimal128(p, s) => Some((*p as i16 - *s as i16, *s)),
        t if t.is_integer() => Some((20, 0)),
        _ => None,
    };
    match (family(a), family(b)) {
        (Family::Text, Family::Text) => Some(DataType::Utf8),
        (Family::Timestamp, Family::Timestamp) => Some(a.clone()),
        (Family::Number, Family::Number) if a.is_integer() && b.is_integer() => Some(DataType::Int64),
        (Family::Number, Family::Number) => {
            let ((ia, sa), (ib, sb)) = (digits(a)?, digits(b)?);
            let scale = sa.max(sb);
            let precision = ia.max(ib) + scale as i16;
            (precision <= 38).then(|| DataType::Decimal128(precision as u8, scale))
        }
        (Family::Unknown, _) if *a == DataType::Null => Some(b.clone()),
        (_, Family::Unknown) if *b == DataType::Null => Some(a.clone()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn union_types_widen_only_without_loss() {
        let d = |p, s| DataType::Decimal128(p, s);
        assert_eq!(common_type(&d(18, 2), &d(10, 4)), Some(d(20, 4)));
        assert_eq!(common_type(&d(18, 2), &DataType::Int64), Some(d(22, 2)));
        assert_eq!(common_type(&d(38, 2), &d(38, 10)), None);
        assert_eq!(common_type(&DataType::Utf8, &DataType::Int64), None);
        assert_eq!(common_type(&d(18, 2), &DataType::Float64), None);
    }
}
