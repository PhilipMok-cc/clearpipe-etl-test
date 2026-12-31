//! Rows as JSON: `{"apps": [{"app_id": "A1", "amount": "12.50"}]}` to columns and back.
//!
//! Money is text in JSON, because many programs turn JSON numbers into floating point.

use std::sync::Arc;

use anyhow::Context;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Timelike};
use chrono_tz::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, RecordBatch, RecordBatchOptions,
    StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Date32Type, Decimal128Type, Field, Float64Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType, UInt64Type};
use engine::convert::{field_type_to_arrow, format_cell};
use ir::tree::TreePath;
use ir::{ColumnSpec, FieldType};
use serde_json::Value;

use crate::mapping::Placed;

/// What is wrong with a request, for the program that sent it.
#[derive(Debug, Clone, PartialEq)]
pub struct Refused {
    pub code: &'static str,
    pub message: String,
}

fn refused<T>(code: &'static str, message: String) -> Result<T, Refused> {
    Err(Refused { code, message })
}

/// A row that was sent.
struct Row<'a> {
    /// Its place, for messages: `apps[1]`.
    at: String,
    /// What it is inside of, from the top, and the row itself at the end. Lists do not count.
    levels: Vec<&'a Value>,
}

/// The rows of every input of a JSON body, in the order of `inputs`.
#[cfg(test)]
pub fn read_inputs(body: &[u8], inputs: &[Placed]) -> Result<Vec<(String, RecordBatch)>, Refused> {
    inputs_of(&read_body(body)?, inputs)
}

pub fn read_body(body: &[u8]) -> Result<Value, Refused> {
    serde_json::from_slice(body).map_err(|e| Refused { code: "invalid_json", message: format!("the body is not JSON: {e}") })
}

/// The same for XML, as [`connectors::tree::xml_to_json`] gives it. The place of every input begins
/// at the outermost element. All values are text, and times with an offset are turned into `zone`.
pub fn xml_inputs(value: &Value, inputs: &[Placed], zone: Tz) -> Result<Vec<(String, RecordBatch)>, Refused> {
    let mapped = inputs.iter().any(|i| i.mapped);
    let Some((root, content)) = value.as_object().and_then(|o| o.iter().next()) else {
        return refused("invalid_body", "the XML has no element".to_string());
    };
    if content.is_null() || content.as_str().is_some_and(|s| s.trim().is_empty()) {
        return refused("missing_input", format!("'{root}' is empty"));
    }
    if let (false, Some(o)) = (mapped, content.as_object()) {
        if let Some(k) = o.keys().find(|k| !about_xml(k) && !inputs.iter().any(|i| i.input.name == **k)) {
            let names = inputs.iter().map(|i| i.input.name.as_str()).collect::<Vec<_>>().join(", ");
            return refused("unknown_input", format!("there is no input '{k}' in '{root}' (inputs: {names})"));
        }
    }
    let mut out = Vec::with_capacity(inputs.len());
    let mut found = false;
    for i in inputs {
        let (rows, there) = find_rows(value, i, true)?;
        found |= there;
        if !there && mapped && !i.mapped {
            return refused("missing_input", format!("there is nothing at '{0}'; send an empty element <{1}/> when it has no rows", i.rows.join("/"), i.input.name));
        }
        out.push((i.input.name.clone(), read_rows(&rows, i, !i.mapped, Some(zone))?));
    }
    // XML writes an empty list by leaving it out, but a call without anything is a mistake.
    if !found {
        let places = inputs.iter().map(|i| i.rows.join("/")).collect::<Vec<_>>().join(", ");
        return refused("missing_input", format!("there is nothing at any of these places: {places}"));
    }
    Ok(out)
}

/// Attributes that say something about the XML and nothing about the data.
fn about_xml(name: &str) -> bool {
    ["", "@type", "@schemaLocation", "@noNamespaceSchemaLocation", "@encodingStyle"].contains(&name)
}

/// The same for what is no longer text.
pub fn inputs_of(value: &Value, inputs: &[Placed]) -> Result<Vec<(String, RecordBatch)>, Refused> {
    let names = || inputs.iter().map(|i| i.rows.join("/")).collect::<Vec<_>>().join(", ");
    let given = value.as_object();
    // Another system decides what else is in a body that has to be mapped.
    if !inputs.iter().any(|i| i.mapped) {
        let Some(given) = given else {
            return refused("invalid_body", format!("the body must be an object with a list for each input: {}", names()));
        };
        if let Some(k) = given.keys().find(|k| !inputs.iter().any(|i| i.input.name == **k)) {
            return refused("unknown_input", format!("there is no input '{k}' (inputs: {})", names()));
        }
    }
    let mut out = Vec::with_capacity(inputs.len());
    for i in inputs {
        let name = &i.input.name;
        let rows = if i.mapped {
            mapped_rows(value, i)?
        } else {
            match given.and_then(|g| g.get(name)) {
                Some(Value::Array(rows)) => {
                    rows.iter().enumerate().map(|(n, r)| Row { at: format!("{name}[{n}]"), levels: vec![r] }).collect()
                }
                Some(_) => return refused("invalid_body", format!("'{name}' must be a list of rows")),
                None => return refused("missing_input", format!("input '{name}' is missing; send [] when it has no rows")),
            }
        };
        out.push((name.clone(), read_rows(&rows, i, !i.mapped, None)?));
    }
    Ok(out)
}

fn mapped_rows<'a>(body: &'a Value, i: &Placed) -> Result<Vec<Row<'a>>, Refused> {
    let (rows, found) = find_rows(body, i, false)?;
    if !found {
        return refused("missing_input", format!("there is nothing at '{}'; send [] when it has no rows", i.rows.join("/")));
    }
    Ok(rows)
}

/// The rows at `i.rows`, and whether anything is there. Lists on the way are followed, and an
/// object that is not in a list is one row.
fn find_rows<'a>(body: &'a Value, i: &Placed, xml: bool) -> Result<(Vec<Row<'a>>, bool), Refused> {
    fn walk<'a>(
        v: &'a Value,
        names: &[String],
        at: &str,
        levels: &mut Vec<&'a Value>,
        rows: &mut Vec<Row<'a>>,
        missing: &mut bool,
        xml: bool,
    ) -> Result<(), Refused> {
        let here = if at.is_empty() { "body" } else { at };
        match (v, names) {
            (Value::Array(all), _) => {
                for (n, x) in all.iter().enumerate() {
                    if x.is_null() {
                        return refused("invalid_body", format!("{here}[{n}] must not be null"));
                    }
                    walk(x, names, &format!("{here}[{n}]"), levels, rows, missing, xml)?;
                }
            }
            (Value::Null, _) => {}
            // Only the line breaks between two tags.
            (Value::String(s), _) if xml && s.trim().is_empty() => {}
            (_, []) => {
                let mut levels = levels.clone();
                levels.push(v);
                rows.push(Row { at: here.to_string(), levels });
            }
            (Value::Object(o), [first, rest @ ..]) => match o.get(first) {
                None => *missing = true,
                Some(x) => {
                    let at = if at.is_empty() { first.clone() } else { format!("{at}/{first}") };
                    levels.push(v);
                    walk(x, rest, &at, levels, rows, missing, xml)?;
                    levels.pop();
                }
            },
            _ => return refused("invalid_body", format!("{here} must be an object")),
        }
        Ok(())
    }
    let (mut rows, mut missing) = (Vec::new(), false);
    walk(body, &i.rows, "", &mut Vec::new(), &mut rows, &mut missing, xml)?;
    let found = !(rows.is_empty() && missing);
    Ok((rows, found))
}

/// What a message in JSON holds.
pub fn read_message(body: &[u8]) -> Result<Value, Refused> {
    serde_json::from_slice(body).map_err(|e| Refused { code: "invalid_json", message: format!("the message is not JSON: {e}") })
}

/// A message that is one row of `input`. A topic has other readers too, so it may hold columns that
/// this one does not know.
pub fn row_of(message: &Value, input: &Placed) -> Result<RecordBatch, Refused> {
    if !message.is_object() {
        return refused("invalid_body", "the message must be an object with the columns".to_string());
    }
    let at = if input.mapped { "message".to_string() } else { format!("{}[0]", input.input.name) };
    read_rows(&[Row { at, levels: vec![message] }], input, false, None)
}

/// `strict` refuses what the input does not have, so that a wrong name does not go unnoticed.
fn read_rows(rows: &[Row], from: &Placed, strict: bool, xml: Option<Tz>) -> Result<RecordBatch, Refused> {
    let input = &from.input;
    for r in rows.iter().filter(|_| strict) {
        let Some(Value::Object(o)) = r.levels.last() else {
            return refused("invalid_body", format!("{} must be an object with the columns", r.at));
        };
        if let Some(k) = o.keys().find(|k| !input.columns.iter().any(|c| c.name == **k) && !(xml.is_some() && about_xml(k))) {
            let known: Vec<&str> = input.columns.iter().map(|c| c.name.as_str()).collect();
            return refused("unknown_column", format!("{}: unknown column '{k}' (columns: {})", r.at, known.join(", ")));
        }
    }
    let mut fields = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();
    for (c, path) in input.columns.iter().zip(&from.paths) {
        fields.push(Field::new(&c.name, field_type_to_arrow(&c.field_type), true));
        columns.push(read_column(rows, c, path, xml)?);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
        .map_err(|e| Refused { code: "invalid_body", message: e.to_string() })
}

fn read_column(rows: &[Row], c: &ColumnSpec, path: &TreePath, xml: Option<Tz>) -> Result<ArrayRef, Refused> {
    let own = match xml {
        Some(zone) => rows.iter().map(|r| xml_cell(r, c, path, zone)).collect::<Result<Vec<_>, _>>()?,
        None => Vec::new(),
    };
    let cells = || {
        rows.iter().enumerate().map(|(n, r)| match own.get(n) {
            Some(v) => Ok((r, v.as_ref())),
            None => cell(r, c, path),
        })
    };
    // `want` turns a value into what the column holds, or says what it should have been.
    fn all<'a, T>(
        cells: impl Iterator<Item = Result<(&'a Row<'a>, Option<&'a Value>), Refused>>,
        path: &TreePath,
        want: impl Fn(&'a Value) -> Result<T, String>,
    ) -> Result<Vec<Option<T>>, Refused> {
        cells
            .map(|x| match x? {
                (_, None) => Ok(None),
                (r, Some(v)) => {
                    want(v).map(Some).map_err(|m| Refused { code: "invalid_value", message: format!("{} {m}", place(r, path)) })
                }
            })
            .collect()
    }
    Ok(match &c.field_type {
        FieldType::String => {
            Arc::new(StringArray::from(all(cells(), path, |v| v.as_str().ok_or_else(|| "must be text in quotes".to_string()))?))
        }
        FieldType::Int64 => Arc::new(Int64Array::from(all(cells(), path, |v| {
            let n = v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok()));
            n.ok_or_else(|| "must be a whole number".to_string())
        })?)),
        FieldType::Boolean => {
            Arc::new(BooleanArray::from(all(cells(), path, |v| v.as_bool().ok_or_else(|| "must be true or false".to_string()))?))
        }
        FieldType::Date => Arc::new(Date32Array::from(all(cells(), path, |v| {
            let d = v.as_str().filter(|s| s.len() == 10).and_then(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d").ok());
            let d = d.ok_or_else(|| "must be a date such as \"2026-12-31\"".to_string())?;
            Ok(d.signed_duration_since(NaiveDate::default()).num_days() as i32)
        })?)),
        FieldType::Timestamp => Arc::new(TimestampMicrosecondArray::from(all(cells(), path, |v| {
            let t = v.as_str().and_then(|s| {
                ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"].iter().find_map(|f| NaiveDateTime::parse_from_str(s, f).ok())
            });
            let t = t.ok_or_else(|| "must be a time such as \"2026-12-31T23:59:59\", without a time zone".to_string())?;
            Ok(t.and_utc().timestamp_micros())
        })?)),
        FieldType::Decimal { precision, scale } => {
            let (p, s) = (*precision, *scale);
            let numbers = all(cells(), path, |v| match v {
                Value::String(t) => decimal(t, p, s).ok_or_else(|| format!("must be an amount with up to {} digits before and {s} after the point", p as i8 - s)),
                Value::Number(n) if n.is_i64() => {
                    decimal(&n.to_string(), p, s).ok_or_else(|| format!("must have up to {} digits before the point", p as i8 - s))
                }
                _ => Err("must be written as text, such as \"12.50\", so that no digit is lost".to_string()),
            })?;
            Arc::new(Decimal128Array::from(numbers).with_precision_and_scale(p, s).expect("checked when the file was read"))
        }
        FieldType::Double => Arc::new(Float64Array::from(all(cells(), path, |v| {
            let n = v.as_f64().or_else(|| v.as_str().and_then(ir::parse_double));
            n.map(|n| n + 0.0).ok_or_else(|| "must be a number".to_string())
        })?)),
    })
}

/// The text of one cell, written as JSON would have it.
fn xml_cell(r: &Row, c: &ColumnSpec, path: &TreePath, zone: Tz) -> Result<Option<Value>, Refused> {
    let (_, Some(v)) = cell(r, c, path)? else { return Ok(None) };
    let v = match v {
        Value::Array(_) => return refused("invalid_value", format!("{} is there more than once, so it is not a single value", place(r, path))),
        // An element with attributes has its text in here.
        Value::Object(o) => match o.get("") {
            None => return refused("invalid_value", format!("{} has other elements inside, so it is not a single value", place(r, path))),
            Some(v) => v,
        },
        v => v,
    };
    let text = v.as_str().unwrap_or_default();
    let short = text.trim();
    let string = c.field_type == FieldType::String;
    if (string && text.is_empty()) || (!string && short.is_empty()) {
        return match c.nullable {
            true => Ok(None),
            false => refused("missing_value", format!("{} must not be empty", place(r, path))),
        };
    }
    Ok(Some(match &c.field_type {
        FieldType::String => text.into(),
        FieldType::Boolean => match short {
            "true" | "1" => true.into(),
            "false" | "0" => false.into(),
            _ => short.into(),
        },
        // XML allows a zone after a date.
        FieldType::Date => {
            let after = short.get(10..).unwrap_or_default();
            let offset = after.len() == 6 && after.starts_with(['+', '-']) && after.as_bytes()[3] == b':';
            if after == "Z" || offset { short[..10].into() } else { short.into() }
        }
        FieldType::Timestamp => match DateTime::parse_from_rfc3339(short) {
            Ok(t) => t.with_timezone(&zone).naive_local().format("%Y-%m-%dT%H:%M:%S%.f").to_string().into(),
            Err(_) => short.into(),
        },
        _ => short.into(),
    }))
}

/// `apps[1].age`, or `apps[1]: '../customer/id'` for what is not directly in the row.
fn place(r: &Row, path: &TreePath) -> String {
    match (path.up, path.names.as_slice()) {
        (0, [one]) => format!("{}.{one}", r.at),
        _ => format!("{}: '{}'", r.at, written(path)),
    }
}

fn written(path: &TreePath) -> String {
    if path.names.is_empty() { ".".to_string() } else { "../".repeat(path.up) + &path.names.join("/") }
}

/// The value of one cell; `None` when it is empty and may be.
fn cell<'a>(r: &'a Row<'a>, c: &ColumnSpec, path: &TreePath) -> Result<(&'a Row<'a>, Option<&'a Value>), Refused> {
    let mut found = Some(r.levels[r.levels.len() - 1 - path.up]);
    for name in &path.names {
        found = match found {
            Some(Value::Object(o)) => o.get(name),
            None | Some(Value::Null) => None,
            Some(Value::Array(_)) => {
                return refused("invalid_value", format!("{} goes through a list, so it is not a single value", place(r, path)));
            }
            Some(_) => return refused("invalid_value", format!("{} cannot be found: '{name}' would have to be in an object", place(r, path))),
        };
    }
    match found {
        Some(Value::Null) | None if c.nullable => Ok((r, None)),
        Some(Value::Null) => refused("missing_value", format!("{} must not be null", place(r, path))),
        None => refused("missing_column", format!("{} has no '{}'", r.at, written(path))),
        Some(v) => Ok((r, Some(v))),
    }
}

/// Exact, without rounding: `None` when the number does not fit.
fn decimal(text: &str, precision: u8, scale: i8) -> Option<i128> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(d) => (true, d),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    let plain = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if whole.is_empty() || !plain(whole) || !plain(part) || (digits.contains('.') && part.is_empty()) {
        return None;
    }
    let part = part.trim_end_matches('0');
    let scale = scale as usize;
    if part.len() > scale || whole.trim_start_matches('0').len() + scale > precision as usize {
        return None;
    }
    let all = format!("{whole}{part:0<scale$}");
    let n: i128 = all.trim_start_matches('0').parse().or_else(|e| if all.bytes().all(|b| b == b'0') { Ok(0) } else { Err(e) }).ok()?;
    Some(if negative { -n } else { n })
}

/// `{"result": [{…}], …}`
pub fn write_outputs(outputs: &[(String, Vec<RecordBatch>)]) -> anyhow::Result<Vec<u8>> {
    let mut out = vec![b'{'];
    for (i, (name, batches)) in outputs.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        serde_json::to_writer(&mut out, name)?;
        out.extend(b":[");
        let mut first = true;
        for b in batches {
            write_rows(&mut out, b, &mut first)?;
        }
        out.push(b']');
    }
    out.push(b'}');
    Ok(out)
}

/// Every row as an object of its own, with the value of the column `key`.
pub fn write_each(b: &RecordBatch, key: Option<&str>) -> anyhow::Result<Vec<(Option<String>, Vec<u8>)>> {
    let key = match key {
        None => None,
        Some(k) => Some(b.column_by_name(k).with_context(|| format!("there is no column “{k}”, so it cannot be the key of the message"))?),
    };
    let key = key.map(|c| cast(c, &DataType::Utf8)).transpose()?;
    let mut out = Vec::with_capacity(b.num_rows());
    for r in 0..b.num_rows() {
        let mut row = Vec::new();
        write_rows(&mut row, &b.slice(r, 1), &mut true)?;
        let key = key.as_ref().filter(|k| k.is_valid(r)).map(|k| k.as_string::<i32>().value(r).to_string());
        out.push((key, row));
    }
    Ok(out)
}

fn write_rows(out: &mut Vec<u8>, b: &RecordBatch, first: &mut bool) -> anyhow::Result<()> {
    let schema = b.schema();
    let names = schema.fields().iter().map(|f| serde_json::to_vec(f.name())).collect::<Result<Vec<_>, _>>()?;
    let columns = b.columns().iter().map(plain).collect::<anyhow::Result<Vec<_>>>()?;
    for r in 0..b.num_rows() {
        if !std::mem::take(first) {
            out.push(b',');
        }
        out.push(b'{');
        for (i, (name, c)) in names.iter().zip(&columns).enumerate() {
            if i > 0 {
                out.push(b',');
            }
            out.extend(name);
            out.push(b':');
            write_cell(out, c, r)?;
        }
        out.push(b'}');
    }
    Ok(())
}

/// Fewer types to write.
fn plain(c: &ArrayRef) -> anyhow::Result<ArrayRef> {
    let to = match c.data_type() {
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::UInt64 => return Ok(c.clone()),
        t if t.is_integer() => DataType::Int64,
        t if t.is_floating() => DataType::Float64,
        DataType::Timestamp(_, None) => DataType::Timestamp(TimeUnit::Microsecond, None),
        _ => return Ok(c.clone()),
    };
    Ok(cast(c, &to)?)
}

fn write_cell(out: &mut Vec<u8>, c: &ArrayRef, r: usize) -> anyhow::Result<()> {
    if c.is_null(r) {
        out.extend(b"null");
        return Ok(());
    }
    match c.data_type() {
        DataType::Utf8 => serde_json::to_writer(out, c.as_string::<i32>().value(r))?,
        DataType::Int64 => serde_json::to_writer(out, &c.as_primitive::<Int64Type>().value(r))?,
        DataType::UInt64 => serde_json::to_writer(out, &c.as_primitive::<UInt64Type>().value(r))?,
        // `null` for NaN, which JSON does not have.
        DataType::Float64 => serde_json::to_writer(out, &c.as_primitive::<Float64Type>().value(r))?,
        DataType::Boolean => serde_json::to_writer(out, &c.as_boolean().value(r))?,
        DataType::Decimal128(_, _) => serde_json::to_writer(out, &c.as_primitive::<Decimal128Type>().value_as_string(r))?,
        DataType::Date32 => match c.as_primitive::<Date32Type>().value_as_date(r) {
            Some(d) => serde_json::to_writer(out, &d.to_string())?,
            None => out.extend(b"null"),
        },
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            match DateTime::from_timestamp_micros(c.as_primitive::<TimestampMicrosecondType>().value(r)) {
                Some(t) => {
                    let f = if t.nanosecond() == 0 { "%Y-%m-%dT%H:%M:%S" } else { "%Y-%m-%dT%H:%M:%S%.6f" };
                    serde_json::to_writer(out, &t.format(f).to_string())?
                }
                None => out.extend(b"null"),
            }
        }
        _ => serde_json::to_writer(out, &format_cell(c, r))?,
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input() -> Vec<Placed> {
        let c = |n: &str, t: &str| ir::parse_column_spec(n, t, false).unwrap();
        vec![Placed::plain(ir::FlowInput {
            name: "apps".to_string(),
            columns: vec![
                c("id", "string!"), c("n", "int64?"), c("amt", "decimal(6, 2)!"), c("day", "date?"), c("at", "timestamp?"), c("ok", "bool?"),
            ],
        })]
    }

    fn read(body: &str) -> Result<Vec<(String, RecordBatch)>, Refused> {
        read_inputs(body.as_bytes(), &input())
    }

    #[test]
    fn rows_come_back_as_they_were_sent() {
        let sent = r#"{"apps":[{"id":"陳 \"A\"","n":-3,"amt":"1234.50","day":"2026-12-31","at":"2026-12-31T23:59:58","ok":true},{"amt":"-0.05","id":"b","n":null}]}"#;
        let rows = read(sent).unwrap();
        let back: Vec<_> = rows.into_iter().map(|(n, b)| (n, vec![b])).collect();
        assert_eq!(
            String::from_utf8(write_outputs(&back).unwrap()).unwrap(),
            r#"{"apps":[{"id":"陳 \"A\"","n":-3,"amt":"1234.50","day":"2026-12-31","at":"2026-12-31T23:59:58","ok":true},{"id":"b","n":null,"amt":"-0.05","day":null,"at":null,"ok":null}]}"#
        );
        let none = read(r#"{"apps":[]}"#).unwrap();
        assert_eq!((none[0].1.num_rows(), none[0].1.num_columns()), (0, 6));
    }

    #[test]
    fn amounts_are_never_rounded() {
        assert_eq!(decimal("12.5", 6, 2), Some(1250));
        assert_eq!(decimal("0012.500", 6, 2), Some(1250));
        assert_eq!(decimal("0", 6, 2), Some(0));
        assert_eq!(decimal("-0.01", 2, 2), Some(-1));
        for bad in ["12.505", "12345", "", ".", "1.", "1e3", "1,000", " 1", "--1"] {
            assert_eq!(decimal(bad, 6, 2), None, "{bad}");
        }
    }

    #[test]
    fn mistakes_have_a_place() {
        let e = |body: &str| {
            let r = read(body).unwrap_err();
            format!("{}: {}", r.code, r.message)
        };
        assert!(e("{").starts_with("invalid_json"));
        assert!(e("[]").contains("inputs") || e("[]").contains("each input: apps"));
        assert!(e("{}").contains("missing_input: input 'apps' is missing"));
        assert!(e(r#"{"apps":[],"more":[]}"#).contains("no input 'more' (inputs: apps)"));
        assert!(e(r#"{"apps":{}}"#).contains("must be a list"));
        assert!(e(r#"{"apps":[{"id":"a","amt":"1"},{"id":"b","amt":"1","age":3}]}"#).contains("apps[1]: unknown column 'age'"));
        assert!(e(r#"{"apps":[{"id":"a"}]}"#).contains("missing_column: apps[0] has no 'amt'"));
        assert!(e(r#"{"apps":[{"id":null,"amt":"1"}]}"#).contains("apps[0].id must not be null"));
        assert!(e(r#"{"apps":[{"id":1,"amt":"1"}]}"#).contains("apps[0].id must be text"));
        assert!(e(r#"{"apps":[{"id":"a","amt":1.5}]}"#).contains("apps[0].amt must be written as text"));
        assert!(e(r#"{"apps":[{"id":"a","amt":"1.505"}]}"#).contains("up to 4 digits before and 2 after"));
        assert!(e(r#"{"apps":[{"id":"a","amt":"1","day":"31/12/2026"}]}"#).contains("apps[0].day must be a date"));
    }
}
