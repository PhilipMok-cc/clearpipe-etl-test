//! Avro messages to JSON values and back, by a schema.
//!
//! The values look the way services write JSON: amounts and dates are text, and a time is local
//! time without a zone. An amount goes through without any rounding.

use std::collections::HashMap;

use anyhow::{bail, Context, Result};
use apache_avro::schema::{InnerDecimalSchema, Name, UuidSchema};
use apache_avro::Schema;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use serde_json::{Map, Number, Value};

/// Records inside records, at most.
const DEEPEST: usize = 64;

/// A schema that is ready for use. Types refer to each other by their place in `types`.
#[derive(Debug)]
pub struct Codec {
    types: Vec<Type>,
    zone: Tz,
}

#[derive(Debug, Clone)]
enum Type {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    Text,
    Fixed(usize),
    Enum(Vec<String>),
    Array(usize),
    Map(usize),
    Union(Vec<usize>),
    Record(Vec<Field>),
    /// `fixed` is the number of bytes when it is always the same.
    Decimal { precision: usize, scale: usize, fixed: Option<usize> },
    /// Sixteen bytes; as text it is an ordinary [`Type::Text`].
    Uuid { sized: bool },
    Date,
    /// So many in a second.
    Time { per_second: i64, long: bool },
    /// `local` has no zone; others count from 1970 in UTC.
    Stamp { per_second: i64, local: bool },
}

#[derive(Debug, Clone)]
struct Field {
    name: String,
    at: usize,
    default: Option<Value>,
}

/// Why a row cannot be written.
#[derive(Debug, Clone, PartialEq)]
pub enum Unfit {
    /// No row fits: the columns and the schema do not belong together.
    Schema(String),
    /// A value of this row.
    Value(String),
}

impl Codec {
    /// `references` are the schemas that `schema` names.
    pub fn new(schema: &str, references: &[String], zone: &str) -> Result<Self> {
        let (main, others) = Schema::parse_str_with_list(schema, references).context("the Avro schema cannot be used")?;
        let mut b = Builder { types: vec![Type::Null], names: HashMap::new(), later: Vec::new() };
        // Their types get a place first, whatever the order in which they name each other.
        for s in &others {
            b.add(s)?;
        }
        let root = b.add(&main)?;
        for (at, name) in std::mem::take(&mut b.later) {
            let found = *b.names.get(&name).with_context(|| format!("the Avro schema names '{name}', which it does not define"))?;
            b.types[at] = Type::Union(vec![found]);
            b.one(at);
        }
        b.types[0] = Type::Union(vec![root]);
        b.one(0);
        Ok(Self { types: b.types, zone: zone.parse().ok().with_context(|| format!("unknown time zone '{zone}'"))? })
    }

    pub fn read(&self, bytes: &[u8]) -> Result<Value, String> {
        let mut rest = bytes;
        let v = self.take(0, &mut rest, 0)?;
        match rest.len() {
            0 => Ok(v),
            n => Err(format!("{n} bytes are left after the last field")),
        }
    }

    /// Write one row. Every column must have its field, and every field a column, a default or
    /// room for an empty value.
    pub fn write(&self, row: &Map<String, Value>) -> Result<Vec<u8>, Unfit> {
        let Type::Record(fields) = &self.types[self.real(0)] else {
            return Err(Unfit::Schema("the Avro schema is not a record".to_string()));
        };
        if let Some(k) = row.keys().find(|k| !fields.iter().any(|f| f.name == **k)) {
            return Err(Unfit::Schema(format!("the Avro schema has no field '{k}'")));
        }
        let mut out = Vec::new();
        for f in fields {
            match (row.get(&f.name), &f.default) {
                (Some(v), _) => self.put(f.at, v, &mut out).map_err(|m| Unfit::Value(format!("'{}' {m}", f.name)))?,
                (None, Some(d)) => self.put_default(f.at, d, &mut out).map_err(|m| Unfit::Schema(format!("the default of '{}' {m}", f.name)))?,
                (None, None) => self.put(f.at, &Value::Null, &mut out).map_err(|_| Unfit::Schema(format!("the Avro schema needs '{}'", f.name)))?,
            }
        }
        Ok(out)
    }

    /// Write a value that is not a record, such as the key of a message.
    pub fn write_value(&self, v: &Value) -> Result<Vec<u8>, Unfit> {
        if matches!(self.types[self.real(0)], Type::Record(_)) {
            return Err(Unfit::Schema("the Avro schema of the key is a record; it must be a single value".to_string()));
        }
        let mut out = Vec::new();
        self.put(0, v, &mut out).map_err(Unfit::Value)?;
        Ok(out)
    }

    /// Follow a type that only stands for another.
    fn real(&self, mut at: usize) -> usize {
        while let Type::Union(all) = &self.types[at] {
            match all.as_slice() {
                // See `Builder::one`.
                [one, same] if one == same => at = *one,
                _ => break,
            }
        }
        at
    }

    // ---- reading ----

    fn take(&self, at: usize, b: &mut &[u8], depth: usize) -> Result<Value, String> {
        if depth > DEEPEST {
            return Err("records are nested too deeply".to_string());
        }
        Ok(match &self.types[self.real(at)] {
            Type::Null => Value::Null,
            Type::Boolean => match bytes(b, 1)?[0] {
                0 => Value::Bool(false),
                1 => Value::Bool(true),
                _ => return Err("a boolean is neither 0 nor 1".to_string()),
            },
            Type::Int => int(b)?.into(),
            Type::Long => long(b)?.into(),
            Type::Float => number(f32::from_le_bytes(bytes(b, 4)?.try_into().expect("four bytes"))),
            Type::Double => number(f64::from_le_bytes(bytes(b, 8)?.try_into().expect("eight bytes"))),
            Type::Bytes => text(sized(b)?)?,
            Type::Text => text(sized(b)?)?,
            Type::Fixed(n) => text(bytes(b, *n)?)?,
            Type::Enum(symbols) => {
                let n = usize::try_from(int(b)?).ok().and_then(|n| symbols.get(n));
                n.ok_or("an enum has no such symbol")?.clone().into()
            }
            Type::Array(item) => {
                let mut all = Vec::new();
                while let Some(n) = block(b)? {
                    for _ in 0..n {
                        all.push(self.take(*item, b, depth + 1)?);
                    }
                }
                all.into()
            }
            Type::Map(item) => {
                let mut all = Map::new();
                while let Some(n) = block(b)? {
                    for _ in 0..n {
                        let Value::String(k) = text(sized(b)?)? else { unreachable!("text gives text") };
                        all.insert(k, self.take(*item, b, depth + 1)?);
                    }
                }
                all.into()
            }
            Type::Union(all) => {
                let n = usize::try_from(long(b)?).ok().and_then(|n| all.get(n));
                self.take(*n.ok_or("a union has no such branch")?, b, depth + 1)?
            }
            Type::Record(fields) => {
                let mut row = Map::new();
                for f in fields {
                    row.insert(f.name.clone(), self.take(f.at, b, depth + 1).map_err(|m| match m.starts_with('\'') {
                        true => m,
                        false => format!("'{}': {m}", f.name),
                    })?);
                }
                row.into()
            }
            Type::Decimal { scale, fixed, .. } => {
                let raw = match fixed {
                    Some(n) => bytes(b, *n)?,
                    None => sized(b)?,
                };
                decimal_text(raw, *scale)?.into()
            }
            Type::Uuid { sized: s } => {
                let raw = if *s { sized(b)? } else { bytes(b, 16)? };
                let hex = hex::encode(raw);
                if hex.len() != 32 {
                    return Err("a uuid does not have 16 bytes".to_string());
                }
                format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]).into()
            }
            Type::Date => {
                let day = NaiveDate::default().checked_add_signed(chrono::Duration::days(int(b)?.into()));
                day.ok_or("a date is out of range")?.to_string().into()
            }
            Type::Time { per_second, long: l } => {
                let n = if *l { long(b)? } else { int(b)?.into() };
                let t = u32::try_from(n.div_euclid(*per_second)).ok();
                let part = (n.rem_euclid(*per_second) * (1_000_000_000 / per_second)) as u32;
                let t = t.and_then(|s| NaiveTime::from_num_seconds_from_midnight_opt(s, part)).ok_or("a time is out of range")?;
                t.format(if t.nanosecond() == 0 { "%H:%M:%S" } else { "%H:%M:%S%.6f" }).to_string().into()
            }
            Type::Stamp { per_second, local } => {
                let n = long(b)?;
                let part = (n.rem_euclid(*per_second) * (1_000_000_000 / per_second)) as u32;
                let t = DateTime::from_timestamp(n.div_euclid(*per_second), part).ok_or("a time is out of range")?;
                let t = if *local { t.naive_utc() } else { t.with_timezone(&self.zone).naive_local() };
                t.format(if t.nanosecond() == 0 { "%Y-%m-%dT%H:%M:%S" } else { "%Y-%m-%dT%H:%M:%S%.6f" }).to_string().into()
            }
        })
    }

    // ---- writing ----

    fn put(&self, at: usize, v: &Value, out: &mut Vec<u8>) -> Result<(), String> {
        let must = |what: &str| Err(format!("must be {what}"));
        let whole = || match v {
            Value::Number(n) => n.as_i64(),
            Value::String(s) => scaled(s, 0).and_then(|n| i64::try_from(n).ok()),
            _ => None,
        };
        let float = || match v {
            Value::Number(n) => n.as_f64(),
            Value::String(s) => s.parse().ok().filter(|n: &f64| n.is_finite()),
            _ => None,
        };
        let at = self.real(at);
        match &self.types[at] {
            Type::Null if v.is_null() => {}
            Type::Union(all) => {
                // The branch that is made for the value, or else text, or else the first that can
                // take it: `12` as text must not turn into a number.
                let text = || all.iter().position(|t| v.is_string() && matches!(self.types[self.real(*t)], Type::Text));
                let first = all.iter().position(|t| self.is_for(*t, v)).or_else(text);
                let order = first.into_iter().chain((0..all.len()).filter(|n| Some(*n) != first));
                for n in order {
                    let mut one = Vec::new();
                    if self.put(all[n], v, &mut one).is_ok() {
                        put_long(out, n as i64);
                        out.extend(one);
                        return Ok(());
                    }
                }
                return Err(if v.is_null() { "must not be empty".to_string() } else { "fits no type of the Avro schema".to_string() });
            }
            _ if v.is_null() => return Err("must not be empty".to_string()),
            Type::Null => return must("empty"),
            Type::Boolean => match v {
                Value::Bool(b) => out.push(u8::from(*b)),
                _ => return must("true or false"),
            },
            Type::Int => match whole().and_then(|n| i32::try_from(n).ok()) {
                Some(n) => put_long(out, n.into()),
                None => return must("a whole number of up to 32 bits"),
            },
            Type::Long => match whole() {
                Some(n) => put_long(out, n),
                None => return must("a whole number of up to 64 bits"),
            },
            Type::Float => match float() {
                Some(n) => out.extend((n as f32).to_le_bytes()),
                None => return must("a number"),
            },
            Type::Double => match float() {
                Some(n) => out.extend(n.to_le_bytes()),
                None => return must("a number"),
            },
            Type::Bytes | Type::Text => match plain(v) {
                Some(t) => put_sized(out, t.as_bytes()),
                None => return must("a single value"),
            },
            Type::Fixed(n) => match plain(v).filter(|t| t.len() == *n) {
                Some(t) => out.extend(t.as_bytes()),
                None => return Err(format!("must have {n} bytes")),
            },
            Type::Enum(symbols) => match symbols.iter().position(|s| v.as_str() == Some(s)) {
                Some(n) => put_long(out, n as i64),
                None => return Err(format!("must be one of: {}", symbols.join(", "))),
            },
            Type::Decimal { precision, scale, fixed } => {
                let n = plain(v).and_then(|t| scaled(&t, *scale)).filter(|n| n.unsigned_abs().to_string().len() <= *precision);
                let Some(n) = n else { return Err(format!("does not fit decimal({precision}, {scale})")) };
                let all = n.to_be_bytes();
                match fixed {
                    None => put_sized(out, shortest(&all)),
                    Some(size) => {
                        let short = shortest(&all);
                        let Some(more) = size.checked_sub(short.len()) else { return Err(format!("does not fit into {size} bytes")) };
                        out.extend(std::iter::repeat_n(if n < 0 { 0xff } else { 0 }, more));
                        out.extend(short);
                    }
                }
            }
            Type::Uuid { sized } => {
                let raw = v.as_str().and_then(|s| hex::decode(s.replace('-', "")).ok()).filter(|b| b.len() == 16);
                match raw {
                    Some(b) if *sized => put_sized(out, &b),
                    Some(b) => out.extend(b),
                    None => return must("a uuid"),
                }
            }
            Type::Date => match v.as_str().and_then(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()) {
                Some(d) => put_long(out, d.signed_duration_since(NaiveDate::default()).num_days()),
                None => return must("a date"),
            },
            Type::Time { per_second, .. } => match v.as_str().and_then(|s| NaiveTime::parse_from_str(s, "%H:%M:%S%.f").ok()) {
                Some(t) => put_long(out, i64::from(t.num_seconds_from_midnight()) * per_second + i64::from(t.nanosecond()) / (1_000_000_000 / per_second)),
                None => return must("a time of the day"),
            },
            Type::Stamp { per_second, local } => {
                let Some(t) = v.as_str().and_then(|s| NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f").ok()) else {
                    return must("a date and time");
                };
                let t: DateTime<Utc> = match local {
                    true => t.and_utc(),
                    // Of a time that the clocks show twice, the first.
                    false => self.zone.from_local_datetime(&t).earliest().ok_or_else(|| format!("does not exist in {}", self.zone))?.to_utc(),
                };
                let part = i64::from(t.timestamp_subsec_nanos()) / (1_000_000_000 / per_second);
                put_long(out, t.timestamp().checked_mul(*per_second).and_then(|n| n.checked_add(part)).ok_or("is out of range")?);
            }
            Type::Array(_) | Type::Map(_) | Type::Record(_) => return Err("is a list or a record in the Avro schema, which a column cannot hold".to_string()),
        }
        Ok(())
    }

    /// Is this type made for the value, so that nothing about it changes?
    fn is_for(&self, at: usize, v: &Value) -> bool {
        match (&self.types[self.real(at)], v) {
            (Type::Null, v) => v.is_null(),
            (Type::Boolean, v) => v.is_boolean(),
            (Type::Int | Type::Long, v) => v.is_i64() && self.put(at, v, &mut Vec::new()).is_ok(),
            (Type::Double, v) => v.is_f64(),
            (Type::Decimal { .. } | Type::Date | Type::Stamp { .. } | Type::Time { .. } | Type::Uuid { .. } | Type::Enum(_), v) => {
                v.is_string() && self.put(at, v, &mut Vec::new()).is_ok()
            }
            _ => false,
        }
    }

    /// Defaults are written in a way of their own: bytes as text of which each letter is a byte,
    /// and logical types as what they are made of.
    fn put_default(&self, at: usize, v: &Value, out: &mut Vec<u8>) -> Result<(), String> {
        let at = self.real(at);
        let raw = || v.as_str().and_then(|s| s.chars().map(|c| u8::try_from(u32::from(c)).ok()).collect::<Option<Vec<u8>>>());
        let wrong = || "cannot be used".to_string();
        match &self.types[at] {
            Type::Union(all) => {
                for (n, t) in all.iter().enumerate() {
                    let mut one = Vec::new();
                    if self.put_default(*t, v, &mut one).is_ok() {
                        put_long(out, n as i64);
                        out.extend(one);
                        return Ok(());
                    }
                }
                return Err(wrong());
            }
            Type::Bytes | Type::Decimal { fixed: None, .. } | Type::Uuid { sized: true } => put_sized(out, &raw().ok_or_else(wrong)?),
            Type::Fixed(n) | Type::Decimal { fixed: Some(n), .. } => out.extend(raw().filter(|b| b.len() == *n).ok_or_else(wrong)?),
            Type::Uuid { sized: false } => out.extend(raw().filter(|b| b.len() == 16).ok_or_else(wrong)?),
            Type::Date | Type::Time { .. } | Type::Stamp { .. } => put_long(out, v.as_i64().ok_or_else(wrong)?),
            Type::Text => put_sized(out, v.as_str().ok_or_else(wrong)?.as_bytes()),
            Type::Array(item) => {
                let all = v.as_array().ok_or_else(wrong)?;
                if !all.is_empty() {
                    put_long(out, all.len() as i64);
                    all.iter().try_for_each(|v| self.put_default(*item, v, out))?;
                }
                put_long(out, 0);
            }
            Type::Map(item) => {
                let all = v.as_object().ok_or_else(wrong)?;
                if !all.is_empty() {
                    put_long(out, all.len() as i64);
                    for (k, v) in all {
                        put_sized(out, k.as_bytes());
                        self.put_default(*item, v, out)?;
                    }
                }
                put_long(out, 0);
            }
            Type::Record(fields) => {
                let row = v.as_object().ok_or_else(wrong)?;
                for f in fields {
                    self.put_default(f.at, row.get(&f.name).or(f.default.as_ref()).ok_or_else(wrong)?, out)?;
                }
            }
            _ => self.put(at, v, out)?,
        }
        Ok(())
    }
}

struct Builder {
    types: Vec<Type>,
    names: HashMap<Name, usize>,
    /// Places that stand for a name that had not been seen yet.
    later: Vec<(usize, Name)>,
}

impl Builder {
    /// Mark a place as another name for the only type in it. A real union has no type twice.
    fn one(&mut self, at: usize) {
        if let Type::Union(all) = &mut self.types[at] {
            let same = all[0];
            all.push(same);
        }
    }

    fn add(&mut self, s: &Schema) -> Result<usize> {
        let at = self.types.len();
        self.types.push(Type::Null);
        let name = match s {
            Schema::Record(r) => Some(&r.name),
            Schema::Enum(e) => Some(&e.name),
            Schema::Fixed(f) | Schema::Duration(f) => Some(&f.name),
            Schema::Decimal(d) => match &d.inner {
                InnerDecimalSchema::Fixed(f) => Some(&f.name),
                InnerDecimalSchema::Bytes => None,
            },
            Schema::Uuid(UuidSchema::Fixed(f)) => Some(&f.name),
            _ => None,
        };
        if let Some(n) = name {
            self.names.insert(n.clone(), at);
        }
        let stamp = |per_second, local| Type::Stamp { per_second, local };
        self.types[at] = match s {
            Schema::Null => Type::Null,
            Schema::Boolean => Type::Boolean,
            Schema::Int => Type::Int,
            Schema::Long => Type::Long,
            Schema::Float => Type::Float,
            Schema::Double => Type::Double,
            Schema::Bytes => Type::Bytes,
            Schema::String | Schema::Uuid(UuidSchema::String) => Type::Text,
            Schema::Fixed(f) => Type::Fixed(f.size),
            Schema::Enum(e) => Type::Enum(e.symbols.clone()),
            Schema::Array(a) => Type::Array(self.add(&a.items)?),
            Schema::Map(m) => Type::Map(self.add(&m.types)?),
            Schema::Union(u) => Type::Union(u.variants().iter().map(|v| self.add(v)).collect::<Result<_>>()?),
            Schema::Record(r) => {
                let mut fields = Vec::with_capacity(r.fields.len());
                for f in &r.fields {
                    fields.push(Field { name: f.name.clone(), at: self.add(&f.schema)?, default: f.default.clone() });
                }
                Type::Record(fields)
            }
            Schema::Decimal(d) => Type::Decimal {
                precision: d.precision.get(),
                scale: d.scale,
                fixed: match &d.inner {
                    InnerDecimalSchema::Fixed(f) => Some(f.size),
                    InnerDecimalSchema::Bytes => None,
                },
            },
            Schema::Uuid(UuidSchema::Bytes) => Type::Uuid { sized: true },
            Schema::Uuid(UuidSchema::Fixed(_)) => Type::Uuid { sized: false },
            Schema::Date => Type::Date,
            Schema::TimeMillis => Type::Time { per_second: 1000, long: false },
            Schema::TimeMicros => Type::Time { per_second: 1_000_000, long: true },
            Schema::TimestampMillis => stamp(1000, false),
            Schema::TimestampMicros => stamp(1_000_000, false),
            Schema::TimestampNanos => stamp(1_000_000_000, false),
            Schema::LocalTimestampMillis => stamp(1000, true),
            Schema::LocalTimestampMicros => stamp(1_000_000, true),
            Schema::LocalTimestampNanos => stamp(1_000_000_000, true),
            Schema::Ref { name } => {
                self.later.push((at, name.clone()));
                Type::Null
            }
            Schema::BigDecimal | Schema::Duration(_) => bail!("the Avro types 'big-decimal' and 'duration' are not supported"),
        };
        Ok(at)
    }
}

fn bytes<'a>(b: &mut &'a [u8], n: usize) -> Result<&'a [u8], String> {
    let (one, rest) = b.split_at_checked(n).ok_or("the message ends too early")?;
    *b = rest;
    Ok(one)
}

fn sized<'a>(b: &mut &'a [u8]) -> Result<&'a [u8], String> {
    let n = usize::try_from(long(b)?).map_err(|_| "a length is negative")?;
    bytes(b, n)
}

fn long(b: &mut &[u8]) -> Result<i64, String> {
    let mut n = 0u64;
    for i in 0..10 {
        let x = bytes(b, 1)?[0];
        n |= u64::from(x & 0x7f) << (7 * i);
        if x & 0x80 == 0 {
            return Ok((n >> 1) as i64 ^ -((n & 1) as i64));
        }
    }
    Err("a number is too long".to_string())
}

fn int(b: &mut &[u8]) -> Result<i32, String> {
    i32::try_from(long(b)?).map_err(|_| "a number does not fit 32 bits".to_string())
}

/// How many items follow; `None` at the end of the list.
fn block(b: &mut &[u8]) -> Result<Option<u64>, String> {
    let n = long(b)?;
    if n < 0 {
        // The size of the block in bytes, for those who want to skip it.
        long(b)?;
    }
    // Items without bytes are possible, but not that many.
    if n.unsigned_abs() > b.len().max(1000) as u64 {
        return Err("a list is longer than the message".to_string());
    }
    Ok((n != 0).then_some(n.unsigned_abs()))
}

fn text(b: &[u8]) -> Result<Value, String> {
    std::str::from_utf8(b).map(|t| t.to_string().into()).map_err(|_| "holds bytes that are not text".to_string())
}

/// The shortest text that gives the same number again, so that `0.1` stays `0.1`.
fn number(n: impl std::fmt::Display + Into<f64> + Copy) -> Value {
    if n.into().is_finite() { n.to_string().into() } else { Value::Null }
}

/// A single value as text.
fn plain(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(Number::to_string(n)),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn decimal_text(raw: &[u8], scale: usize) -> Result<String, String> {
    let negative = raw.first().is_some_and(|b| b & 0x80 != 0);
    let short = shortest(raw);
    if short.len() > 16 {
        return Err("an amount has more than 38 digits".to_string());
    }
    let mut all = [if negative { 0xff } else { 0 }; 16];
    all[16 - short.len()..].copy_from_slice(short);
    let n = i128::from_be_bytes(all);
    let digits = format!("{:0>1$}", n.unsigned_abs().to_string(), scale + 1);
    let (whole, part) = digits.split_at(digits.len() - scale);
    Ok(format!("{}{whole}{}{part}", if n < 0 { "-" } else { "" }, if scale > 0 { "." } else { "" }))
}

/// Without bytes at the front that only repeat the sign.
fn shortest(mut b: &[u8]) -> &[u8] {
    while let [first, second, ..] = b {
        if (*first == 0 && second & 0x80 == 0) || (*first == 0xff && second & 0x80 != 0) {
            b = &b[1..];
        } else {
            break;
        }
    }
    b
}

/// `12.5` with scale 2 is 1250; `None` when it is no number or digits would be lost.
fn scaled(text: &str, scale: usize) -> Option<i128> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(d) => (true, d),
        None => (false, text),
    };
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    let part = part.trim_end_matches('0');
    let plain = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if whole.is_empty() || !plain(whole) || !plain(part) || part.len() > scale {
        return None;
    }
    let n: i128 = format!("{whole}{part:0<scale$}").parse().ok()?;
    Some(if negative { -n } else { n })
}

fn put_long(out: &mut Vec<u8>, n: i64) {
    let mut n = ((n << 1) ^ (n >> 63)) as u64;
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn put_sized(out: &mut Vec<u8>, b: &[u8]) {
    put_long(out, b.len() as i64);
    out.extend(b);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn codec(fields: Value) -> Codec {
        let s = json!({ "type": "record", "name": "Txn", "namespace": "bank", "fields": fields });
        Codec::new(&s.to_string(), &[], "Asia/Hong_Kong").unwrap()
    }

    fn row(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn a_row_comes_back_as_it_was() {
        let amount = json!({ "type": "bytes", "logicalType": "decimal", "precision": 12, "scale": 2 });
        let c = codec(json!([
            { "name": "id", "type": "string" }, { "name": "amt", "type": amount }, { "name": "less", "type": ["null", amount] },
            { "name": "n", "type": ["null", "long"], "default": null },
            { "name": "day", "type": { "type": "int", "logicalType": "date" } },
            { "name": "at", "type": { "type": "long", "logicalType": "timestamp-millis" } },
            { "name": "here", "type": { "type": "long", "logicalType": "local-timestamp-micros" } },
            { "name": "kind", "type": { "type": "enum", "name": "Kind", "symbols": ["A", "B"] } },
            { "name": "rate", "type": "double" },
        ]));
        let r = json!({
            "id": "陳", "amt": "-1.28", "less": "9999999999.99", "n": -7, "day": "1969-12-31", "at": "2026-12-26T08:00:00.250000",
            "here": "2026-12-26T08:00:00", "kind": "B", "rate": "0.1"
        });
        assert_eq!(c.read(&c.write(&row(r.clone())).unwrap()).unwrap(), r);
        // 2026-12-26T00:00:00.250Z.
        let mut want = Vec::new();
        put_long(&mut want, 1_798_243_200_250);
        let b = c.write(&row(r)).unwrap();
        assert!(b.windows(want.len()).any(|w| w == want), "an instant is written in UTC");
    }

    #[test]
    fn says_what_does_not_fit() {
        let c = codec(json!([
            { "name": "amt", "type": { "type": "fixed", "name": "Amt", "size": 2, "logicalType": "decimal", "precision": 4, "scale": 2 } },
            { "name": "note", "type": "string", "default": "-" }, { "name": "n", "type": ["null", "int"] },
        ]));
        assert_eq!(c.read(&c.write(&row(json!({ "amt": "1.5" }))).unwrap()).unwrap(), json!({ "amt": "1.50", "note": "-", "n": null }));
        let e = |v: Value| c.write(&row(v)).unwrap_err();
        assert!(matches!(e(json!({ "amt": "1.555" })), Unfit::Value(m) if m.contains("decimal(4, 2)")));
        assert!(matches!(e(json!({ "amt": "100.00" })), Unfit::Value(_)));
        assert!(matches!(e(json!({ "amt": null })), Unfit::Value(m) if m == "'amt' must not be empty"));
        assert!(matches!(e(json!({ "note": "x" })), Unfit::Schema(m) if m.contains("needs 'amt'")));
        assert!(matches!(e(json!({ "amt": "1", "more": 1 })), Unfit::Schema(m) if m.contains("no field 'more'")));
        for broken in [&[][..], &[1], &[0, 1, 200], &[0, 1, 2, 65, 9], &[0, 1, 2, 65, 0, 0]] {
            assert!(c.read(broken).is_err(), "{broken:?}");
        }
    }

    #[test]
    fn schemas_may_name_each_other_and_themselves() {
        let person = json!({ "type": "record", "name": "Person", "namespace": "bank", "fields": [{ "name": "name", "type": "string" }] });
        let main = json!({ "type": "record", "name": "Txn", "namespace": "bank", "fields": [
            { "name": "by", "type": "Person" }, { "name": "before", "type": ["null", "Txn"], "default": null },
            { "name": "tags", "type": { "type": "array", "items": "string" } }] });
        let c = Codec::new(&main.to_string(), &[person.to_string()], "UTC").unwrap();
        // by.name = "a", before = { by.name = "b", before = null, tags = [] }, tags = ["x"]
        let b = [2, b'a', 2, 2, b'b', 0, 0, 2, 2, b'x', 0];
        assert_eq!(c.read(&b).unwrap(), json!({ "by": { "name": "a" }, "before": { "by": { "name": "b" }, "before": null, "tags": [] }, "tags": ["x"] }));
        assert!(Codec::new(&main.to_string(), &[], "UTC").is_err());
    }
}
