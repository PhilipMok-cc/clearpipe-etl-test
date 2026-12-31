//! What a table allows in each column, so that rows it would refuse can be found before writing.

use anyhow::Result;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::compute::{cast, nullif};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Float64Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType,
};
use encoding_rs::Encoding;

/// The rules of a table for the columns that are written.
#[derive(Debug, Clone, Default)]
pub struct TableRules {
    /// One for each input column, in the order of the input.
    pub columns: Vec<ColumnRule>,
    /// Primary keys and unique indexes whose columns are all in the input.
    pub unique: Vec<UniqueKey>,
    /// The columns of the primary key under the names of the input, if it has them all.
    pub primary: Option<Vec<String>>,
    /// The names in the table, in quotes, in the order of `columns`; empty where they are those of
    /// the input.
    pub quoted: Vec<String>,
    /// The database keeps an empty text as NULL.
    pub empty_is_null: bool,
}

#[derive(Debug, Clone)]
pub struct ColumnRule {
    pub name: String,
    pub shown_type: String,
    pub not_null: bool,
    pub limit: Limit,
}

/// What fits a column. Whatever is not told here is left to the server, which then refuses the
/// whole write.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum Limit {
    #[default]
    None,
    Text { max: Option<usize>, unit: TextUnit, only: Charset },
    Whole { min: i128, max: i128 },
    /// Digits before the decimal point. Too many decimals are refused by the type alone.
    Amount { digits: i32, negative: bool },
    /// Digits from the first to the last that is not zero. The server rounds longer numbers.
    Significant(u32),
    /// The largest number, and whether NaN and infinity are allowed.
    Float { max: f64, special: bool },
    Time(TimeRange),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextUnit {
    Chars,
    Bytes,
    Utf16,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Charset {
    Any,
    /// Characters of up to 3 bytes in UTF-8, without most emoji.
    ThreeBytes,
    /// Lengths in bytes are counted in this encoding.
    Encoded(&'static Encoding),
}

/// Microseconds since 1970, both ends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeRange {
    pub from: i64,
    pub to: i64,
    /// The smallest step the column keeps.
    pub step: i64,
    /// SQL Server's `datetime`: milliseconds that end in 0, 3 or 7.
    pub thirds: bool,
}

impl TimeRange {
    pub const ALL: Self = Self { from: i64::MIN, to: i64::MAX, step: 1, thirds: false };

    /// `digits` decimals of a second.
    pub fn digits(digits: u32) -> Self {
        Self { step: 10i64.pow(6 - digits.min(6)), ..Self::ALL }
    }

    pub fn between(self, from: (i32, u32, u32), to: (i32, u32, u32)) -> Self {
        let day = |(y, m, d)| chrono::NaiveDate::from_ymd_opt(y, m, d).expect("a real date");
        let micros = |d: chrono::NaiveDate| d.and_time(chrono::NaiveTime::MIN).and_utc().timestamp_micros();
        Self { from: micros(day(from)), to: micros(day(to)) + 86_400_000_000 - 1, ..self }
    }
}

/// How a unique index treats rows with empty columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmptyKeys {
    /// They never clash.
    Differ,
    /// Empty equals empty.
    Same,
    /// As `Same`, but rows with all columns empty never clash.
    AllEmptyDiffer,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueKey {
    pub columns: Vec<String>,
    pub empty: EmptyKeys,
}

impl TableRules {
    /// Keep the keys whose columns are all written, under the names of the input. `keys` holds the
    /// names in the table.
    pub(crate) fn with_unique(
        mut self,
        keys: impl IntoIterator<Item = (Vec<String>, EmptyKeys)>,
        same: fn(&str, &str) -> bool,
    ) -> Self {
        for (columns, empty) in keys {
            let named: Option<Vec<String>> =
                columns.iter().map(|k| self.columns.iter().find(|c| same(&c.name, k)).map(|c| c.name.clone())).collect();
            if let Some(columns) = named.filter(|n| !n.is_empty()) {
                let key = UniqueKey { columns, empty };
                if !self.unique.contains(&key) {
                    self.unique.push(key);
                }
            }
        }
        self
    }

    /// How SQL has to name the column that the input calls `name`, where that is not the same.
    pub(crate) fn quoted(&self, name: &str) -> Option<&String> {
        self.quoted.get(self.columns.iter().position(|c| c.name == name)?)
    }

    /// Remember which key is the primary one. `key` holds the names in the table.
    pub(crate) fn with_primary(mut self, key: Option<Vec<String>>, same: fn(&str, &str) -> bool) -> Self {
        self.primary = key.filter(|k| !k.is_empty()).and_then(|k| {
            k.iter().map(|k| self.columns.iter().find(|c| same(&c.name, k)).map(|c| c.name.clone())).collect()
        });
        self
    }

    /// Whether some row of this shape could break a rule of its own.
    pub fn may_refuse(&self, input: &Schema) -> bool {
        self.columns.iter().zip(input.fields()).any(|(c, f)| c.not_null || c.limit.may_refuse(f.data_type()))
    }

    /// The values as the database keeps them, so far as that decides which ones are NULL.
    pub fn stored(&self, values: &ArrayRef) -> Result<ArrayRef> {
        if !self.empty_is_null || !values.data_type().is_string() {
            return Ok(values.clone());
        }
        let texts = cast(values, &DataType::Utf8)?;
        let empty = texts.as_string::<i32>().iter().map(|v| Some(v == Some(""))).collect();
        Ok(nullif(values, &empty)?)
    }

    /// Rows that break a rule, in order, with every reason. Reasons do not repeat the values, which
    /// may be personal data.
    pub fn check(&self, b: &RecordBatch) -> Result<Vec<(usize, String)>> {
        let mut bad = std::collections::BTreeMap::<usize, String>::new();
        for (rule, values) in self.columns.iter().zip(b.columns()) {
            let values = &if rule.not_null { self.stored(values)? } else { values.clone() };
            rule.check(values, &mut |row, why| {
                let reasons = bad.entry(row).or_default();
                if !reasons.is_empty() {
                    reasons.push_str("; ");
                }
                reasons.push_str(&format!("{}: {why}", rule.name));
            })?;
        }
        Ok(bad.into_iter().collect())
    }
}

impl Limit {
    pub(crate) fn text(max: Option<usize>, unit: TextUnit) -> Self {
        Self::Text { max, unit, only: Charset::Any }
    }

    fn may_refuse(&self, t: &DataType) -> bool {
        match (self, t) {
            (_, DataType::Null) | (Self::None, _) => false,
            // The server writes true and false in its own way.
            (Self::Text { .. }, DataType::Boolean) => false,
            (Self::Text { max: None, only: Charset::Any, .. }, _) => false,
            (Self::Amount { digits, negative: true }, DataType::Decimal128(p, s)) => *p as i32 - *s as i32 > *digits,
            (Self::Amount { digits, negative: true }, t) if t.is_integer() => *digits < 20,
            (Self::Significant(digits), DataType::Decimal128(p, _)) => *p as u32 > *digits,
            (Self::Whole { min, max }, DataType::Int64) => *min > i64::MIN as i128 || *max < i64::MAX as i128,
            (Self::Float { max, special }, _) => *max < f64::MAX || !special,
            (Self::Time(r), _) => *r != TimeRange::ALL,
            _ => true,
        }
    }
}

impl ColumnRule {
    fn check(&self, values: &ArrayRef, bad: &mut dyn FnMut(usize, String)) -> Result<()> {
        if self.not_null && values.logical_null_count() > 0 {
            let nulls = values.logical_nulls().expect("counted");
            (0..values.len()).filter(|r| nulls.is_null(*r)).for_each(|r| bad(r, "is empty, but the column must have a value".into()));
        }
        if !self.limit.may_refuse(values.data_type()) {
            return Ok(());
        }
        let shown = &self.shown_type;
        let too_big = || format!("the number does not fit {shown}");
        match &self.limit {
            Limit::None => {}
            Limit::Text { max, unit, only } => {
                let texts = cast(values, &DataType::Utf8)?;
                let max = max.unwrap_or(usize::MAX);
                for (r, v) in texts.as_string::<i32>().iter().enumerate() {
                    let Some(v) = v else { continue };
                    if let Err(why) = check_text(v, max, *unit, *only, shown) {
                        bad(r, why);
                    }
                }
            }
            Limit::Whole { min, max } => {
                each_number(values, 0, &mut |r, v| {
                    if v < *min || v > *max {
                        bad(r, too_big());
                    }
                })?;
            }
            Limit::Amount { digits, negative } => {
                let scale = match values.data_type() {
                    DataType::Decimal128(_, s) => *s,
                    _ => 0,
                };
                // Numbers of the input are whole numbers in units of its last decimal.
                let end = 10i128.checked_pow((digits + scale as i32).max(0) as u32).unwrap_or(i128::MAX);
                each_number(values, scale, &mut |r, v| {
                    if v >= end || v <= -end {
                        bad(r, too_big());
                    } else if v < 0 && !negative {
                        bad(r, format!("{shown} takes no negative numbers"));
                    }
                })?;
            }
            Limit::Significant(digits) => {
                let scale = match values.data_type() {
                    DataType::Decimal128(_, s) => *s,
                    _ => 0,
                };
                let end = 10u128.pow(*digits);
                each_number(values, scale, &mut |r, v| {
                    let mut v = v.unsigned_abs();
                    while v >= end && v % 10 == 0 {
                        v /= 10;
                    }
                    if v >= end {
                        bad(r, format!("the number has more than the {digits} digits that {shown} keeps, which would round it"));
                    }
                })?;
            }
            Limit::Float { max, special } => {
                let numbers = cast(values, &DataType::Float64)?;
                for (r, v) in numbers.as_primitive::<Float64Type>().iter().enumerate() {
                    match v {
                        Some(v) if !v.is_finite() && !special => bad(r, format!("{shown} cannot hold {v}")),
                        Some(v) if v.is_finite() && v.abs() > *max => bad(r, too_big()),
                        _ => {}
                    }
                }
            }
            Limit::Time(range) => {
                let times = cast(values, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
                for (r, v) in times.as_primitive::<TimestampMicrosecondType>().iter().enumerate() {
                    let Some(v) = v else { continue };
                    if v < range.from || v > range.to {
                        bad(r, format!("the date is outside the range of {shown}"));
                    } else if v % range.step != 0
                        || (range.thirds && !matches!(v.rem_euclid(10_000) / 1_000, 0 | 3 | 7))
                    {
                        bad(r, format!("the time has more decimals of a second than {shown} keeps, which would round it"));
                    }
                }
            }
        }
        Ok(())
    }
}

fn each_number(values: &ArrayRef, scale: i8, each: &mut dyn FnMut(usize, i128)) -> Result<()> {
    match values.data_type() {
        DataType::Decimal128(_, s) if *s == scale => {
            let numbers = values.as_primitive::<Decimal128Type>();
            numbers.iter().enumerate().for_each(|(r, v)| v.into_iter().for_each(|v| each(r, v)));
        }
        DataType::UInt64 | DataType::Decimal128(_, _) => {
            let numbers = cast(values, &DataType::Decimal128(38, scale))?;
            let numbers = numbers.as_primitive::<Decimal128Type>();
            numbers.iter().enumerate().for_each(|(r, v)| v.into_iter().for_each(|v| each(r, v)));
        }
        _ => {
            let numbers = cast(values, &DataType::Int64)?;
            let numbers = numbers.as_primitive::<Int64Type>();
            numbers.iter().enumerate().for_each(|(r, v)| v.into_iter().for_each(|v| each(r, v as i128)));
        }
    }
    Ok(())
}

fn check_text(v: &str, max: usize, unit: TextUnit, only: Charset, shown: &str) -> Result<(), String> {
    // No character takes more of any unit than it has bytes in UTF-8.
    let short = v.len() <= max;
    let encoded = match only {
        _ if v.is_ascii() => None,
        Charset::Any => None,
        Charset::ThreeBytes => match v.chars().find(|c| c.len_utf8() > 3) {
            Some(c) => return Err(format!("the column's character set has no '{c}'")),
            None => None,
        },
        Charset::Encoded(e) => match e.encode(v) {
            (_, _, true) => return Err(format!("the text has a character that the character set of {shown} lacks")),
            (bytes, ..) => Some(bytes.len()),
        },
    };
    if short {
        return Ok(());
    }
    let (length, what) = match unit {
        TextUnit::Chars => (v.chars().count(), "characters"),
        TextUnit::Utf16 => (v.encode_utf16().count(), "characters"),
        TextUnit::Bytes => (encoded.unwrap_or(v.len()), "bytes"),
    };
    match length > max {
        true => Err(format!("the text has {length} {what}, but {shown} holds {max}")),
        false => Ok(()),
    }
}

/// The encoding of a Windows code page.
pub(crate) fn code_page(number: i32) -> Option<&'static Encoding> {
    Some(match number {
        874 => encoding_rs::WINDOWS_874,
        932 => encoding_rs::SHIFT_JIS,
        936 => encoding_rs::GBK,
        949 => encoding_rs::EUC_KR,
        950 => encoding_rs::BIG5,
        1250 => encoding_rs::WINDOWS_1250,
        1251 => encoding_rs::WINDOWS_1251,
        1252 => encoding_rs::WINDOWS_1252,
        1253 => encoding_rs::WINDOWS_1253,
        1254 => encoding_rs::WINDOWS_1254,
        1255 => encoding_rs::WINDOWS_1255,
        1256 => encoding_rs::WINDOWS_1256,
        1257 => encoding_rs::WINDOWS_1257,
        1258 => encoding_rs::WINDOWS_1258,
        _ => return None,
    })
}

#[test]
fn numbers_that_are_not_exact() {
    use datafusion::arrow::array::Float64Array;
    let rule = |special| ColumnRule {
        name: "f".into(),
        shown_type: "real".into(),
        not_null: false,
        limit: Limit::Float { max: f32::MAX as f64, special },
    };
    let values = Float64Array::from(vec![Some(1.5), None, Some(3.5e38), Some(f64::NAN), Some(f64::NEG_INFINITY), Some(-3.4e38)]);
    let b = RecordBatch::try_from_iter([("f", std::sync::Arc::new(values) as ArrayRef)]).unwrap();
    let bad = |special| {
        let rules = TableRules { columns: vec![rule(special)], ..Default::default() };
        rules.check(&b).unwrap().into_iter().map(|(row, _)| row).collect::<Vec<_>>()
    };
    assert_eq!((bad(false), bad(true)), (vec![2, 3, 4], vec![2]));
}
