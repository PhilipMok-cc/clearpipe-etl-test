//! Writing fixed-width records, so that [`crate::stream_fixed`] reads the same values back.
//!
//! A value that does not fit its field stops the run: cutting it off or rounding it would only be
//! noticed by whoever receives the file.

use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, NaiveDateTime};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt64Type,
};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use ir::fixed::{FixedColumn, FixedKind, FixedLayout, NullRule};
use ir::output::FixedEnd;

use crate::fixed::{decimal_text, means_null, parse_number, TextEncoding};

#[derive(Debug, Clone)]
pub struct FixedWriteSpec {
    pub layout: FixedLayout,
    pub encoding: TextEncoding,
    pub end: FixedEnd,
    /// The length of a record where it is longer than the layout.
    pub record_len: Option<usize>,
}

struct Column {
    input: usize,
    to: FixedColumn,
    /// Bytes an earlier column has written already (`REDEFINES`).
    shared: Vec<bool>,
}

pub struct FixedWriter {
    columns: Vec<Column>,
    encoding: TextEncoding,
    /// Text must not hold what would end the record.
    lines: bool,
    /// An empty record, with its length and line end.
    blank: Vec<u8>,
    /// Where the record starts in it.
    start: usize,
    rows: u64,
}

type Written = Result<(), String>;

impl FixedWriter {
    /// Also gives the names of input columns the layout has no place for.
    pub fn new(input: &Schema, spec: FixedWriteSpec) -> Result<(Self, Vec<String>)> {
        let FixedWriteSpec { layout, encoding, end, record_len } = spec;
        let len = record_len.unwrap_or(layout.record_len);
        if len < layout.record_len {
            bail!("record_length = {len} is shorter than the layout, which takes {} bytes", layout.record_len);
        }
        if let Some(c) = layout.columns.iter().find(|c| matches!(c.kind, FixedKind::List { .. })) {
            bail!("column '{}': a file with a list of items can be read, but not written", c.name);
        }
        let mut written = vec![false; len];
        let (mut columns, mut missing) = (Vec::<Column>::new(), Vec::new());
        for c in &layout.columns {
            let names = input.fields();
            let found = names
                .iter()
                .position(|f| *f.name() == c.name)
                .or_else(|| names.iter().position(|f| f.name().eq_ignore_ascii_case(&c.name)));
            let Some(i) = found else {
                missing.push(c);
                continue;
            };
            let place = c.offset..c.offset + c.len;
            let shared = written[place.clone()].to_vec();
            written[place].fill(true);
            fits(input.field(i).data_type(), &c.kind).map_err(|m| anyhow!("column '{}': {m}", c.name))?;
            columns.push(Column { input: i, to: c.clone(), shared });
        }
        // Another view of bytes that are written anyway is not missed, and neither is a filler.
        missing.retain(|c| {
            let filler = c.name == "filler" || c.name.starts_with("filler_");
            !filler && !written[c.offset..c.offset + c.len].iter().all(|w| *w)
        });
        if !missing.is_empty() {
            let of = |names: Vec<&str>| names.join(", ");
            bail!(
                "the layout has columns that the input lacks: {} (the input has: {})",
                of(missing.iter().map(|c| c.name.as_str()).collect()),
                of(input.fields().iter().map(|f| f.name().as_str()).collect())
            );
        }
        let unused = (0..input.fields().len()).filter(|i| !columns.iter().any(|c| c.input == *i));
        let unused = unused.map(|i| input.field(i).name().clone()).collect();

        let mut blank = Vec::with_capacity(len + 4);
        if end == FixedEnd::Length {
            let total = u16::try_from(len + 4).context("records with a length before them hold at most 65,531 bytes")?;
            blank.extend(total.to_be_bytes());
            blank.extend([0, 0]);
        }
        let start = blank.len();
        blank.resize(start + len, encoding.blank());
        match end {
            FixedEnd::CrLf if encoding.is_ebcdic() => bail!("EBCDIC has no \\r\\n; use record_end = \"newline\""),
            FixedEnd::Newline if encoding.is_ebcdic() => blank.push(0x15),
            FixedEnd::Newline => blank.push(b'\n'),
            FixedEnd::CrLf => blank.extend(b"\r\n"),
            FixedEnd::None | FixedEnd::Length => {}
        }
        let lines = matches!(end, FixedEnd::Newline | FixedEnd::CrLf);
        Ok((Self { columns, encoding, lines, blank, start, rows: 0 }, unused))
    }

    /// Add the records of `batch` to `out`.
    pub fn write(&mut self, batch: &RecordBatch, out: &mut Vec<u8>) -> Result<()> {
        let (rows, from) = (batch.num_rows(), out.len());
        out.reserve(rows * self.blank.len());
        for _ in 0..rows {
            out.extend_from_slice(&self.blank);
        }
        for c in &self.columns {
            let to = &mut out[from..];
            self.column(c, batch.column(c.input), to)
                .map_err(|(row, m)| anyhow!("row {}, column '{}': {m}", self.rows + row as u64 + 1, c.to.name))?;
        }
        self.rows += rows as u64;
        Ok(())
    }

    fn column(&self, c: &Column, from: &ArrayRef, out: &mut [u8]) -> Result<(), (usize, String)> {
        let whole = |e: String| (0, e);
        let cast = |to: DataType| {
            let options = CastOptions { safe: false, ..Default::default() };
            cast_with_options(from, &to, &options).map_err(|e| (0, e.to_string()))
        };
        let kind = &c.to.kind;
        match from.data_type() {
            _ if kind.is_text() => {
                if matches!(from.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) {
                    let text = cast(DataType::Utf8)?;
                    let text = text.as_string::<i32>();
                    let mut buf = Vec::new();
                    return self.each(c, from, out, |r, slot| self.text(kind, text.value(r), &mut buf, slot));
                }
                let options = FormatOptions::default().with_timestamp_format(Some("%Y-%m-%dT%H:%M:%S%.f"));
                let cells = ArrayFormatter::try_new(from.as_ref(), &options).map_err(|e| whole(e.to_string()))?;
                let mut buf = Vec::new();
                self.each(c, from, out, |r, slot| {
                    self.text(kind, &cells.value(r).try_to_string().map_err(|e| e.to_string())?, &mut buf, slot)
                })
            }
            DataType::Date32 => {
                let days = from.as_primitive::<Date32Type>();
                self.moments(c, from, out, |r| days.value_as_datetime(r))
            }
            DataType::Timestamp(unit, None) => match unit {
                TimeUnit::Second => {
                    let v = from.as_primitive::<TimestampSecondType>();
                    self.moments(c, from, out, |r| DateTime::from_timestamp(v.value(r), 0).map(|t| t.naive_utc()))
                }
                TimeUnit::Millisecond => {
                    let v = from.as_primitive::<TimestampMillisecondType>();
                    self.moments(c, from, out, |r| DateTime::from_timestamp_millis(v.value(r)).map(|t| t.naive_utc()))
                }
                TimeUnit::Microsecond => {
                    let v = from.as_primitive::<TimestampMicrosecondType>();
                    self.moments(c, from, out, |r| DateTime::from_timestamp_micros(v.value(r)).map(|t| t.naive_utc()))
                }
                TimeUnit::Nanosecond => {
                    let v = from.as_primitive::<TimestampNanosecondType>();
                    self.moments(c, from, out, |r| Some(DateTime::from_timestamp_nanos(v.value(r)).naive_utc()))
                }
            },
            DataType::UInt64 => {
                let v = from.as_primitive::<UInt64Type>();
                self.each(c, from, out, |r, slot| self.number(&c.to, v.value(r) as i128, 0, slot))
            }
            t if t.is_integer() => {
                let v = cast(DataType::Int64)?;
                let v = v.as_primitive::<Int64Type>();
                self.each(c, from, out, |r, slot| self.number(&c.to, v.value(r) as i128, 0, slot))
            }
            t => {
                let (DataType::Decimal32(_, s) | DataType::Decimal64(_, s) | DataType::Decimal128(_, s) | DataType::Decimal256(_, s)) = *t
                else {
                    return Err(whole(format!("cannot write {t} here")));
                };
                let v = cast(DataType::Decimal128(38, s))?;
                let v = v.as_primitive::<Decimal128Type>();
                self.each(c, from, out, |r, slot| self.number(&c.to, v.value(r), s, slot))
            }
        }
    }

    /// Fill the field in every record, taking care of NULL.
    fn each(
        &self,
        c: &Column,
        from: &ArrayRef,
        out: &mut [u8],
        mut write: impl FnMut(usize, &mut [u8]) -> Written,
    ) -> Result<(), (usize, String)> {
        let shares = c.shared.contains(&true);
        let mut own = vec![0; if shares { c.to.len } else { 0 }];
        for (r, record) in out.chunks_exact_mut(self.blank.len()).enumerate() {
            let place = &mut record[self.start + c.to.offset..][..c.to.len];
            let slot = if shares {
                own.fill(self.encoding.blank());
                own.as_mut_slice()
            } else {
                &mut *place
            };
            if c.to.kind == FixedKind::National {
                slot.chunks_exact_mut(2).for_each(|b| b.copy_from_slice(&[0, b' ']));
            }
            if from.is_null(r) {
                self.null(&c.to, slot).map_err(|m| (r, m))?;
            } else {
                write(r, slot).map_err(|m| (r, m))?;
                // An empty text and NULL are the same in such a file.
                let blank_text = c.to.kind.is_text() && c.to.null == NullRule::Blank;
                if !blank_text && means_null(&c.to, slot, self.encoding) {
                    return Err((r, "the value looks the same in the file as NULL does".to_string()));
                }
            }
            if shares {
                for (i, b) in own.iter().enumerate() {
                    if c.shared[i] && place[i] != *b {
                        return Err((r, "it shares bytes with an earlier column, and their values differ; leave one of the two out of the input".to_string()));
                    }
                    place[i] = *b;
                }
            }
        }
        Ok(())
    }

    fn null(&self, c: &FixedColumn, slot: &mut [u8]) -> Written {
        match &c.null {
            NullRule::Never => Err("it is NULL, and the layout does not say how to write that; name the column in 'blank_if_null' (or end its type in [columns] with ?)".to_string()),
            NullRule::Blank => Ok(()),
            NullRule::Text(t) => match c.kind {
                FixedKind::Packed { scale, .. } | FixedKind::Binary { scale, .. } => {
                    self.number(c, parse_number(t, 38, scale, '.')?, scale as i8, slot)
                }
                _ => self.text(&c.kind, t, &mut Vec::new(), slot),
            },
        }
    }

    fn text(&self, kind: &FixedKind, text: &str, buf: &mut Vec<u8>, slot: &mut [u8]) -> Written {
        buf.clear();
        self.encoding.encode_field(kind, text, buf)?;
        if buf.len() > slot.len() {
            return Err(format!("the text takes {} bytes, but the field has {}", buf.len(), slot.len()));
        }
        let ends: &[u8] = if self.encoding.is_ebcdic() { &[0x15, 0x25, 0x0D] } else { b"\n\r" };
        if self.lines && *kind != FixedKind::National && buf.iter().any(|b| ends.contains(b)) {
            return Err("the text has a line break, which would end the record".to_string());
        }
        slot[..buf.len()].copy_from_slice(buf);
        Ok(())
    }

    fn moments(
        &self,
        c: &Column,
        from: &ArrayRef,
        out: &mut [u8],
        value: impl Fn(usize) -> Option<NaiveDateTime>,
    ) -> Result<(), (usize, String)> {
        let (FixedKind::Date(p) | FixedKind::Timestamp(p)) = &c.to.kind else {
            return Err((0, "a date cannot be written as a number".to_string()));
        };
        let (mut text, mut buf) = (String::new(), Vec::new());
        self.each(c, from, out, |r, slot| {
            let t = value(r).ok_or("the date is out of range")?;
            text.clear();
            if !p.write(t, &mut text) {
                return Err(format!("{t} cannot be written whole as {p}"));
            }
            self.text(&c.to.kind, &text, &mut buf, slot)
        })
    }

    fn number(&self, c: &FixedColumn, v: i128, from: i8, slot: &mut [u8]) -> Written {
        let (digits, scale, signed) = match c.kind {
            FixedKind::Zoned { digits, scale, signed, .. }
            | FixedKind::Packed { digits, scale, signed }
            | FixedKind::Binary { digits, scale, signed, .. } => (digits, scale, signed),
            FixedKind::Number { digits, scale, .. } => (digits, scale, true),
            _ => return Err("a number cannot be written as a date".to_string()),
        };
        let shown = || if from > 0 { decimal_text(v, from as usize) } else { v.to_string() };
        let too_long = || format!("{} has more than the {digits} digits of the field, {scale} of them decimals", shown());
        let up = scale as i32 - from as i32;
        let v = match up {
            0 => v,
            1.. => 10i128.checked_pow(up as u32).and_then(|p| v.checked_mul(p)).ok_or_else(too_long)?,
            _ => {
                let p = 10i128.checked_pow(-up as u32).ok_or_else(too_long)?;
                if v % p != 0 {
                    return Err(format!("{} has more than {scale} decimals; round it in an earlier node", shown()));
                }
                v / p
            }
        };
        // A binary integer holds whatever fits into its bytes.
        let binary = matches!(c.kind, FixedKind::Binary { .. });
        if v.unsigned_abs() >= 10u128.pow(digits as u32) && !(binary && c.integer) {
            return Err(too_long());
        }
        if v < 0 && !signed {
            return Err(format!("{} is negative, but the field has no sign", shown()));
        }
        let ebcdic = self.encoding.is_ebcdic();
        let zero = if ebcdic { 0xF0 } else { b'0' };
        match c.kind {
            FixedKind::Zoned { leading, separate, .. } => {
                let (plus, minus) = if ebcdic { (0x4E, 0x60) } else { (b'+', b'-') };
                if separate {
                    let last = slot.len() - 1;
                    slot[if leading { 0 } else { last }] = if v < 0 { minus } else { plus };
                    fill_digits(v, zero, &mut slot[leading as usize..last + leading as usize]);
                    return Ok(());
                }
                fill_digits(v, zero, slot);
                // Outside a mainframe the sign goes in front, unless the layout asks for a place.
                if !signed || (!leading && !ebcdic) {
                    if v < 0 {
                        if slot[0] != b'0' {
                            return Err(format!("{} and its sign need more than {} bytes", shown(), slot.len()));
                        }
                        slot[0] = b'-';
                    }
                    return Ok(());
                }
                let at = if leading { 0 } else { slot.len() - 1 };
                let d = slot[at] - zero;
                slot[at] = match (ebcdic, v < 0) {
                    (true, false) => 0xC0 | d,
                    (true, true) => 0xD0 | d,
                    (false, false) => b"{ABCDEFGHI"[d as usize],
                    (false, true) => b"}JKLMNOPQR"[d as usize],
                };
            }
            FixedKind::Packed { .. } => {
                let mut left = v.unsigned_abs();
                let mut low = match (signed, v < 0) {
                    (false, _) => 0x0F,
                    (true, false) => 0x0C,
                    (true, true) => 0x0D,
                };
                for b in slot.iter_mut().rev() {
                    *b = (left % 10) as u8 * 16 + low;
                    left /= 10;
                    low = (left % 10) as u8;
                    left /= 10;
                }
            }
            FixedKind::Binary { little_endian, .. } => {
                let bits = slot.len() as u32 * 8 - signed as u32;
                if v >= 1 << bits || v < -(1 << bits) {
                    return Err(format!("{} does not fit in {} bytes", shown(), slot.len()));
                }
                let n = slot.len();
                for (i, b) in slot.iter_mut().enumerate() {
                    *b = (v >> (8 * if little_endian { i } else { n - 1 - i })) as u8;
                }
            }
            FixedKind::Number { point, .. } => {
                let mut text = decimal_text(v, scale);
                if point != '.' {
                    text = text.replace('.', point.encode_utf8(&mut [0; 4]));
                }
                let from = slot
                    .len()
                    .checked_sub(text.len())
                    .ok_or_else(|| format!("{text} takes {} characters, but the field has {}", text.len(), slot.len()))?;
                return self.text(&c.kind, &text, &mut Vec::new(), &mut slot[from..]);
            }
            _ => {}
        }
        Ok(())
    }
}

/// The digits of `v` without its sign, with zeros in front.
fn fill_digits(v: i128, zero: u8, slot: &mut [u8]) {
    let mut left = v.unsigned_abs();
    for b in slot.iter_mut().rev() {
        // Dividing 128 bits is slow, and few numbers need it.
        (left, *b) = match u64::try_from(left) {
            Ok(n) => ((n / 10) as u128, zero + (n % 10) as u8),
            Err(_) => (left / 10, zero + (left % 10) as u8),
        };
    }
}

/// Refuse a column of the wrong type before the first row.
fn fits(from: &DataType, to: &FixedKind) -> Result<(), String> {
    let number = from.is_integer() || from.is_decimal();
    let (ok, what) = match to {
        FixedKind::Text | FixedKind::Graphic | FixedKind::National => (true, ""),
        FixedKind::Date(_) | FixedKind::Timestamp(_) => {
            (matches!(from, DataType::Date32 | DataType::Timestamp(_, None)), "a date")
        }
        _ => (number, "a number"),
    };
    if ok {
        return Ok(());
    }
    let hint = if from.is_floating() { "; convert it to a decimal, which has exact digits" } else { "; convert it in an earlier node" };
    Err(format!("the layout wants {what}, but the input has {from}{hint}"))
}
