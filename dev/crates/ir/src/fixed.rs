//! The layout of fixed-width records, whichever way it is written down: `[columns]` here, a
//! DataStage schema file in `schema_file.rs`, a COBOL copybook in the `connectors` crate.

use std::collections::HashMap;
use std::sync::OnceLock;

use regex::Regex;

use crate::dates::DatePattern;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FixedKind {
    Text,
    /// Two bytes for each character, without shifts (PIC G). In files that are not EBCDIC, like `Text`.
    Graphic,
    /// UTF-16, big-endian (PIC N USAGE NATIONAL).
    National,
    /// One digit per byte. The sign is in the last byte or, with `separate`, a byte of its own.
    /// The decimal point is not written.
    Zoned { digits: usize, scale: usize, signed: bool, leading: bool, separate: bool },
    /// COMP-3: two digits per byte. The sign is always read; without `signed` none is written.
    Packed { digits: usize, scale: usize, signed: bool },
    /// COMP: a two's complement integer.
    Binary { digits: usize, scale: usize, signed: bool, little_endian: bool },
    /// Digits with the point written out.
    Number { digits: usize, scale: usize, point: char },
    Date(DatePattern),
    Timestamp(DatePattern),
    /// OCCURS DEPENDING ON: as many items as the column `count` before it says. The file holds only
    /// those; positions, here and behind it, are those of a record with the `most` items.
    List { count: String, most: usize, item: Box<FixedLayout> },
}

impl FixedKind {
    pub fn is_text(&self) -> bool {
        matches!(self, Self::Text | Self::Graphic | Self::National)
    }

    pub fn is_number(&self) -> bool {
        matches!(self, Self::Zoned { .. } | Self::Packed { .. } | Self::Binary { .. } | Self::Number { .. })
    }

    /// Whether any byte may occur in it, also those that end a line.
    pub fn is_binary(&self) -> bool {
        match self {
            Self::List { item, .. } => item.columns.iter().any(|c| c.kind.is_binary()),
            _ => matches!(self, Self::Packed { .. } | Self::Binary { .. } | Self::National),
        }
    }
}

/// Which contents mean "no value".
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum NullRule {
    #[default]
    Never,
    /// Nothing but blanks; for a date also nothing but zeros.
    Blank,
    Text(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixedColumn {
    pub name: String,
    /// Zero-based position of the first byte.
    pub offset: usize,
    pub len: usize,
    pub kind: FixedKind,
    /// Give the number as a 64-bit integer instead of a decimal.
    pub integer: bool,
    pub null: NullRule,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FixedLayout {
    pub columns: Vec<FixedColumn>,
    pub record_len: usize,
}

/// A total that a trailer record must agree with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordCheck {
    /// The trailer's column with the expected value.
    pub column: String,
    /// The record type counted or added up; `None` counts every record, headers included.
    pub record: Option<String>,
    /// The column added up; `None` counts records.
    pub sum: Option<String>,
}

/// One kind of record in a file that mixes several.
#[derive(Debug, Clone)]
pub struct FixedRecord {
    pub name: String,
    /// Contents of the record-type field.
    pub when: Vec<String>,
    /// Without a layout the records are recognised and skipped.
    pub layout: Option<FixedLayout>,
    pub checks: Vec<RecordCheck>,
    /// `(record, column)`: columns copied from the latest record of another kind.
    pub carry: Vec<(String, String)>,
}

/// Parse `[columns]`, where each column follows the one before it.
pub fn parse_fixed_columns(columns: &[(String, String)]) -> Result<FixedLayout, String> {
    parse_with_items(columns, &HashMap::new())
}

/// The same with columns such as `list(item_count, 50)`; `items` holds the layout of one item for
/// each of them.
pub fn parse_with_items(columns: &[(String, String)], items: &HashMap<String, FixedLayout>) -> Result<FixedLayout, String> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"^\s*([a-z]+)\s*\(([^)]*)\)([^?]*)(\?)?\s*$").expect("valid regex"));
    let mut out = FixedLayout::default();
    let mut next = 0;
    for (name, spec) in columns {
        let fail = |m: &str| format!("column '{name}': {m} in '{spec}'");
        let c = re.captures(spec).ok_or_else(|| {
            fail("expected a type such as string(10), int(5), decimal(9, 2), packed(9, 2), graphic(10) or date(yyyyMMdd)")
        })?;
        let args = c[2].trim();
        let number = |s: &str| s.trim().parse::<usize>().ok().filter(|n| *n > 0);
        let one = || number(args).ok_or_else(|| fail("expected one length"));
        let digits = || -> Result<(usize, usize), String> {
            let (p, s) = args.split_once(',').unwrap_or((args, "0"));
            let p = number(p).filter(|p| *p <= 38).ok_or_else(|| fail("expected 1 to 38 digits"))?;
            let s = s.trim().parse().ok().filter(|s| *s <= p).ok_or_else(|| fail("wrong number of decimals"))?;
            Ok((p, s))
        };
        let (mut width, mut at) = (None, None);
        let (mut signed, mut leading, mut separate, mut little_endian, mut point) = (true, false, false, false, '.');
        let mut words = c[3].split_whitespace().peekable();
        while let Some(w) = words.next() {
            match w {
                "width" => width = Some(words.next().and_then(number).ok_or_else(|| fail("wrong width"))?),
                "at" => at = Some(words.next().and_then(number).ok_or_else(|| fail("positions start at 1"))?),
                "unsigned" => signed = false,
                "comma" => point = ',',
                "little" => little_endian = true,
                "sign" => {
                    leading = words.next_if_eq(&"leading").is_some();
                    separate = words.next_if_eq(&"separate").is_some();
                    if !leading && !separate {
                        return Err(fail("write 'sign leading', 'sign separate' or 'sign leading separate'"));
                    }
                }
                other => return Err(fail(&format!("'{other}' is not known"))),
            }
        }
        let kind = &c[1];
        let zoned = matches!(kind, "int" | "integer" | "decimal") && !(kind == "decimal" && width.is_some());
        let misplaced = [
            ("sign", (leading || separate) && !zoned),
            ("unsigned", !signed && !zoned && !matches!(kind, "packed" | "binary")),
            ("little", little_endian && kind != "binary"),
            ("comma", point == ',' && !(kind == "decimal" && width.is_some())),
        ];
        if let Some((w, _)) = misplaced.iter().find(|m| m.1) {
            return Err(fail(&format!("'{w}' does not go with this type")));
        }
        let date = |p: DatePattern| {
            let w = width.or(p.width()).ok_or_else(|| fail("the length varies, so add 'width N'"))?;
            Ok::<_, String>((p, w))
        };
        let (kind, len) = match kind {
            "string" | "text" | "skip" => (FixedKind::Text, one()?),
            "graphic" => (FixedKind::Graphic, one()?.saturating_mul(2)),
            "national" => (FixedKind::National, one()?.saturating_mul(2)),
            "int" | "integer" => {
                let n = one()?;
                (FixedKind::Zoned { digits: n, scale: 0, signed, leading, separate }, n + separate as usize)
            }
            "decimal" => {
                let (digits, scale) = digits()?;
                match width {
                    Some(w) => (FixedKind::Number { digits, scale, point }, w),
                    None => (FixedKind::Zoned { digits, scale, signed, leading, separate }, digits + separate as usize),
                }
            }
            "packed" => {
                let (digits, scale) = digits()?;
                (FixedKind::Packed { digits, scale, signed }, digits / 2 + 1)
            }
            "binary" => {
                let (digits, scale) = digits()?;
                let len = match (width, digits) {
                    (Some(w @ (1 | 2 | 4 | 8)), _) => w,
                    (Some(_), _) => return Err(fail("a binary number takes 1, 2, 4 or 8 bytes")),
                    (None, 1..=4) => 2,
                    (None, 5..=9) => 4,
                    (None, 10..=18) => 8,
                    _ => return Err(fail("a binary number has at most 18 digits")),
                };
                (FixedKind::Binary { digits, scale, signed, little_endian }, len)
            }
            "list" => {
                let (count, most) = args.split_once(',').ok_or_else(|| fail("write the column with the number of items and the most there can be, such as list(item_count, 50)"))?;
                let count = count.trim();
                let most = number(most).filter(|n| *n <= 100_000).ok_or_else(|| fail("the most items there can be is a number"))?;
                let item = items.get(name).ok_or_else(|| fail(&format!("the columns of an item are missing; write rows such as {name}.amount")))?;
                let counted = out.columns.iter().find(|c| c.name == count);
                if !counted.is_some_and(|c| c.integer || matches!(c.kind, FixedKind::Zoned { scale: 0, .. } | FixedKind::Packed { scale: 0, .. } | FixedKind::Binary { scale: 0, .. })) {
                    return Err(fail(&format!("'{count}' must be a whole number in a column before it")));
                }
                (FixedKind::List { count: count.to_string(), most, item: Box::new(item.clone()) }, item.record_len.saturating_mul(most))
            }
            "date" | "timestamp" => {
                let (p, w) = date(DatePattern::from_letters(args).map_err(|m| fail(&m))?)?;
                if kind == "date" { (FixedKind::Date(p), w) } else { (FixedKind::Timestamp(p), w) }
            }
            other => return Err(fail(&format!("unknown type '{other}'"))),
        };
        if width.is_some() && !matches!(&c[1], "decimal" | "date" | "timestamp" | "binary") {
            return Err(fail("'width' is only for decimal, binary, date and timestamp"));
        }
        let offset = at.map_or(next, |a| a - 1);
        next = offset + len;
        out.record_len = out.record_len.max(next);
        if &c[1] != "skip" {
            let null = if c.get(4).is_some() { NullRule::Blank } else { NullRule::Never };
            let plain = c[1].starts_with("int") || (&c[1] == "binary" && !args.contains(','));
            let integer = plain && matches!(kind, FixedKind::Zoned { digits, .. } | FixedKind::Binary { digits, .. } if digits <= 18 || &c[1] == "binary");
            out.columns.push(FixedColumn { name: name.clone(), offset, len, kind, integer, null });
        }
    }
    if out.columns.is_empty() {
        return Err("[columns] is empty".to_string());
    }
    Ok(out)
}

/// A record in which some lists may hold fewer items than they could.
#[derive(Debug, PartialEq, Eq)]
pub enum Extent {
    /// At least this many bytes are needed to tell its length.
    Needs(usize),
    /// Its length, and for each list where its items end, in a record with nothing left out, and how
    /// many bytes are left out there.
    Known(usize, Vec<(usize, usize)>),
}

impl FixedLayout {
    pub fn has_lists(&self) -> bool {
        self.columns.iter().any(|c| matches!(c.kind, FixedKind::List { .. }))
    }

    /// How long the record is that `rec` starts with. `count` reads the number in a column.
    pub fn extent(&self, rec: &[u8], count: impl Fn(&FixedColumn, &[u8]) -> Result<i128, String>) -> Result<Extent, String> {
        let mut lists: Vec<&FixedColumn> = self.columns.iter().filter(|c| matches!(c.kind, FixedKind::List { .. })).collect();
        lists.sort_by_key(|c| c.offset);
        // Where the items end in a record with nothing left out, and how many bytes are left out.
        let mut gaps: Vec<(usize, usize)> = Vec::new();
        for l in lists {
            let FixedKind::List { count: name, most, item } = &l.kind else { continue };
            let c = self.columns.iter().find(|c| c.name == *name).ok_or_else(|| format!("there is no column '{name}'"))?;
            let at = c.offset - gaps.iter().filter(|(at, _)| *at <= c.offset).map(|(_, n)| n).sum::<usize>();
            let Some(bytes) = rec.get(at..at + c.len) else { return Ok(Extent::Needs(at + c.len)) };
            let n = count(c, bytes).map_err(|m| format!("field '{name}': {m}"))?;
            let known = usize::try_from(n).ok().filter(|n| n <= most);
            let n = known.ok_or_else(|| format!("WRONG_COUNT: {name} is {n}, but '{}' has 0 to {most} items", l.name))?;
            gaps.push((l.offset + n * item.record_len, (most - n) * item.record_len));
        }
        let missing: usize = gaps.iter().map(|(_, n)| n).sum();
        Ok(Extent::Known(self.record_len - missing, gaps))
    }
}

impl FixedColumn {
    /// As it is written in `[columns]` and in the layout of a format file. `next` is where it
    /// would start without `at`.
    pub fn layout_text(&self, next: usize) -> Result<String, String> {
        let number = |digits: &usize, scale: &usize| match scale {
            0 if self.integer => digits.to_string(),
            _ => format!("{digits}, {scale}"),
        };
        let unsigned = |signed: &bool| if *signed { "" } else { " unsigned" };
        let mut out = match &self.kind {
            FixedKind::Text => format!("string({})", self.len),
            FixedKind::Graphic => format!("graphic({})", self.len / 2),
            FixedKind::National => format!("national({})", self.len / 2),
            FixedKind::Zoned { digits, scale, signed, leading, separate } => {
                let sign = match (leading, separate) {
                    (false, false) => "",
                    (true, false) => " sign leading",
                    (false, true) => " sign separate",
                    (true, true) => " sign leading separate",
                };
                let name = if self.integer { "int" } else { "decimal" };
                format!("{name}({}){sign}{}", number(digits, scale), unsigned(signed))
            }
            FixedKind::Packed { digits, scale, signed } => format!("packed({digits}, {scale}){}", unsigned(signed)),
            FixedKind::Binary { digits, scale, signed, little_endian } => {
                let usual = match digits {
                    1..=4 => 2,
                    5..=9 => 4,
                    _ => 8,
                };
                let width = if self.len == usual && *digits <= 18 { String::new() } else { format!(" width {}", self.len) };
                format!("binary({}){width}{}{}", number(digits, scale), if *little_endian { " little" } else { "" }, unsigned(signed))
            }
            FixedKind::Number { digits, scale, point } => {
                format!("decimal({digits}, {scale}) width {}{}", self.len, if *point == ',' { " comma" } else { "" })
            }
            FixedKind::List { count, most, .. } => format!("list({count}, {most})"),
            FixedKind::Date(p) | FixedKind::Timestamp(p) => {
                let letters = p.letters().ok_or_else(|| format!("the date format {p} cannot be written as letters"))?;
                let name = if matches!(self.kind, FixedKind::Date(_)) { "date" } else { "timestamp" };
                format!("{name}({letters}){}", if DatePattern::from_letters(&letters).ok().and_then(|p| p.width()) == Some(self.len) { String::new() } else { format!(" width {}", self.len) })
            }
        };
        if self.offset != next {
            out += &format!(" at {}", self.offset + 1);
        }
        if self.null != NullRule::Never {
            out += "?";
        }
        Ok(out)
    }
}

/// Parse `total = sum(detail.amt)`, `count = count(detail)` or `count = count(*)`.
pub fn parse_record_check(text: &str) -> Result<RecordCheck, String> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"^\s*(\S+)\s*=\s*(?:count\(\s*(\*|[^\s().]+)\s*\)|sum\(\s*([^\s().]+)\.([^\s()]+)\s*\))\s*$")
            .expect("valid regex")
    });
    let c = re.captures(text).ok_or_else(|| {
        format!("check '{text}' must look like \"count = count(detail)\" or \"total = sum(detail.amt)\"")
    })?;
    let text = |i: usize| c.get(i).map(|m| m.as_str().to_string());
    Ok(RecordCheck {
        column: c[1].to_string(),
        record: text(2).filter(|r| r != "*").or_else(|| text(3)),
        sum: text(4),
    })
}

/// Parse `record_type = "1:2"`: first byte, counted from 1, and length.
pub fn parse_record_type(text: &str) -> Option<(usize, usize)> {
    let (at, len) = text.split_once(':').unwrap_or((text, "1"));
    let n = |s: &str| s.trim().parse::<usize>().ok().filter(|n| *n > 0);
    Some((n(at)? - 1, n(len)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn columns_follow_each_other() {
        let cols = |v: &[(&str, &str)]| {
            parse_fixed_columns(&v.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect::<Vec<_>>())
        };
        let l = cols(&[
            ("id", "string(4)"),
            ("gap", "skip(2)"),
            ("amt", "decimal(9, 2)"),
            ("rate", "decimal(9, 4) width 11?"),
            ("fee", "packed(7,2)"),
            ("d", "date(yyyyMMdd)?"),
            ("again", "string(2) at 1"),
        ])
        .unwrap();
        let at: Vec<_> = l.columns.iter().map(|c| (c.name.as_str(), c.offset, c.len)).collect();
        assert_eq!(at, [("id", 0, 4), ("amt", 6, 9), ("rate", 15, 11), ("fee", 26, 4), ("d", 30, 8), ("again", 0, 2)]);
        assert_eq!(l.record_len, 38);
        assert_eq!(l.columns[4].null, NullRule::Blank);
        for bad in ["string", "string(0)", "decimal(2, 3)", "date(yyyyMM)", "money(3)", "string(3) width 4", "date(d/M/yyyy)"] {
            assert!(cols(&[("x", bad)]).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_layout_can_be_written_down_and_read_again() {
        let specs = [
            "string(4)", "graphic(3)", "national(2)?", "int(5)", "int(5) sign leading", "decimal(9, 2) sign leading separate unsigned",
            "decimal(9, 2) width 11 comma?", "packed(8, 0) unsigned", "binary(9)", "binary(9, 2) unsigned", "binary(10) width 4 little",
            "date(yyyyMMdd)?", "date(d/M/yyyy) width 10", "timestamp(yyyyMMddHHmmssSSS)", "string(2) at 1",
        ];
        let cols: Vec<_> = specs.iter().enumerate().map(|(i, s)| (format!("c{i}"), s.to_string())).collect();
        let l = parse_fixed_columns(&cols).unwrap();
        let mut next = 0;
        for (c, text) in l.columns.iter().zip(specs) {
            assert_eq!(c.layout_text(next).unwrap(), text);
            next = c.offset + c.len;
        }
        for bad in ["string(3) unsigned", "packed(5, 0) little", "decimal(5, 2) comma", "binary(20)", "int(3) sign", "int(3) signed"] {
            assert!(parse_fixed_columns(&[("x".to_string(), bad.to_string())]).is_err(), "{bad}");
        }
    }

    #[test]
    fn checks_name_a_record_and_a_column() {
        let c = parse_record_check("total = sum(detail.amt)").unwrap();
        assert_eq!((c.column.as_str(), c.record.as_deref(), c.sum.as_deref()), ("total", Some("detail"), Some("amt")));
        assert_eq!(parse_record_check("n=count(*)").unwrap().record, None);
        assert!(parse_record_check("n = avg(detail.amt)").is_err() && parse_record_check("n = sum(amt)").is_err());
        assert_eq!(parse_record_type("1:2"), Some((0, 2)));
        assert_eq!(parse_record_type("0:2"), None);
    }
}
