//! What a file sink writes around its rows: a line before them, a line after them with their number
//! and totals, and an empty `.done` file when everything has been published.

use toml_edit::DocumentMut;

use crate::fixed::{parse_fixed_columns, FixedColumn, FixedKind};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileFrame {
    pub header: Option<FrameLine>,
    pub trailer: Option<FrameLine>,
    pub done: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameLine {
    /// As written in the node.
    pub text: String,
    pub parts: Vec<FramePart>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FramePart {
    /// May hold `${param.…}`.
    Text(String),
    /// Without a layout, a plain number that takes the room it needs.
    Value(FrameValue, Option<FixedColumn>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameValue {
    Count,
    Sum(String),
}

const VALUES: &str = "write {count} or {sum(column)}; with a type of [columns] after a colon for a fixed width, \
    such as {count:int(9)} or {sum(amt):decimal(15, 2)}";

impl FileFrame {
    pub fn lines(&self) -> impl Iterator<Item = &FrameLine> {
        self.header.iter().chain(&self.trailer)
    }

    /// The columns that the trailer adds up.
    pub fn sums(&self) -> impl Iterator<Item = &str> {
        self.lines().flat_map(|l| &l.parts).filter_map(|p| match p {
            FramePart::Value(FrameValue::Sum(c), _) => Some(c.as_str()),
            _ => None,
        })
    }
}

/// Take `header`, `trailer` and `done` out of a `sink.file`.
pub(crate) fn take_frame(stage_type: &str, doc: &mut DocumentMut) -> Result<FileFrame, String> {
    if stage_type != "sink.file" {
        return Ok(FileFrame::default());
    }
    let mut line = |key: &str| match doc.remove(key) {
        None => Ok(None),
        Some(v) => {
            let text = v.as_str().filter(|t| !t.is_empty()).ok_or_else(|| format!("'{key}' must be a line of text in quotes"))?;
            FrameLine::parse(text).map(Some).map_err(|m| format!("{key}: {m}"))
        }
    };
    let (header, trailer) = (line("header")?, line("trailer")?);
    if header.iter().flat_map(|h| &h.parts).any(|p| matches!(p, FramePart::Value(..))) {
        return Err("header: the number of rows and the totals are only known at the end; put them in 'trailer'".to_string());
    }
    let done = match doc.remove("done") {
        None => false,
        Some(v) => v.as_bool().ok_or("'done' must be true or false; the file is named after the output, such as txn.csv.done")?,
    };
    Ok(FileFrame { header, trailer, done })
}

/// What only shows once the format is known.
pub(crate) fn check_frame(frame: &FileFrame, format: &str, direct: bool, dataset: bool) -> Result<(), String> {
    if frame.lines().next().is_some() && !["csv", "fixed"].contains(&format) {
        return Err(format!("'header' and 'trailer' are for CSV and fixed-width files, not for {format}"));
    }
    if frame.done && direct {
        return Err("'done' is not possible with commit_protocol = \"direct\": the file is visible before it is complete".to_string());
    }
    if frame.done && dataset {
        return Err("'done' is for files that other systems wait for; a dataset does not need it".to_string());
    }
    let bare = frame.lines().flat_map(|l| &l.parts).any(|p| matches!(p, FramePart::Value(_, None)));
    if bare && format == "fixed" {
        return Err("trailer: say how wide a value is in a fixed-width file, such as {count:int(9)} or {sum(amt):decimal(15, 2)}".to_string());
    }
    let binary = frame.lines().flat_map(|l| &l.parts).any(|p| matches!(p, FramePart::Value(_, Some(c)) if c.kind.is_binary()));
    if binary && format == "csv" {
        return Err("trailer: packed and binary numbers are for fixed-width files".to_string());
    }
    Ok(())
}

impl FrameLine {
    fn parse(text: &str) -> Result<Self, String> {
        if text.contains(['\n', '\r']) {
            return Err("it must be one line".to_string());
        }
        let (mut parts, mut plain, mut rest) = (Vec::new(), String::new(), text);
        while let Some(at) = rest.find(['{', '}']) {
            let end = rest[at..].find('}').map(|e| at + e);
            let Some(end) = end.filter(|_| rest.as_bytes()[at] == b'{') else {
                return Err(format!("a {{ or }} has no partner in '{text}'; {VALUES}"));
            };
            if rest[..at].ends_with('$') {
                plain.push_str(&rest[..=end]);
            } else {
                plain.push_str(&rest[..at]);
                if !plain.is_empty() {
                    parts.push(FramePart::Text(std::mem::take(&mut plain)));
                }
                parts.push(value(&rest[at + 1..end])?);
            }
            rest = &rest[end + 1..];
        }
        plain.push_str(rest);
        if !plain.is_empty() {
            parts.push(FramePart::Text(plain));
        }
        Ok(Self { text: text.to_string(), parts })
    }
}

fn value(text: &str) -> Result<FramePart, String> {
    let (what, kind) = text.split_once(':').map_or((text, None), |(w, k)| (w, Some(k)));
    let what = what.trim();
    let value = match what.strip_prefix("sum(").and_then(|s| s.strip_suffix(')')).map(str::trim) {
        Some(column) if !column.is_empty() && !column.contains(['(', ')', ',']) => FrameValue::Sum(column.to_string()),
        None if what == "count" => FrameValue::Count,
        _ => return Err(format!("cannot understand '{{{text}}}'; {VALUES}")),
    };
    let Some(kind) = kind else { return Ok(FramePart::Value(value, None)) };
    let layout = parse_fixed_columns(&[(what.to_string(), kind.to_string())])?;
    let column = layout.columns.into_iter().next().filter(|c| c.offset == 0 && c.kind.is_number());
    let mut column = column.ok_or_else(|| format!("'{}' is not a type for a number in '{{{text}}}'; {VALUES}", kind.trim()))?;
    // A count has no sign, which on a mainframe would change its last digit.
    if let (FrameValue::Count, FixedKind::Zoned { signed, .. }) = (&value, &mut column.kind) {
        *signed = false;
    }
    Ok(FramePart::Value(value, Some(column)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_is_text_with_values() {
        let l = FrameLine::parse("T|${param.biz_date:yyyy-MM-dd}|{count}|{ sum(amt) :decimal(15, 2)}.").unwrap();
        assert_eq!(l.parts.len(), 5);
        assert_eq!(l.parts[0], FramePart::Text("T|${param.biz_date:yyyy-MM-dd}|".to_string()));
        assert_eq!(l.parts[1], FramePart::Value(FrameValue::Count, None));
        assert!(matches!(&l.parts[3], FramePart::Value(FrameValue::Sum(c), Some(k)) if c == "amt" && k.len == 15));
        for bad in ["{", "}", "{rows}", "{sum()}", "{sum(a, b)}", "{count:string(5)}", "{count:9}", "{count:int(3) at 5}", "a\nb", "${param.x"] {
            assert!(FrameLine::parse(bad).is_err(), "{bad}");
        }
    }
}
