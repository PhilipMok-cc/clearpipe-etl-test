//! How a file sink writes its rows.

use crate::dates::DatePattern;
use std::sync::Arc;

use crate::fixed::FixedLayout;
use crate::format::FormatFiles;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CsvQuotes {
    /// Only where the text needs them.
    #[default]
    Needed,
    Always,
    /// A text that would need them is an error.
    Never,
}

/// The default is an ordinary CSV file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsvOutput {
    pub delimiter: u8,
    pub has_header: bool,
    pub quotes: CsvQuotes,
    pub crlf: bool,
    /// `None`: UTF-8.
    pub encoding: Option<String>,
    /// Start the file with a mark that tells Excel it is UTF-8.
    pub bom: bool,
    pub null_text: String,
    /// `None`: 2026-12-31 and 2026-12-31T23:59:59.
    pub date_format: Option<DatePattern>,
    pub timestamp_format: Option<DatePattern>,
}

impl Default for CsvOutput {
    fn default() -> Self {
        Self {
            delimiter: b',',
            has_header: true,
            quotes: CsvQuotes::default(),
            crlf: false,
            encoding: None,
            bom: false,
            null_text: String::new(),
            date_format: None,
            timestamp_format: None,
        }
    }
}

/// What follows, or comes before, each fixed-width record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FixedEnd {
    Newline,
    CrLf,
    None,
    /// A four-byte length before each record (mainframe RECFM=VB).
    Length,
}

/// Columns whose NULL is written as blanks, besides those the layout says so of.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum BlankNulls {
    #[default]
    None,
    All,
    Columns(Vec<String>),
}

/// Where the layout of an output comes from.
#[derive(Debug, Clone)]
pub enum FixedTarget {
    Columns(FixedLayout),
    /// The path is as written in the node.
    Format { path: String, format: Arc<FormatFiles> },
}

/// How `sink.file` writes fixed-width records.
#[derive(Debug, Clone)]
pub struct FixedOutput {
    pub layout: FixedTarget,
    /// `None`: what the format file says, or ASCII.
    pub encoding: Option<String>,
    /// `None`: what the format file says; otherwise lines, or nothing for EBCDIC and binary numbers.
    pub record_end: Option<FixedEnd>,
    pub record_length: Option<usize>,
    pub blank_if_null: BlankNulls,
}

/// For messages.
pub const ENCODINGS: &str = "utf-8, ascii, big5, big5-hkscs, shift_jis, euc-jp, gb18030, or for mainframe files cp037, \
    cp1140, cp937 or cp1371 (Traditional Chinese), cp935 or cp1388 (Simplified Chinese), cp930, cp939, cp1390 or \
    cp1399 (Japanese), cp933 or cp1364 (Korean)";

/// Whether text can be written this way. The names are those of `connectors::TextEncoding`, known
/// here so that a wrong one is found before the run.
pub fn is_encoding(name: &str) -> bool {
    is_ebcdic(name) || [
        "ascii", "utf8", "big5", "cp950", "big5hkscs", "shiftjis", "sjis",
        "cp932", "eucjp", "gbk", "gb2312", "gb18030", "cp936",
    ]
    .contains(&plain_name(name).as_str())
}

pub fn is_ebcdic(name: &str) -> bool {
    let name = plain_name(name);
    let number = name.strip_prefix("cp").or(name.strip_prefix("ibm")).unwrap_or("");
    name == "ebcdic"
        || ["037", "1140", "937", "1371", "935", "1388", "930", "939", "1390", "1399", "933", "1364"].contains(&number)
}

pub fn plain_name(encoding: &str) -> String {
    encoding.to_ascii_lowercase().replace(['_', '-'], "")
}
