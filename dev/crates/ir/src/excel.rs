//! What `format = "excel"` says about a sheet.

use crate::dates::DatePattern;
use crate::tree::parse_typed;
use crate::ColumnSpec;

/// The cells to read, counted from 0; the ends are included.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExcelRange {
    pub first: (u32, u32),
    pub last_row: Option<u32>,
    pub last_column: Option<u32>,
}

impl ExcelRange {
    /// The same cells of a sheet whose rows and columns are swapped.
    pub fn turned(self) -> Self {
        Self { first: (self.first.1, self.first.0), last_row: self.last_column, last_column: self.last_row }
    }
}

/// Which sheets of a file are read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExcelSheets {
    /// The only visible one.
    Only,
    Named(String),
    /// These, one after the other.
    List(Vec<String>),
    /// All visible ones whose name fits, in the order of the file; `*` stands for any text, which
    /// no name of a sheet can have in it.
    Like(String),
}

/// The column with the name of the sheet, when several are read into one.
pub const SHEET_COLUMN: &str = "_source_sheet";

impl ExcelSheets {
    pub fn several(&self) -> bool {
        matches!(self, Self::List(_) | Self::Like(_))
    }
}

impl std::fmt::Display for ExcelSheets {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Self::Only => Ok(()),
            Self::Named(n) | Self::Like(n) => f.write_str(n),
            Self::List(all) => f.write_str(&all.join(", ")),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExcelColumn {
    /// The header or, without a header row, the letter of the column.
    pub at: Option<String>,
    /// How a date is written where the cell holds text or a plain number.
    pub pattern: Option<DatePattern>,
}

/// `B4`, `B4:F`, `B4:F20`, `B:F` or `4:20`.
pub fn parse_excel_range(text: &str) -> Result<ExcelRange, String> {
    let wrong = || format!("range = \"{text}\" must look like \"B4\", \"B4:F\" or \"B4:F20\"");
    let corner = |s: &str| -> Option<(Option<u32>, Option<u32>)> {
        let s = s.trim().replace('$', "");
        let digits = s.find(|c: char| c.is_ascii_digit()).unwrap_or(s.len());
        let (letters, row) = s.split_at(digits);
        let column = if letters.is_empty() { None } else { Some(excel_column(letters)?) };
        let row = if row.is_empty() { None } else { Some(row.parse::<u32>().ok().filter(|r| (1..=1_048_576).contains(r))? - 1) };
        (column.is_some() || row.is_some()).then_some((row, column))
    };
    let (from, to) = match text.split_once(':') {
        Some((a, b)) => (corner(a).ok_or_else(wrong)?, corner(b).ok_or_else(wrong)?),
        None => (corner(text).ok_or_else(wrong)?, (None, None)),
    };
    let r = ExcelRange { first: (from.0.unwrap_or(0), from.1.unwrap_or(0)), last_row: to.0, last_column: to.1 };
    if r.last_row.is_some_and(|l| l < r.first.0) || r.last_column.is_some_and(|l| l < r.first.1) {
        return Err(format!("range = \"{text}\" ends before it begins"));
    }
    Ok(r)
}

/// `A` is 0, `AA` is 26.
pub fn excel_column(letters: &str) -> Option<u32> {
    if letters.is_empty() || letters.len() > 3 || !letters.bytes().all(|b| b.is_ascii_alphabetic()) {
        return None;
    }
    let n = letters.bytes().fold(0, |n, b| n * 26 + u32::from(b.to_ascii_uppercase() - b'A') + 1);
    (n <= 16_384).then(|| n - 1)
}

/// 26 is `AA`.
pub fn excel_letters(column: u32) -> String {
    let (mut n, mut out) = (column + 1, Vec::new());
    while n > 0 {
        out.push(char::from(b'A' + ((n - 1) % 26) as u8));
        n = (n - 1) / 26;
    }
    out.iter().rev().collect()
}

/// `decimal(18, 2)? at 金額`; without `at` the header is the column's own name.
pub fn parse_excel_column(name: &str, text: &str, nullable: bool) -> Result<(ColumnSpec, ExcelColumn), String> {
    let (kind, at) = match text.split_once(" at ") {
        Some((k, a)) => (k.trim(), Some(plain_header(a)).filter(|a| !a.is_empty())),
        None => (text.trim(), None),
    };
    let (spec, pattern) = parse_typed(name, kind, nullable)?;
    Ok((spec, ExcelColumn { at, pattern }))
}

/// Headers often have line breaks and extra spaces that nobody sees.
pub fn plain_header(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_and_letters() {
        let r = |t: &str| parse_excel_range(t).map(|r| (r.first, r.last_row, r.last_column));
        assert_eq!(r("B4"), Ok(((3, 1), None, None)));
        assert_eq!(r("b4:F"), Ok(((3, 1), None, Some(5))));
        assert_eq!(r("$B$4:$F$20"), Ok(((3, 1), Some(19), Some(5))));
        assert_eq!(r("B:F"), Ok(((0, 1), None, Some(5))));
        for bad in ["", "4B", "B4:A9", "B4:F2", "B0", "ZZZZ1", "B4:F:G"] {
            assert!(r(bad).is_err(), "{bad}");
        }
        for (n, l) in [(0, "A"), (25, "Z"), (26, "AA"), (701, "ZZ"), (702, "AAA"), (16_383, "XFD")] {
            assert_eq!((excel_letters(n).as_str(), excel_column(l)), (l, Some(n)));
        }
        assert_eq!(excel_column("XFE"), None);
    }
}
