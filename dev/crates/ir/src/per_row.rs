//! `${row.name}` in the address, the query and the body of a request that is made for each row.

use std::sync::OnceLock;

use regex::Regex;

use crate::StageNode;

/// A text with places for values of a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowPiece {
    /// May still have `${param.…}` and the like in it.
    Text(String),
    Value {
        column: String,
        /// In JSON: outside quotes, so that only a number, true, false or null may stand there.
        bare: bool,
    },
}

fn places() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\$\{row\.([^{}]*)\}").expect("valid regex"))
}

/// Take a text apart.
pub fn row_pieces(text: &str) -> Vec<RowPiece> {
    let mut out = Vec::new();
    let mut last = 0;
    let (mut quoted, mut escaped) = (false, false);
    for c in places().captures_iter(text) {
        let whole = c.get(0).expect("always there");
        let before = &text[last..whole.start()];
        for b in before.bytes() {
            match b {
                _ if escaped => escaped = false,
                b'\\' if quoted => escaped = true,
                b'"' => quoted = !quoted,
                _ => {}
            }
        }
        if !before.is_empty() {
            out.push(RowPiece::Text(before.to_string()));
        }
        out.push(RowPiece::Value { column: c[1].trim().to_string(), bare: !quoted });
        last = whole.end();
    }
    if last < text.len() {
        out.push(RowPiece::Text(text[last..].to_string()));
    }
    out
}

/// The columns that a node puts into its requests, each once, in the order they are first named.
pub fn row_columns(node: &StageNode) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for t in node.path_templates() {
        for c in places().captures_iter(t) {
            let name = c[1].trim().to_string();
            if !out.contains(&name) {
                out.push(name);
            }
        }
    }
    out
}

/// Whether the text is about a row, and which column is written wrongly.
pub(crate) fn wrong_place(columns: &[String]) -> Option<String> {
    columns.iter().find(|c| c.is_empty() || c.contains(':')).map(|c| match c.split_once(':') {
        Some((name, _)) => format!("${{row.{c}}}: nothing can follow the name of a column; dates are written as 2026-12-31. For another form make a text column in a transform.map first, and use ${{row.{name}}} for it"),
        None => "${row.…} needs the name of a column".to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotes_are_noticed() {
        let value = |column: &str, bare| RowPiece::Value { column: column.into(), bare };
        let text = |t: &str| RowPiece::Text(t.into());
        assert_eq!(
            row_pieces(r#"{"a\"": "${row.x}", "n": ${row.y}}"#),
            [text(r#"{"a\"": ""#), value("x", false), text(r#"", "n": "#), value("y", true), text("}")]
        );
        assert_eq!(row_pieces("/a/${param.d}"), [text("/a/${param.d}")]);
    }
}
