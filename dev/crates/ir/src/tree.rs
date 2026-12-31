//! Where the columns of JSON and XML are found.

use crate::dates::DatePattern;
use crate::{parse_column_spec, ColumnSpec};

/// Steps from the element that makes a row to a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreePath {
    /// How many levels to go up first (`../`).
    pub up: usize,
    /// Names from there; empty for the element itself. In XML `@name` is an attribute.
    pub names: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct TreeColumn {
    pub path: TreePath,
    /// How a date is written, if not as 2026-12-31.
    pub pattern: Option<DatePattern>,
}

/// How JSON and XML outputs arrange the rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TreeOutput {
    JsonLines,
    JsonArray,
    Xml { root: String, row: String },
}

/// Whether an element can have this name; a prefix is not allowed.
pub fn is_xml_name(name: &str) -> bool {
    name.chars().enumerate().all(|(i, c)| c.is_alphabetic() || c == '_' || (i > 0 && (c.is_alphanumeric() || c == '-' || c == '.')))
        && !name.is_empty()
}

/// Names separated by `/`. `~1` stands for a slash in a name, `~0` for `~`.
pub fn parse_tree_names(text: &str) -> Result<Vec<String>, String> {
    let text = text.trim();
    let text = text.strip_prefix('/').unwrap_or(text);
    if text.is_empty() || text == "." {
        return Ok(Vec::new());
    }
    text.split('/')
        .map(|n| match n.trim() {
            "" | "." | ".." => Err(format!("'{text}' must be names separated by /")),
            n if n.contains(['[', ']', '*']) => Err(format!("'{text}': lists are followed by themselves, so leave out [ ] and *")),
            n => Ok(n.replace("~1", "/").replace("~0", "~")),
        })
        .collect()
}

/// `total/amount`, or `../id` for a value one level up.
pub fn parse_tree_path(text: &str) -> Result<TreePath, String> {
    let mut rest = text.trim();
    let mut up = 0;
    while let Some(r) = rest.strip_prefix("..") {
        up += 1;
        rest = r.strip_prefix('/').unwrap_or(r);
    }
    let names = parse_tree_names(rest)?;
    if up > 0 && names.is_empty() {
        return Err("'..' needs the name of a value after it".to_string());
    }
    Ok(TreePath { up, names })
}

/// The path of `json_get` or `xml_get`: from the outermost element of XML, or from what is inside
/// the outermost brackets of JSON.
pub fn value_path(xml: bool, text: &str) -> Result<Vec<String>, String> {
    let names = parse_tree_names(text)?;
    if !xml && text.trim_start().starts_with("$.") {
        return Err(format!("'{text}': write the names with / between them, without $, such as customer/name"));
    }
    if xml && names.is_empty() {
        return Err("the path begins with the outermost element, such as order/customer".to_string());
    }
    for (i, n) in names.iter().enumerate().filter(|_| xml) {
        let attribute = n.strip_prefix('@').filter(|_| i > 0 && i + 1 == names.len());
        if !is_xml_name(attribute.unwrap_or(n)) {
            return Err(format!("'{text}': '{n}' cannot be the name of an element; leave out prefixes such as ns:, and write an attribute as @name at the end"));
        }
    }
    Ok(names)
}

/// The type of a column, with the letters of a date such as `date(yyyyMMdd)?` taken apart.
pub(crate) fn parse_typed(name: &str, kind: &str, nullable: bool) -> Result<(ColumnSpec, Option<DatePattern>), String> {
    let fail = |m: String| format!("column '{name}': {m}");
    let mut plain = kind.to_string();
    let mut pattern = None;
    for base in ["date", "timestamp"] {
        let Some(rest) = kind.strip_prefix(base).and_then(|r| r.trim_start().strip_prefix('(')) else { continue };
        let (letters, flags) = rest.split_once(')').ok_or_else(|| fail(format!("a bracket is not closed in '{kind}'")))?;
        pattern = Some(DatePattern::from_letters(letters.trim()).map_err(fail)?);
        plain = format!("{base}{flags}");
    }
    let spec = parse_column_spec(name, &plain, nullable).map_err(|e| fail(e.to_string()))?;
    Ok((spec, pattern))
}

/// `decimal(18, 2)? at total/amount`; without `at` the column's own name is looked for.
pub fn parse_tree_column(name: &str, text: &str, nullable: bool) -> Result<(ColumnSpec, TreeColumn), String> {
    let fail = |m: String| format!("column '{name}': {m}");
    let (kind, at) = match text.split_once(" at ") {
        Some((k, a)) => (k.trim(), Some(a.trim())),
        None => (text.trim(), None),
    };
    let (spec, pattern) = parse_typed(name, kind, nullable)?;
    let path = match at {
        Some(at) => parse_tree_path(at).map_err(fail)?,
        None => TreePath { up: 0, names: vec![name.to_string()] },
    };
    Ok((spec, TreeColumn { path, pattern }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_is_checked() {
        for (xml, good) in [(true, "order/@id"), (true, "/order/名稱"), (false, "a b/@id"), (false, "."), (false, "$oid")] {
            assert!(value_path(xml, good).is_ok(), "{good}");
        }
        for (xml, bad) in [
            (true, ""), (true, "@id"), (true, "a/@id/b"), (true, "n:a"), (true, "//a"), (true, "a/text()"), (true, "../a"),
            (false, "$.a"), (false, "a[0]"), (false, "a//b"), (false, "../a"),
        ] {
            assert!(value_path(xml, bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_column_says_where_its_value_is() {
        let at = |text: &str| parse_tree_column("amt", text, true).map(|(_, c)| (c.path.up, c.path.names.join("|")));
        assert_eq!(at("decimal(18, 2)"), Ok((0, "amt".into())));
        assert_eq!(at("decimal(18, 2)! at total/amount"), Ok((0, "total|amount".into())));
        assert_eq!(at("string at ../../@id"), Ok((2, "@id".into())));
        assert_eq!(at("string at ."), Ok((0, "".into())));
        assert_eq!(at("string at a~1b"), Ok((0, "a/b".into())));
        for bad in ["string at ..", "string at a//b", "string at a[0]", "date(yyyy", "money"] {
            assert!(at(bad).is_err(), "{bad}");
        }
        let (spec, c) = parse_tree_column("d", "date(yyyyMMdd)! pii at x", true).unwrap();
        assert!(!spec.nullable && spec.pii && c.pattern.is_some());
    }
}
