//! Files that a person drops on a page: kept in data/in of the project. And what is in a file, so
//! that its columns need not be typed.

use std::fs;
use std::path::{Component, Path};

use anyhow::{bail, Context, Result};
use serde_json::{json, Map, Value};

const FOLDER: &str = "data/in";
const TEXT: [&str; 4] = ["csv", "tsv", "txt", "dat"];
const OTHER: [&str; 4] = ["xlsx", "json", "xml", "parquet"];

/// Without `.gz`.
fn ending(name: &str) -> String {
    let name = name.to_ascii_lowercase();
    name.strip_suffix(".gz").unwrap_or(&name).rsplit_once('.').map_or(String::new(), |(_, e)| e.to_string())
}

/// Keep the file. One with the same name and other content is only replaced when that was agreed.
pub fn keep(root: &Path, name: &str, bytes: &[u8], replace: bool) -> Result<Value> {
    let plain = !name.is_empty() && !name.starts_with('.') && name.len() <= 200 && !name.chars().any(|c| c.is_control() || "/\\:*?\"<>|$".contains(c));
    if !plain {
        bail!("'{name}' cannot be the name of a file here; give it a plain name first");
    }
    if ![&TEXT[..], &OTHER[..]].concat().contains(&ending(name).as_str()) {
        bail!("'{name}' is not a CSV, Excel, JSON, XML or Parquet file");
    }
    let uri = format!("{FOLDER}/{name}");
    let to = root.join(&uri);
    if !replace && to.exists() && fs::read(&to).map_or(true, |old| old != bytes) {
        return Ok(json!({ "uri": uri, "taken": true }));
    }
    fs::create_dir_all(root.join(FOLDER))?;
    crate::server::atomic_write(&to, bytes).with_context(|| format!("cannot write '{uri}'"))?;
    Ok(json!({ "uri": uri, "taken": false }))
}

/// The settings of a step that reads this file: columns with their types, separator, encoding.
/// Only for text files; the others say themselves what they hold, or need no columns.
pub fn columns(root: &Path, uri: &str) -> Result<Value> {
    let inside = !uri.is_empty() && Path::new(uri).components().all(|c| matches!(c, Component::Normal(_) | Component::CurDir));
    let file = root.join(uri);
    // A link must not lead out of the project either.
    if !inside || file.canonicalize().is_ok_and(|f| root.canonicalize().is_ok_and(|r| !f.starts_with(r))) {
        bail!("'{uri}' is not a file in this project");
    }
    if !TEXT.contains(&ending(uri).as_str()) {
        return Ok(json!({ "settings": {}, "remarks": [] }));
    }
    if !file.is_file() {
        bail!("there is no file '{uri}'");
    }
    let found = devx::format_draft::read_with(&file)?;
    let mut settings: Map<String, Value> = found.settings;
    if ending(uri) != "csv" {
        settings.insert("format".into(), "csv".into());
    }
    settings.insert("schema".into(), found.columns.into_iter().map(|(k, v)| (k, Value::String(v))).collect::<Map<_, _>>().into());
    Ok(json!({ "settings": settings, "remarks": found.remarks }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dropped_file_is_kept_and_its_columns_are_known() {
        let t = tempfile::tempdir().unwrap();
        let csv = b"Order ID,order_date,amount,qty\nA1,2026-11-01,65.80,2\nA2,2026-11-02,6.5,1\n";
        assert_eq!(keep(t.path(), "orders.csv", csv, false).unwrap(), json!({ "uri": "data/in/orders.csv", "taken": false }));
        let v = columns(t.path(), "data/in/orders.csv").unwrap();
        assert_eq!(v["settings"], json!({ "schema": { "Order ID": "string!", "order_date": "date!", "amount": "decimal(18, 2)!", "qty": "int!" } }));

        // The same file again is no question; another one with its name is.
        assert_eq!(keep(t.path(), "orders.csv", csv, false).unwrap()["taken"], false);
        assert_eq!(keep(t.path(), "orders.csv", b"a,b\n1,2\n", false).unwrap()["taken"], true);
        assert_eq!(fs::read(t.path().join("data/in/orders.csv")).unwrap(), csv);
        assert_eq!(keep(t.path(), "orders.csv", b"a,b\n1,2\n", true).unwrap()["taken"], false);
        assert_eq!(fs::read(t.path().join("data/in/orders.csv")).unwrap(), b"a,b\n1,2\n");

        keep(t.path(), "de.txt", "k;v\nx;1,234.50\n".as_bytes(), false).unwrap();
        let v = columns(t.path(), "data/in/de.txt").unwrap();
        assert_eq!(v["settings"], json!({ "delimiter": ";", "format": "csv", "schema": { "k": "string!", "v": "string!" } }));
        assert!(v["remarks"].to_string().contains("1,234"), "{v}");
        assert_eq!(columns(t.path(), "data/in/book.xlsx").unwrap()["settings"], json!({}));
    }

    #[test]
    fn nothing_outside_the_project_is_written_or_read() {
        let t = tempfile::tempdir().unwrap();
        for name in ["", ".env", "../a.csv", "a/b.csv", "a\\b.csv", "C:a.csv", "run.sh", "a", "${x}.csv"] {
            assert!(keep(t.path(), name, b"a,b\n", true).is_err(), "{name}");
        }
        assert!(fs::read_dir(t.path()).unwrap().next().is_none());
        for uri in ["", "../a.csv", "/etc/hosts.csv", "data/../../a.csv", "data/in/none.csv"] {
            assert!(columns(t.path(), uri).is_err(), "{uri}");
        }
    }
}
