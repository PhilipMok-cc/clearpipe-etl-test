//! JSON and XML outputs: one flat object or element per row.

use std::io::Write;

use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::execution::SendableRecordBatchStream;
use futures::StreamExt;
use ir::tree::{is_xml_name, TreeOutput};

use super::*;

type Written<T> = std::result::Result<T, DataFusionError>;

pub(super) async fn write_tree(mut rows: SendableRecordBatchStream, mut out: OutputFile, how: &TreeOutput) -> Written<u64> {
    let refuse = |m: String| DataFusionError::Execution(m);
    let schema = rows.schema();
    let xml = matches!(how, TreeOutput::Xml { .. });
    if let Some(f) = schema.fields().iter().find(|f| xml && !is_xml_name(f.name())) {
        return Err(refuse(format!("'{}' cannot be the name of an XML element; rename the column first", f.name())));
    }
    match how {
        TreeOutput::JsonLines => {}
        TreeOutput::JsonArray => out.write_all(b"[")?,
        TreeOutput::Xml { root, .. } => write!(out, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<{root}>\n")?,
    }
    let names: Vec<String> =
        schema.fields().iter().map(|f| if xml { f.name().clone() } else { json_text(f.name()) }).collect();
    let options = FormatOptions::default().with_timestamp_format(Some("%Y-%m-%dT%H:%M:%S%.f"));
    let mut count = 0u64;
    let mut line = String::new();
    while let Some(batch) = rows.next().await {
        let batch = batch?;
        let cells = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        // JSON has numbers and true/false; everything else is text.
        let bare: Vec<bool> =
            batch.columns().iter().map(|c| c.data_type().is_numeric() || c.data_type() == &DataType::Boolean).collect();
        for r in 0..batch.num_rows() {
            line.clear();
            match how {
                TreeOutput::Xml { row, .. } => {
                    line.push_str(&format!("  <{row}>"));
                    for (i, name) in names.iter().enumerate() {
                        if batch.column(i).is_null(r) {
                            continue;
                        }
                        let text = cells[i].value(r).try_to_string()?;
                        let text = xml_text(&text).ok_or_else(|| {
                            refuse(format!("row {}: '{name}' has a control character, which XML cannot hold", count + 1))
                        })?;
                        line.push_str(&format!("<{name}>{text}</{name}>"));
                    }
                    line.push_str(&format!("</{row}>\n"));
                }
                _ => {
                    if *how == TreeOutput::JsonArray {
                        line.push_str(if count == 0 { "\n" } else { ",\n" });
                    }
                    line.push('{');
                    for (i, name) in names.iter().enumerate() {
                        if i > 0 {
                            line.push(',');
                        }
                        line.push_str(name);
                        line.push(':');
                        if batch.column(i).is_null(r) {
                            line.push_str("null");
                            continue;
                        }
                        let text = cells[i].value(r).try_to_string()?;
                        // NaN and infinity are not numbers in JSON.
                        if bare[i] && !text.ends_with(['N', 'f']) {
                            line.push_str(&text);
                        } else {
                            line.push_str(&json_text(&text));
                        }
                    }
                    line.push('}');
                    if *how == TreeOutput::JsonLines {
                        line.push('\n');
                    }
                }
            }
            out.write_all(line.as_bytes())?;
            count += 1;
        }
    }
    match how {
        TreeOutput::JsonLines => {}
        TreeOutput::JsonArray => out.write_all(b"\n]\n")?,
        TreeOutput::Xml { root, .. } => writeln!(out, "</{root}>")?,
    }
    out.finish()?;
    Ok(count)
}

fn json_text(text: &str) -> String {
    serde_json::Value::from(text).to_string()
}

fn xml_text(text: &str) -> Option<String> {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            // Readers turn a bare carriage return into a line feed.
            '\r' => out.push_str("&#13;"),
            '\t' | '\n' => out.push(c),
            c if c < ' ' || c == '\u{fffe}' || c == '\u{ffff}' => return None,
            c => out.push(c),
        }
    }
    Some(out)
}
