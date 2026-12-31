//! Requests about single rows: questions to a service (`source.file` with `input`), and the texts
//! for both these and the rows that [`super::calls`] sends.

use std::fs::File;
use std::io::{BufWriter, Read, Write};

use connectors::remote::{Fetch, Remote, AT_ONCE};
use connectors::tree::has_place;
use datafusion::arrow::array::ArrayRef;
use ir::tree::{TreeColumn, TreePath};
use ir::{row_columns, row_pieces, RemoteFile, RowPiece, Sent};

use super::*;

/// How values are written so that they cannot change what is around them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Form {
    Address,
    /// Encoded later, together with its name.
    Query,
    Json,
    Xml,
}

#[derive(Debug)]
enum Part {
    Text(String),
    Value {
        at: usize,
        /// Quotation marks and nothing else stand around it, so that NULL can take their place.
        alone: bool,
    },
}

#[derive(Debug)]
struct Template {
    parts: Vec<Part>,
    form: Form,
}

impl Template {
    fn new(text: &str, form: Form, used: &[(String, DataType)], resolved: &ResolvedParams) -> Result<Self> {
        let pieces = row_pieces(text);
        let mut parts = Vec::with_capacity(pieces.len());
        for (i, p) in pieces.iter().enumerate() {
            parts.push(match p {
                RowPiece::Text(t) => Part::Text(match form {
                    Form::Address | Form::Query => expand_uri_template(t, resolved)?,
                    Form::Json | Form::Xml => remote::fill_text(t, form == Form::Xml, resolved)?,
                }),
                RowPiece::Value { column, bare } => {
                    let at = used.iter().position(|(n, _)| n == column).with_context(|| format!("no column '{column}'"))?;
                    let plain = used[at].1.is_numeric() || used[at].1 == DataType::Boolean;
                    if form == Form::Json && *bare && !plain {
                        bail!("'body': '{column}' is text or a date, so ${{row.{column}}} needs quotation marks around it");
                    }
                    let text = |i: Option<usize>| match i.and_then(|i| pieces.get(i)) {
                        Some(RowPiece::Text(t)) => t.as_str(),
                        _ => "",
                    };
                    let (before, after) = (text(i.checked_sub(1)), text(Some(i + 1)));
                    let alone = form == Form::Json && !bare && before.ends_with('"') && !before.ends_with("\\\"") && after.starts_with('"');
                    Part::Value { at, alone }
                }
            });
        }
        Ok(Self { parts, form })
    }

    fn fill(&self, row: &[Option<String>]) -> Result<String> {
        let mut out = String::new();
        let mut quote_gone = false;
        for p in &self.parts {
            match p {
                Part::Text(t) => out.push_str(if std::mem::take(&mut quote_gone) { &t[1..] } else { t }),
                Part::Value { at, alone } => match (&row[*at], self.form) {
                    (None, Form::Json) if *alone => {
                        out.pop();
                        out.push_str("null");
                        quote_gone = true;
                    }
                    // In a longer text NULL is nothing, and as a number it is null.
                    (None, Form::Json) => out.push_str(if self.quoted(&out) { "" } else { "null" }),
                    (None, _) => {}
                    (Some(v), Form::Address) => encode(v, &mut out),
                    (Some(v), Form::Query) => out.push_str(v),
                    (Some(v), Form::Json) => {
                        let text = serde_json::Value::from(v.as_str()).to_string();
                        out.push_str(&text[1..text.len() - 1]);
                    }
                    (Some(v), Form::Xml) => out.push_str(&connectors::soap::escape(v).map_err(|e| anyhow::anyhow!("'body': {e}"))?),
                },
            }
        }
        if self.form == Form::Address {
            let path = out.split('?').next().unwrap_or_default();
            if path.split('/').any(|p| p == "." || p == "..") {
                bail!("'uri': with the values of a row it becomes '{path}', which leads to another place");
            }
        }
        Ok(out)
    }

    /// Whether the end of a JSON text is inside quotation marks.
    fn quoted(&self, text: &str) -> bool {
        let (mut quoted, mut escaped) = (false, false);
        for b in text.bytes() {
            match b {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => quoted = !quoted,
                _ => {}
            }
        }
        quoted
    }
}

/// Everything but letters, digits and `-._~` as `%XX`, so that a value stays one part of a path.
fn encode(value: &str, out: &mut String) {
    for b in value.bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => out.push(b as char),
            b => out.push_str(&format!("%{b:02X}")),
        }
    }
}

/// The text of a value in a request.
fn value_text(column: &ArrayRef, row: usize) -> Option<String> {
    if column.is_null(row) {
        return None;
    }
    let text = format_cell(column, row);
    Some(if matches!(column.data_type(), DataType::Timestamp(..)) { text.replacen(' ', "T", 1) } else { text })
}

/// What a node asks or sends for a row.
#[derive(Debug)]
pub(super) struct Requests {
    path: Template,
    query: Vec<(String, Template)>,
    body: Option<(Template, Option<String>)>,
    /// The columns that the texts name, in the order they are first named.
    pub columns: Vec<String>,
    places: Vec<usize>,
}

pub(super) struct Request {
    pub path: String,
    pub query: Vec<(String, String)>,
    pub sent: Option<Sent>,
}

impl Requests {
    pub fn new(stage: &StageNode, from: &RemoteFile, input: &Schema, resolved: &ResolvedParams) -> Result<Self> {
        let columns = row_columns(stage);
        let places = columns_at(input, &columns)?;
        let used: Vec<(String, DataType)> = columns.iter().zip(&places).map(|(n, i)| (n.clone(), input.field(*i).data_type().clone())).collect();
        let uri = stage.path_templates().first().copied().unwrap_or_default();
        let mut query = Vec::new();
        for (k, v) in &from.query {
            query.push((k.clone(), Template::new(v, Form::Query, &used, resolved)?));
        }
        let body = match &from.sent {
            None => None,
            Some(s) => {
                let form = if s.body.starts_with('<') { Form::Xml } else { Form::Json };
                Some((Template::new(&s.body, form, &used, resolved)?, s.soap.clone()))
            }
        };
        Ok(Self { path: Template::new(uri, Form::Address, &used, resolved)?, query, body, columns, places })
    }

    pub fn values(&self, batch: &RecordBatch, row: usize) -> Vec<Option<String>> {
        self.places.iter().map(|i| value_text(batch.column(*i), row)).collect()
    }

    pub fn fill(&self, row: &[Option<String>]) -> Result<Request> {
        let mut query = Vec::with_capacity(self.query.len());
        for (k, t) in &self.query {
            query.push((k.clone(), t.fill(row)?));
        }
        let sent = match &self.body {
            None => None,
            Some((t, soap)) => {
                let body = t.fill(row)?;
                remote::check_body(&body)?;
                Some(Sent { body, soap: soap.clone() })
            }
        };
        Ok(Request { path: self.path.fill(row)?, query, sent })
    }
}

/// Where columns are in a table, by their exact names.
pub(super) fn columns_at(schema: &Schema, names: &[String]) -> Result<Vec<usize>> {
    let place = |n: &String| {
        schema.fields().iter().position(|f| f.name() == n).with_context(|| {
            let known: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            format!("the rows have no column '{n}'; they have: {}", known.join(", "))
        })
    };
    names.iter().map(place).collect()
}

/// `name=value` for people, without personal data.
pub(super) fn told(names: &[String], values: &[Option<String>], hidden: &HashSet<String>) -> String {
    let one = |(n, v): (&String, &Option<String>)| match v {
        Some(_) if hidden.contains(n) => format!("{n}=***"),
        Some(v) => format!("{n}={v}"),
        None => format!("{n}=NULL"),
    };
    names.iter().zip(values).map(one).collect::<Vec<_>>().join(", ")
}

/// All answers as one document, and how to read it.
pub(super) struct Asked {
    _dir: Temporary,
    pub path: PathBuf,
    pub rows: Vec<String>,
    pub columns: Vec<TreeColumn>,
}

impl Executor<'_> {
    /// Ask a service about each different row of `input`, and put the answers together in the order
    /// in which the rows first came.
    pub(super) async fn ask_each(&mut self, stage: &StageNode, from: &RemoteFile, input: &str) -> Result<Asked> {
        let StageKind::SourceTree { xml, rows, columns, encoding, .. } = &stage.kind else { bail!("only JSON and XML answers can be asked for") };
        let server = remote::file_server(self.resolved, &from.connection)?;
        if server.type_name() != "http" {
            bail!("'input' asks a REST or SOAP service, and connection '{}' is of type {}", from.connection, server.type_name());
        }
        let mut read = self.open(input).await?;
        let asks = Requests::new(stage, from, &read.schema(), self.resolved)?;
        let (mut questions, mut seen) = (Vec::new(), HashSet::new());
        let mut empty = 0;
        while let Some(b) = read.next().await? {
            for r in 0..b.num_rows() {
                let row = asks.values(&b, r);
                if row.iter().any(|v| v.as_ref().is_none_or(|v| v.trim().is_empty())) {
                    empty += 1;
                } else if !seen.contains(&row) {
                    seen.insert(row.clone());
                    questions.push(row);
                }
            }
        }
        drop(seen);
        let mut tell = |m: String| self.out.warnings.push(format!("source '{}': {m}", stage.id));
        if empty > 0 {
            tell(format!("{empty} rows were not asked about, because {} is empty", asks.columns.join(" or ")));
        }

        let dir = Temporary::new("clearpipe-in-").context("cannot make a temporary folder")?;
        self.cfg.progress.uses(dir.path());
        let hidden = self.pii.columns_for(input);
        let about = |q: &[Option<String>]| format!("asking about {}", told(&asks.columns, q, &hidden));
        let remote = Remote::connect(server).await?;
        let ask = |(n, q): (usize, &Vec<Option<String>>)| {
            let request = asks.fill(q);
            let (remote, folder) = (&remote, dir.path().join(n.to_string()));
            async move {
                let request = request?;
                fs::create_dir(&folder)?;
                let what = Fetch {
                    path: &request.path,
                    extension: if *xml { "xml" } else { "json" },
                    query: &request.query,
                    pages: from.pages.as_ref(),
                    sent: request.sent.as_ref(),
                    rows: (!xml).then_some(rows.as_slice()),
                    done_file: false,
                    each: true,
                };
                let got = remote.fetch(&what, &folder).await?;
                anyhow::Ok((folder, got))
            }
        };

        let path = dir.path().join(if *xml { "answers.xml" } else { "answers.jsonl" });
        let mut out = BufWriter::new(File::create(&path)?);
        if *xml {
            out.write_all(b"<asked>")?;
        }
        let (mut missing, mut without, mut with) = (0, 0, 0);
        let work: Vec<_> = questions.iter().enumerate().map(ask).collect();
        let mut answers = futures::stream::iter(work).buffered(AT_ONCE);
        for q in &questions {
            let (folder, got) = answers.next().await.context("an answer is missing")?.with_context(|| about(q))?;
            self.cfg.progress.add_read(1)?;
            if got.missing {
                missing += 1;
            }
            let mut any = false;
            for f in &got.files {
                let text = answer_text(f, encoding.as_deref()).with_context(|| about(q))?;
                if text.trim().is_empty() {
                    continue;
                }
                if !has_place(*xml, &text, rows).map_err(anyhow::Error::msg).with_context(|| about(q))? {
                    continue;
                }
                any = true;
                write_answer(&mut out, *xml, &asks.columns, q, &text).with_context(|| about(q))?;
            }
            without += u64::from(!any && !got.missing);
            with += u64::from(any);
            fs::remove_dir_all(&folder)?;
        }
        drop(answers);
        if with == 0 {
            // The place of the rows with nothing in it, so that only the columns come out.
            let nothing = match *xml {
                true => {
                    let above = rows.split_last().map_or(&[][..], |(_, a)| a);
                    let open: String = above.iter().map(|n| format!("<{n}>")).collect();
                    let close: String = above.iter().rev().map(|n| format!("</{n}>")).collect();
                    format!("<q><question/><answer>{open}{close}</answer></q>")
                }
                false => {
                    let answer = rows.iter().rev().fold(serde_json::json!([]), |inner, n| serde_json::json!({ n.as_str(): inner }));
                    serde_json::json!({ "question": {}, "answer": answer }).to_string()
                }
            };
            out.write_all(nothing.as_bytes())?;
        }
        if *xml {
            out.write_all(b"</asked>")?;
        }
        out.flush()?;
        let all = questions.len();
        let place = rows.join("/");
        if missing > 0 {
            tell(match missing == all {
                true => format!("the service knows nothing about any of the {all} questions (404); check 'uri'"),
                false => format!("the service knows nothing about {missing} of {all} questions (404)"),
            });
        }
        if without > 0 {
            tell(match with == 0 {
                true => format!("none of the answers has anything at '{place}'; check 'rows'"),
                false => format!("{without} of {all} answers have nothing at '{place}'"),
            });
        }

        let up = rows.len() + 1;
        let columns = columns.iter().map(|c| match asks.columns.iter().position(|n| c.path.up == 0 && c.path.names == [n.clone()]) {
            Some(i) => {
                let name = if *xml { format!("c{i}") } else { asks.columns[i].clone() };
                TreeColumn { path: TreePath { up, names: vec!["question".to_string(), name] }, ..c.clone() }
            }
            None => c.clone(),
        });
        let columns = columns.collect();
        let above: &[&str] = if *xml { &["asked", "q", "answer"] } else { &["answer"] };
        let rows = above.iter().map(|s| s.to_string()).chain(rows.iter().cloned()).collect();
        Ok(Asked { _dir: dir, path, rows, columns })
    }
}

fn answer_text(file: &Path, encoding: Option<&str>) -> Result<String> {
    let mut bytes = Vec::new();
    operators::text_file::open_file(file, None)?.read_to_end(&mut bytes)?;
    let named = encoding.map(|e| format!("text/plain;charset={e}"));
    connectors::soap::decode(&bytes, named.as_deref()).map_err(anyhow::Error::msg)
}

/// One question with its answer. The answer is known to be well formed.
fn write_answer(out: &mut impl Write, xml: bool, columns: &[String], question: &[Option<String>], answer: &str) -> Result<()> {
    if xml {
        out.write_all(b"<q><question>")?;
        for (i, v) in question.iter().enumerate() {
            let v = connectors::soap::escape(v.as_deref().unwrap_or_default()).map_err(anyhow::Error::msg)?;
            write!(out, "<c{i}>{v}</c{i}>")?;
        }
        let answer = connectors::soap::without_declaration(answer);
        if answer.contains("<!DOCTYPE") {
            bail!("XML_PARSE_ERROR: the answer has a DOCTYPE, which is not read");
        }
        write!(out, "</question><answer>{answer}</answer></q>")?;
        return Ok(());
    }
    let answer = answer.trim_start_matches('\u{feff}');
    serde_json::from_str::<serde::de::IgnoredAny>(answer).map_err(|e| anyhow::anyhow!("JSON_PARSE_ERROR: {e}"))?;
    let question: serde_json::Map<String, serde_json::Value> = columns.iter().cloned().zip(question.iter().map(|v| v.clone().into())).collect();
    // New lines can only stand between values.
    let answer = answer.replace(['\n', '\r'], " ");
    writeln!(out, "{{\"question\":{},\"answer\":{answer}}}", serde_json::Value::Object(question))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filled(text: &str, form: Form, row: &[Option<&str>]) -> Result<String> {
        let used = [("a".to_string(), DataType::Utf8), ("n".to_string(), DataType::Int64)];
        let row: Vec<_> = row.iter().map(|v| v.map(String::from)).collect();
        Template::new(text, form, &used, &ResolvedParams::default())?.fill(&row)
    }

    #[test]
    fn values_stay_values() {
        let row = [Some("x/../\"<é"), Some("7")];
        assert_eq!(filled("/c/${row.a}?n=${row.n}", Form::Address, &row).unwrap(), "/c/x%2F..%2F%22%3C%C3%A9?n=7");
        assert!(filled("/c/${row.a}/d", Form::Address, &[Some(".."), None]).is_err());
        assert_eq!(filled(r#"{"a":"${row.a}","n":${row.n}}"#, Form::Json, &row).unwrap(), r#"{"a":"x/../\"<é","n":7}"#);
        assert_eq!(filled("<a>${row.a}</a>", Form::Xml, &row).unwrap(), "<a>x/../&quot;&lt;é</a>");
        assert!(filled(r#"{"a":${row.a}}"#, Form::Json, &row).is_err());
    }

    #[test]
    fn null_in_json() {
        let text = r#"{"a":"${row.a}","b":"no ${row.a}!","n":${row.n}}"#;
        assert_eq!(filled(text, Form::Json, &[None, None]).unwrap(), r#"{"a":null,"b":"no !","n":null}"#);
    }
}
