//! `[map.<input>]`: where the rows and columns of an input are in the JSON of another system.
//!
//! ```toml
//! [map.apps]
//! rows = "application/items"
//!
//! [map.apps.columns]
//! cust_id = "../customer/id"
//! ```
//!
//! `rows`, `columns` and the paths mean the same as for a `source.file` that reads JSON. What is
//! not written has the name that the pipeline uses.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use ir::tree::{parse_tree_names, parse_tree_path, TreePath};
use ir::FlowInput;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use toml_edit::{DocumentMut, Item, Table, TableLike};

use crate::def::{self, From};
use crate::live::column_text;

/// How the settings are written, by the name of the input.
pub type Maps = BTreeMap<String, InputMap>;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputMap {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<String>,
    #[serde(default)]
    pub columns: BTreeMap<String, String>,
}

/// An input, and where to find it.
#[derive(Debug, Clone)]
pub struct Placed {
    pub input: FlowInput,
    /// Whether it has a map. What it does not use is then passed over instead of refused, because
    /// the other system decides what it sends.
    pub mapped: bool,
    pub rows: Vec<String>,
    /// One for each column.
    pub paths: Vec<TreePath>,
}

impl Placed {
    /// Names as in the pipeline.
    pub fn plain(input: FlowInput) -> Self {
        let paths = input.columns.iter().map(|c| TreePath { up: 0, names: vec![c.name.clone()] }).collect();
        Self { mapped: false, rows: vec![input.name.clone()], paths, input }
    }

    /// For an XML body with this outermost element. JSON has no name for the outermost level, so a
    /// place that does not begin with it is meant to be inside.
    pub fn within(&self, root: &str) -> Self {
        let mut r = self.clone();
        if !self.mapped || r.rows.first().is_none_or(|n| n != root) {
            r.rows.insert(0, root.to_string());
        }
        r
    }

    /// Where a column is, counted from the top.
    fn full(&self, p: &TreePath) -> Vec<String> {
        let mut all = self.rows[..self.rows.len() - p.up].to_vec();
        all.extend(p.names.iter().cloned());
        all
    }
}

/// `[map]` of a service file.
pub(crate) fn read(doc: &DocumentMut) -> Result<Maps> {
    let Some(all) = doc.get("map") else { return Ok(Maps::new()) };
    let all = all.as_table_like().context("map must be a [map.<input>] section")?;
    let mut out = Maps::new();
    for (input, one) in all.iter() {
        let one = one.as_table_like().with_context(|| format!("{input} in [map] must be a [map.{input}] section"))?;
        if let Some((k, _)) = one.iter().find(|(k, _)| !["rows", "columns"].contains(k)) {
            bail!("[map.{input}] does not know “{k}”; it can be rows or columns, and columns are matched in [map.{input}.columns]");
        }
        let rows = match one.get("rows") {
            None => None,
            Some(v) => Some(v.as_str().with_context(|| format!("rows in [map.{input}] must be text in quotes"))?.to_string()),
        };
        let mut columns = BTreeMap::new();
        if let Some(t) = one.get("columns") {
            let t = t.as_table_like().with_context(|| format!("columns must be a [map.{input}.columns] section, with <column> = \"<place in the JSON>\" on each line"))?;
            for (c, at) in t.iter() {
                let at = at.as_str().with_context(|| format!("{c} in [map.{input}.columns] must be text in quotes: a place in the JSON"))?;
                columns.insert(c.to_string(), at.to_string());
            }
        }
        if rows.is_none() && columns.is_empty() {
            bail!("[map.{input}] is empty; when all names are the same, leave it out");
        }
        out.insert(input.to_string(), InputMap { rows, columns });
    }
    Ok(out)
}

/// A message of Kafka is the row itself when there is only one input.
fn is_row(from: From, inputs: usize) -> bool {
    from == From::Kafka && inputs == 1
}

/// Put the maps next to the inputs, or say everything that is wrong with them.
pub fn readers(from: From, maps: &Maps, inputs: Vec<FlowInput>) -> Result<Vec<Placed>, Vec<String>> {
    let mut wrong = Vec::new();
    let list = |names: Vec<&str>| names.join(", ");
    for name in maps.keys().filter(|n| !inputs.iter().any(|i| i.name == **n)) {
        wrong.push(format!("“{name}” in [map.{name}] is not an input of the pipeline; it can be: {}", list(inputs.iter().map(|i| i.name.as_str()).collect())));
    }
    let alone = is_row(from, inputs.len());
    let mut out = Vec::with_capacity(inputs.len());
    for input in inputs {
        let mut r = Placed::plain(input);
        let name = r.input.name.clone();
        let Some(map) = maps.get(&name) else {
            out.push(r);
            continue;
        };
        r.mapped = true;
        if let Some(rows) = &map.rows {
            if alone {
                wrong.push(format!("[map.{name}] cannot have rows: when the pipeline has one input, each Kafka message is a row"));
            }
            match parse_tree_names(rows) {
                Ok(names) => r.rows = names,
                Err(m) => {
                    wrong.push(format!("rows in [map.{name}]: {m}"));
                    continue;
                }
            }
        }
        for (column, at) in &map.columns {
            let Some(n) = r.input.columns.iter().position(|c| c.name == *column) else {
                let known = list(r.input.columns.iter().map(|c| c.name.as_str()).collect());
                wrong.push(format!("“{column}” in [map.{name}.columns] is not a column of the input “{name}”; it can be: {known}. On the left is the column of the pipeline, on the right the place in the JSON"));
                continue;
            };
            let most = if alone { 0 } else { r.rows.len() };
            match parse_tree_path(at) {
                Err(m) => wrong.push(format!("{column} in [map.{name}.columns]: {m}")),
                Ok(p) if p.up > most => {
                    wrong.push(format!("{column} = \"{at}\" in [map.{name}.columns]: at most {most} levels up, because the rows are at “{}”", r.rows.join("/")));
                }
                Ok(p) => r.paths[n] = p,
            }
        }
        out.push(r);
    }
    if wrong.is_empty() {
        if let Err(m) = sample(&out, alone) {
            wrong.push(m);
        }
    }
    if wrong.is_empty() { Ok(out) } else { Err(wrong) }
}

/// What a caller sends, or a message holds, with the type of each value in its place. Fails when
/// one place would have to be a value and an object at the same time.
pub fn sample_of(from: From, readers: &[Placed]) -> Value {
    sample(readers, is_row(from, readers.len())).unwrap_or_default()
}

fn sample(readers: &[Placed], alone: bool) -> Result<Value, String> {
    let mut body = Value::Null;
    let clash = |r: &Placed, names: &[String]| {
        format!("[map.{}]: “{}” cannot be both a value and an object (or list); check the places of the columns", r.input.name, names.join("/"))
    };
    if !alone {
        for r in readers {
            let at = place(&mut body, &r.rows).ok_or_else(|| clash(r, &r.rows))?;
            match at {
                Value::Array(_) => {}
                Value::Null => *at = Value::Array(vec![Value::Object(Map::new())]),
                Value::Object(_) => *at = Value::Array(vec![at.take()]),
                _ => return Err(clash(r, &r.rows)),
            }
        }
    }
    for r in readers {
        for (c, p) in r.input.columns.iter().zip(&r.paths) {
            let names = if alone { p.names.clone() } else { r.full(p) };
            let mut at = place(&mut body, &names).ok_or_else(|| clash(r, &names))?;
            if p.names.is_empty() {
                if let Value::Array(rows) = at {
                    at = &mut rows[0];
                }
            }
            match at {
                Value::Null => *at = column_text(c).into(),
                Value::Object(o) if p.names.is_empty() && o.is_empty() => *at = column_text(c).into(),
                // The text of an XML element beside its attributes.
                Value::Object(o) if o.keys().all(|k| k.is_empty() || k.starts_with('@')) => {
                    o.entry("").or_insert_with(|| column_text(c).into());
                }
                // Two columns may take the same value.
                Value::String(_) => {}
                _ => return Err(clash(r, &names)),
            }
        }
    }
    Ok(body)
}

/// Go to a place and make what is missing on the way.
fn place<'a>(mut v: &'a mut Value, names: &[String]) -> Option<&'a mut Value> {
    for n in names {
        if let Value::Array(rows) = v {
            v = &mut rows[0];
        }
        if v.is_null() {
            *v = Value::Object(Map::new());
        }
        if v.is_string() && n.starts_with('@') {
            *v = Value::Object(Map::from_iter([(String::new(), v.take())]));
        }
        v = v.as_object_mut()?.entry(n.clone()).or_insert(Value::Null);
    }
    Some(v)
}

/// What a body holds that no input uses, and the columns that are nowhere in it.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Leftover {
    /// Places in the body, such as `application/branch`.
    pub unused: Vec<String>,
    /// Such as `apps.income`; they are empty in every row.
    pub absent: Vec<String>,
}

pub fn leftover(body: &Value, readers: &[Placed]) -> Leftover {
    let mut wanted: BTreeMap<Vec<String>, bool> = BTreeMap::new();
    for r in readers {
        for p in &r.paths {
            wanted.insert(r.full(p), false);
        }
    }
    let ways: BTreeSet<Vec<String>> = wanted
        .keys()
        .chain(readers.iter().map(|r| &r.rows))
        .flat_map(|names| (0..=names.len()).map(|n| names[..n].to_vec()))
        .collect();
    let mut unused = BTreeSet::new();
    walk(body, &mut Vec::new(), &mut wanted, &ways, &mut unused);
    let mut absent = Vec::new();
    for r in readers {
        for (c, p) in r.input.columns.iter().zip(&r.paths) {
            if !wanted[&r.full(p)] {
                absent.push(format!("{}.{}", r.input.name, c.name));
            }
        }
    }
    Leftover { unused: unused.into_iter().map(|n| n.join("/")).collect(), absent }
}

fn walk(v: &Value, at: &mut Vec<String>, wanted: &mut BTreeMap<Vec<String>, bool>, ways: &BTreeSet<Vec<String>>, unused: &mut BTreeSet<Vec<String>>) {
    if let Some(seen) = wanted.get_mut(at) {
        *seen = true;
    }
    if !ways.contains(at) {
        unused.insert(at.clone());
        return;
    }
    match v {
        Value::Array(all) => all.iter().for_each(|x| walk(x, at, wanted, ways, unused)),
        Value::Object(o) => {
            // The text of an XML element with attributes has no name of its own.
            for (k, x) in o.iter().filter(|(k, _)| !k.is_empty()) {
                at.push(k.clone());
                walk(x, at, wanted, ways, unused);
                at.pop();
            }
        }
        _ => {}
    }
}

/// Write the maps into the service file and leave the rest of it as it is. Refused when a map
/// does not fit the pipeline. Columns that have their own name are left out, and so is an input
/// without anything to say.
pub fn save(root: &Path, id: &str, maps: &Maps) -> Result<()> {
    let s = def::load(root, id)?;
    if s.from == From::File {
        bail!("“{id}” waits for files, so columns are matched in the format file or in source.file of the pipeline");
    }
    let inputs = crate::live::inputs(root, &s)?;
    let mut maps = maps.clone();
    for m in maps.values_mut() {
        m.columns.retain(|c, at| c != at.trim());
    }
    maps.retain(|_, m| m.rows.is_some() || !m.columns.is_empty());
    readers(s.from, &maps, inputs.clone()).map_err(|w| anyhow::anyhow!(w.join("\n")))?;

    let path = root.join("services").join(format!("{id}.svc.md"));
    let raw = fs::read_to_string(&path).with_context(|| format!("the service services/{id}.svc.md was not found"))?;
    let start = raw.lines().position(|l| l.starts_with("~~~~toml")).context("the service settings (~~~~toml service) were not found")?;
    let lines: Vec<&str> = raw.split_inclusive('\n').collect();
    let end = lines.iter().skip(start + 1).position(|l| l.starts_with("~~~~")).context("the ~~~~toml service block does not end with ~~~~")? + start + 1;
    let mut doc: DocumentMut = lines[start + 1..end].concat().replace('\r', "").parse().context("Service settings")?;
    write(&mut doc, &maps, &inputs);
    let mut settings = doc.to_string();
    if !settings.ends_with('\n') {
        settings.push('\n');
    }
    if raw.contains("\r\n") {
        settings = settings.replace('\n', "\r\n");
    }
    let text = format!("{}{settings}{}", lines[..=start].concat(), lines[end..].concat());
    // What is written has to say what was asked for.
    if def::parse(&text)?.map != maps {
        bail!("[map] in services/{id}.svc.md could not be changed; edit the file itself");
    }
    let new = path.with_extension("md.tmp");
    fs::write(&new, text)?;
    fs::rename(&new, &path)?;
    Ok(())
}

fn write(doc: &mut DocumentMut, maps: &Maps, inputs: &[FlowInput]) {
    if maps.is_empty() {
        doc.remove("map");
        return;
    }
    let all = table(doc.as_table_mut(), "map");
    let gone: Vec<String> = all.iter().map(|(k, _)| k.to_string()).filter(|k| !maps.contains_key(k)).collect();
    for k in gone {
        all.remove(&k);
    }
    for i in inputs {
        let Some(m) = maps.get(&i.name) else { continue };
        let one = table(all, &i.name);
        match &m.rows {
            Some(rows) => set(one, "rows", rows),
            None => drop(one.remove("rows")),
        }
        if let (None, Some(t)) = (&m.rows, all.get_mut(&i.name).and_then(Item::as_table_mut)) {
            // No heading above nothing.
            t.set_implicit(true);
        }
        let one = table(all, &i.name);
        if m.columns.is_empty() {
            one.remove("columns");
            continue;
        }
        let columns = table(one, "columns");
        let gone: Vec<String> = columns.iter().map(|(k, _)| k.to_string()).filter(|k| !m.columns.contains_key(k)).collect();
        for k in gone {
            columns.remove(&k);
        }
        for c in &i.columns {
            if let Some(at) = m.columns.get(&c.name) {
                set(columns, &c.name, at);
            }
        }
    }
}

/// The table `k`, made when it is not there. Its heading only shows when it has values.
fn table<'a>(t: &'a mut dyn TableLike, k: &str) -> &'a mut dyn TableLike {
    if t.get(k).is_none_or(|x| x.as_table_like().is_none()) {
        let mut new = Table::new();
        new.set_implicit(true);
        t.insert(k, Item::Table(new));
    }
    t.get_mut(k).and_then(Item::as_table_like_mut).expect("just made")
}

/// Keeps the remark behind the value.
fn set(t: &mut dyn TableLike, k: &str, text: &str) {
    let mut new = toml_edit::Value::from(text);
    if let Some(old) = t.get(k).and_then(Item::as_value) {
        *new.decor_mut() = old.decor().clone();
    }
    t.insert(k, Item::Value(new));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json::{read_inputs, row_of, write_outputs};

    fn inputs() -> Vec<FlowInput> {
        let c = |n: &str, t: &str| ir::parse_column_spec(n, t, false).unwrap();
        vec![
            FlowInput { name: "apps".into(), columns: vec![c("app_id", "string!"), c("cust_id", "string!"), c("amt", "decimal(6, 2)?")] },
            FlowInput { name: "cust".into(), columns: vec![c("cust_id", "string!"), c("rows", "int64?")] },
        ]
    }

    fn maps(toml: &str) -> Maps {
        read(&toml.parse().unwrap()).unwrap()
    }

    fn call(toml: &str, body: &str) -> String {
        let readers = readers(From::Api, &maps(toml), inputs()).unwrap();
        match read_inputs(body.as_bytes(), &readers) {
            Ok(all) => String::from_utf8(write_outputs(&all.into_iter().map(|(n, b)| (n, vec![b])).collect::<Vec<_>>()).unwrap()).unwrap(),
            Err(r) => format!("{}: {}", r.code, r.message),
        }
    }

    const NESTED: &str = "[map.apps]\nrows = \"customers/loans\"\n[map.apps.columns]\napp_id = \"no\"\ncust_id = \"../id\"\namt = \"money/amount\"\n[map.cust]\nrows = \"customers\"\n[map.cust.columns]\ncust_id = \"id\"\n";

    #[test]
    fn one_body_fills_several_inputs() {
        let body = r#"{"sent_by":"x","customers":[{"id":"C1","rows":3,"loans":[{"no":"A1","money":{"amount":"1.50"}},{"no":"A2","money":null}]},{"id":"C2"}]}"#;
        assert_eq!(
            call(NESTED, body),
            r#"{"apps":[{"app_id":"A1","cust_id":"C1","amt":"1.50"},{"app_id":"A2","cust_id":"C1","amt":null}],"cust":[{"cust_id":"C1","rows":3},{"cust_id":"C2","rows":null}]}"#
        );
        // An object that is not in a list is one row.
        assert_eq!(
            call(NESTED, r#"{"customers":{"id":"C1","loans":{"no":"A1"}}}"#),
            r#"{"apps":[{"app_id":"A1","cust_id":"C1","amt":null}],"cust":[{"cust_id":"C1","rows":null}]}"#
        );
        assert_eq!(call(NESTED, r#"{"customers":[]}"#), r#"{"apps":[],"cust":[]}"#);
    }

    #[test]
    fn an_input_without_a_map_stays_strict() {
        let map = "[map.apps.columns]\ncust_id = \"customer\"\n";
        let ok = r#"{"more":1,"apps":[{"app_id":"A1","customer":"C1","branch":"9"}],"cust":[]}"#;
        assert_eq!(call(map, ok), r#"{"apps":[{"app_id":"A1","cust_id":"C1","amt":null}],"cust":[]}"#);
        assert!(call(map, &ok.replace("\"cust\":[]", "\"cust\":[{\"cust_id\":\"C1\",\"age\":1}]")).contains("cust[0]: unknown column 'age'"));
        assert!(call(map, r#"{"apps":[]}"#).contains("input 'cust' is missing"));
        assert!(call("", ok).contains("no input 'more'"));
    }

    #[test]
    fn mistakes_are_told_with_the_names_of_the_sender() {
        let e = |body: &str| call(NESTED, body);
        assert_eq!(e("{}"), "missing_input: there is nothing at 'customers/loans'; send [] when it has no rows");
        assert_eq!(e(r#"{"customers":[{"id":"C1","loans":[{}]}]}"#), "missing_column: customers[0]/loans[0] has no 'no'");
        assert_eq!(e(r#"{"customers":[{"loans":[{"no":"A"}]}]}"#), "missing_column: customers[0]/loans[0] has no '../id'");
        assert_eq!(e(r#"{"customers":[{"id":"C","loans":[{"no":7}]}]}"#), "invalid_value: customers[0]/loans[0].no must be text in quotes");
        assert!(e(r#"{"customers":[{"id":"C","loans":[{"no":"A","money":{"amount":1.5}}]}]}"#).contains("customers[0]/loans[0]: 'money/amount' must be written as text"));
        assert!(e(r#"{"customers":[{"id":"C","loans":[{"no":"A","money":[{"amount":"1"}]}]}]}"#).contains("goes through a list"));
        assert!(e(r#"{"customers":[{"id":"C","loans":[{"no":"A","money":"1"}]}]}"#).contains("'amount' would have to be in an object"));
        assert!(e(r#"{"customers":[null]}"#).contains("customers[0] must not be null"));
        assert!(e(r#"{"customers":"C1"}"#).contains("customers must be an object"));
        assert!(call("[map.apps]\nrows = \".\"\n[map.cust]\nrows = \".\"\n", r#"[{"cust_id":"C"}]"#).contains("body[0] has no 'app_id'"));
    }

    #[test]
    fn what_does_not_fit_is_named() {
        let e = |toml: &str| readers(From::Api, &maps(toml), inputs()).unwrap_err().join("\n");
        assert!(e("[map.app]\nrows = \"a\"").contains("it can be: apps, cust"));
        assert!(e("[map.apps.columns]\ncustomer = \"cust_id\"").contains("it can be: app_id, cust_id, amt"));
        assert!(e("[map.apps.columns]\namt = \"a[0]\"").contains("amt"));
        assert!(e("[map.apps.columns]\namt = \"../../x\"").contains("at most 1 level"));
        assert!(e("[map.apps.columns]\namt = \"app_id/x\"").contains("cannot be both"));
        assert!(e("[map.apps]\nrows = \"a//b\"\n[map.cust]\nrows = \"*\"").lines().count() == 2);
        let bad = |toml: &str| format!("{:#}", read(&toml.parse().unwrap()).unwrap_err());
        assert!(bad("[map.apps]\ncust_id = \"x\"").contains("[map.apps.columns]"));
        assert!(bad("[map.apps]").contains("is empty"));
        assert!(bad("[map.apps.columns]\namt = 1").contains("in quotes"));
    }

    #[test]
    fn a_message_is_the_row_itself() {
        let one = || vec![inputs().remove(0)];
        let map = maps("[map.apps.columns]\ncust_id = \"customer/id\"");
        let r = readers(From::Kafka, &map, one()).unwrap();
        let row = |body: &str| row_of(&serde_json::from_str(body).unwrap(), &r[0]);
        assert_eq!(row(r#"{"app_id":"A","customer":{"id":"C"},"x":1}"#).unwrap().num_rows(), 1);
        assert_eq!(row(r#"{"app_id":"A"}"#).unwrap_err().message, "message has no 'customer/id'");
        assert_eq!(sample_of(From::Kafka, &r).to_string(), r#"{"app_id":"string!","customer":{"id":"string!"},"amt":"decimal(6, 2)?"}"#);
        let e = |toml: &str| readers(From::Kafka, &maps(toml), one()).unwrap_err().join("\n");
        assert!(e("[map.apps]\nrows = \"a\"").contains("cannot have rows"));
        assert!(e("[map.apps.columns]\namt = \"../x\"").contains("at most 0 level"));
    }

    #[test]
    fn a_sample_and_what_is_left_over() {
        let r = readers(From::Api, &maps(NESTED), inputs()).unwrap();
        assert_eq!(
            sample_of(From::Api, &r).to_string(),
            r#"{"customers":[{"loans":[{"no":"string!","money":{"amount":"decimal(6, 2)?"}}],"id":"string!","rows":"int64?"}]}"#
        );
        let body = serde_json::json!({"by": 1, "customers": [{"id": "C", "loans": [{"no": "A", "money": {"ccy": "HKD"}}, {"no": "B", "day": {}}]}]});
        let l = leftover(&body, &r);
        assert_eq!(l.unused, ["by", "customers/loans/day", "customers/loans/money/ccy"]);
        assert_eq!(l.absent, ["apps.amt", "cust.rows"]);
        // The value itself.
        let r = readers(From::Api, &maps("[map.cust]\nrows = \"ids\"\n[map.cust.columns]\ncust_id = \".\"\nrows = \"../n\""), inputs()).unwrap();
        assert_eq!(sample_of(From::Api, &r)["ids"].to_string(), r#"["string!"]"#);
        assert!(place(&mut serde_json::json!("text"), &["name".into()]).is_none(), "only attributes stand beside a text");
        let all = read_inputs(br#"{"apps":[],"ids":["C1","C2"],"n":2}"#, &r).unwrap();
        assert_eq!(all[1].1.num_rows(), 2);
    }
}
