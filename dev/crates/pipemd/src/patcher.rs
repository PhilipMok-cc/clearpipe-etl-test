use toml_edit::{ArrayOfTables, Item, Table, Value};

use crate::{parse_pipe_md, BlockKind, PipeDocument, PipeMdError, TableAnchorKind};

fn more_key(stage_type: &str) -> Option<&'static str> {
    match stage_type {
        "transform.join" => Some("right"),
        "transform.lookup" => Some("ref"),
        _ => None,
    }
}

fn more_index(stage_type: &str, alias: &str) -> Option<usize> {
    let prefix = more_key(stage_type)?;
    let n: usize = alias.strip_prefix(prefix)?.parse().ok()?;
    (n >= 2 && format!("{prefix}{n}") == alias).then_some(n - 2)
}

fn more_len(doc: &toml_edit::DocumentMut) -> usize {
    match doc.get("more") {
        Some(i) if i.is_array_of_tables() => i.as_array_of_tables().unwrap().len(),
        Some(i) if i.is_array() => {
            i.as_array().unwrap().iter().filter(|v| v.is_inline_table()).count()
        }
        _ => 0,
    }
}

/// Setting names of the inputs of stages that tell several inputs apart.
pub fn named_inputs(stage_type: &str, doc: &toml_edit::DocumentMut) -> Vec<String> {
    let base: &[&str] = match stage_type {
        "transform.join" => &["left", "right"],
        "transform.change_capture" => &["before", "after"],
        "transform.lookup" => &["main", "ref"],
        "transform.waterfall" => &["supply", "demand", "links"],
        _ => return Vec::new(),
    };
    let mut out: Vec<String> = base.iter().map(|s| (*s).to_string()).collect();
    if let Some(key) = more_key(stage_type) {
        for i in 0..more_len(doc) {
            out.push(format!("{key}{}", i + 2));
        }
    }
    out
}

/// Upstream reference for one of [`named_inputs`], reading into `[[more]]` for `right2`, `ref2`, …
pub fn named_input<'a>(doc: &'a toml_edit::DocumentMut, alias: &str) -> Option<&'a str> {
    if let Some(s) = doc.get(alias).and_then(|v| v.as_str()) {
        return Some(s);
    }
    let ty = doc.get("type").and_then(|v| v.as_str()).unwrap_or("");
    let idx = more_index(ty, alias)?;
    let key = more_key(ty)?;
    if let Some(arr) = doc.get("more").and_then(|v| v.as_array_of_tables()) {
        return arr.get(idx)?.get(key)?.as_str();
    }
    doc.get("more")
        .and_then(|v| v.as_array())?
        .get(idx)?
        .as_inline_table()?
        .get(key)?
        .as_str()
}

/// A list of strings; one string counts as a list of one.
fn string_list(doc: &toml_edit::DocumentMut, key: &str) -> Vec<String> {
    let item = doc.get(key);
    if let Some(one) = item.and_then(|i| i.as_str()) {
        return if one.is_empty() { Vec::new() } else { vec![one.to_string()] };
    }
    item.and_then(|i| i.as_array())
        .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
        .unwrap_or_default()
}

fn set_string_list(doc: &mut toml_edit::DocumentMut, key: &str, values: &[String]) {
    let mut new_v = Value::Array(values.iter().map(String::as_str).collect());
    if let Some(old_v) = doc.get(key).and_then(|i| i.as_value()) {
        *new_v.decor_mut() = old_v.decor().clone();
    }
    doc[key] = Item::Value(new_v);
}

fn rewrite_stage_ref(val: &str, old_id: &str, new_id: &str) -> Option<String> {
    if val == old_id {
        Some(new_id.to_string())
    } else if let Some(suffix) = val.strip_prefix(old_id) {
        if suffix.starts_with('.') {
            Some(format!("{new_id}{suffix}"))
        } else {
            None
        }
    } else {
        None
    }
}

/// Replace what a node refers to: `f` gets each `stage` or `stage.port` and gives the new one, if
/// any. Whether something changed is the result.
pub fn rewrite_refs(doc: &mut toml_edit::DocumentMut, f: &mut dyn FnMut(&str) -> Option<String>) -> bool {
    let mut changed = false;
    for key in ["input", "left", "right", "main", "ref", "before", "after", "supply", "demand", "links"] {
        if let Some(next) = doc.get(key).and_then(|i| i.as_str()).and_then(&mut *f) {
            replace_toml_str_preserving_decor(&mut doc[key], &next);
            changed = true;
        }
    }
    if let Some(arr) = doc.get_mut("more").and_then(|i| i.as_array_of_tables_mut()) {
        for tbl in arr.iter_mut() {
            for key in ["right", "ref"] {
                if let Some(item) = tbl.get_mut(key) {
                    if let Some(next) = item.as_str().and_then(&mut *f) {
                        replace_toml_str_preserving_decor(item, &next);
                        changed = true;
                    }
                }
            }
        }
    } else if let Some(arr) = doc.get_mut("more").and_then(|i| i.as_array_mut()) {
        for v in arr.iter_mut() {
            if let Some(tbl) = v.as_inline_table_mut() {
                for key in ["right", "ref"] {
                    if let Some(val) = tbl.get_mut(key) {
                        if let Some(next) = val.as_str().and_then(&mut *f) {
                            let mut new_v = Value::from(next.as_str());
                            *new_v.decor_mut() = val.decor().clone();
                            *val = new_v;
                            changed = true;
                        }
                    }
                }
            }
        }
    }
    for key in ["inputs", "after"] {
        if doc.get(key).is_some_and(|i| i.is_array()) {
            let refs = string_list(doc, key);
            let renamed: Vec<String> = refs.iter().map(|r| f(r).unwrap_or_else(|| r.clone())).collect();
            if renamed != refs {
                set_string_list(doc, key, &renamed);
                changed = true;
            }
        }
    }
    changed |= rewrite_table(doc, "inputs", f);
    changed |= rewrite_table(doc, "more_sheets", f);
    if let Some(to) = doc.get_mut("on_parse_error").and_then(|t| t.as_table_like_mut()).and_then(|t| t.get_mut("route_to")) {
        if let Some(next) = to.as_str().and_then(&mut *f) {
            replace_toml_str_preserving_decor(to, &next);
            changed = true;
        }
    }
    changed
}

/// Whether this is the name of a sheet after the first one.
fn further_sheet(doc: &toml_edit::DocumentMut, name: &str) -> bool {
    doc.get("more_sheets").and_then(|i| i.as_table_like()).is_some_and(|t| t.contains_key(name))
}

/// The same for the values of a table.
pub fn rewrite_table(doc: &mut toml_edit::DocumentMut, key: &str, f: &mut dyn FnMut(&str) -> Option<String>) -> bool {
    let mut changed = false;
    if let Some(t) = doc.get_mut(key).and_then(|i| i.as_table_like_mut()) {
        for (_, item) in t.iter_mut() {
            if let Some(next) = item.as_str().and_then(&mut *f) {
                replace_toml_str_preserving_decor(item, &next);
                changed = true;
            }
        }
    }
    changed
}

/// Put `new` in the place of `old` and keep the remarks of whatever is in both.
fn replace_item(old: &mut Item, mut new: Item) {
    let keys = |t: &dyn toml_edit::TableLike| t.iter().map(|(k, _)| k.to_string()).collect::<Vec<_>>();
    if let (Some(was), Some(now)) = (old.as_table_like_mut(), new.as_table_like_mut()) {
        let wanted = keys(now);
        let kept: Vec<String> = keys(was).into_iter().filter(|k| wanted.contains(k)).collect();
        // In another order, or with something new in between, the table is written anew.
        if wanted.starts_with(&kept) {
            for gone in keys(was).iter().filter(|k| !wanted.contains(k)) {
                was.remove(gone);
            }
            for k in &wanted {
                let item = now.remove(k).expect("its own key");
                match was.get_mut(k) {
                    Some(o) => replace_item(o, item),
                    None => {
                        was.insert(k, item);
                    }
                }
            }
            if let Some(t) = old.as_inline_table_mut() {
                t.fmt();
            }
            return;
        }
        for k in &kept {
            if let (Some(o), Some(n)) = (was.get(k), now.get_mut(k)) {
                let mut o = o.clone();
                replace_item(&mut o, std::mem::take(n));
                *n = o;
            }
        }
    }
    if let (Some(list), Some(now)) = (old.as_array_of_tables_mut(), new.as_array_of_tables()) {
        let all: Vec<toml_edit::Table> = now.iter().cloned().collect();
        while list.len() > all.len() {
            list.remove(list.len() - 1);
        }
        for (i, t) in all.into_iter().enumerate() {
            match list.get_mut(i) {
                Some(o) => {
                    let mut item = Item::Table(std::mem::take(o));
                    replace_item(&mut item, Item::Table(t));
                    *o = item.into_table().unwrap_or_default();
                }
                None => list.push(t),
            }
        }
        return;
    }
    // The same value may be written in another way, such as 'text' or over several lines.
    let text = |i: &Item| i.as_value().map(|v| v.clone().decorated("", "").to_string());
    if old.as_str().is_some_and(|o| new.as_str() == Some(o)) || (text(old).is_some() && text(old) == text(&new)) {
        return;
    }
    if let (Some(n), Some(o)) = (new.as_value_mut(), old.as_value()) {
        *n.decor_mut() = o.decor().clone();
    }
    *old = new;
}

fn replace_toml_str_preserving_decor(item: &mut Item, new_val: &str) {
    let mut v = Value::from(new_val);
    if let Some(old_v) = item.as_value() {
        *v.decor_mut() = old_v.decor().clone();
    }
    *item = Item::Value(v);
}

impl PipeDocument {
    /// Surgically replace a string key inside the specified `stage` block while preserving
    /// all surrounding Markdown prose, inline TOML `# comments`, spacing, and key ordering.
    pub fn patch_node_str(
        &self,
        node_id: &str,
        key: &str,
        new_val: &str,
    ) -> Result<String, PipeMdError> {
        if new_val.contains("~~~~") {
            return Err(PipeMdError::ForbiddenFenceInValue {
                node_id: node_id.to_string(),
                key: key.to_string(),
            });
        }

        let block = self
            .find_node(node_id)
            .ok_or_else(|| PipeMdError::NodeNotFound {
                node_id: node_id.to_string(),
            })?;

        let mut doc = block.doc.clone();
        let mut new_v = Value::from(new_val);
        if let Some(old_v) = doc.get(key).and_then(|i| i.as_value()) {
            *new_v.decor_mut() = old_v.decor().clone();
        }
        doc[key] = Item::Value(new_v);
        let mut rendered = doc.to_string();
        if !rendered.ends_with('\n') && block.raw_toml.ends_with('\n') {
            rendered.push('\n');
        }

        let mut out = String::with_capacity(self.raw.len() + rendered.len());
        out.push_str(&self.raw[..block.body_span.start]);
        out.push_str(&rendered);
        out.push_str(&self.raw[block.body_span.end..]);
        Ok(out)
    }

    /// Surgically replace a string array key inside the specified `stage` block
    /// (for example `pools = ["POOL_PLATINUM", ...]`) while preserving comments and spacing.
    pub fn patch_node_string_array(
        &self,
        node_id: &str,
        field: &str,
        values: &[String],
    ) -> Result<String, PipeMdError> {
        for v in values {
            if v.contains("~~~~") {
                return Err(PipeMdError::ForbiddenFenceInValue {
                    node_id: node_id.to_string(),
                    key: field.to_string(),
                });
            }
        }

        let block = self
            .find_node(node_id)
            .ok_or_else(|| PipeMdError::NodeNotFound {
                node_id: node_id.to_string(),
            })?;

        let mut doc = block.doc.clone();
        let mut arr = toml_edit::Array::new();
        for v in values {
            arr.push(v.as_str());
        }
        let mut new_v = Value::Array(arr);
        if let Some(old_v) = doc.get(field).and_then(|i| i.as_value()) {
            *new_v.decor_mut() = old_v.decor().clone();
        }
        doc[field] = Item::Value(new_v);
        let mut rendered = doc.to_string();
        if !rendered.ends_with('\n') && block.raw_toml.ends_with('\n') {
            rendered.push('\n');
        }

        let mut out = String::with_capacity(self.raw.len() + rendered.len());
        out.push_str(&self.raw[..block.body_span.start]);
        out.push_str(&rendered);
        out.push_str(&self.raw[block.body_span.end..]);
        Ok(out)
    }

    /// Surgically replace the `sql` key of a stage using TOML multiline literal formatting (`'''...'''`)
    /// so SQL remains human-readable in Markdown Preview and Git diffs.
    pub fn patch_node_sql(&self, node_id: &str, new_sql: &str) -> Result<String, PipeMdError> {
        if new_sql.contains("~~~~") {
            return Err(PipeMdError::ForbiddenFenceInValue {
                node_id: node_id.to_string(),
                key: "sql".to_string(),
            });
        }

        let block = self
            .find_node(node_id)
            .ok_or_else(|| PipeMdError::NodeNotFound {
                node_id: node_id.to_string(),
            })?;

        let mut doc = block.doc.clone();
        let trimmed = new_sql.trim_end_matches('\n');
        let formatted_toml = if !trimmed.contains("'''") {
            format!("'''\n{trimmed}\n'''")
        } else {
            let escaped = trimmed.replace('\\', "\\\\").replace("\"\"\"", "\\\"\\\"\\\"");
            format!("\"\"\"\n{escaped}\n\"\"\"")
        };
        let snippet = format!("sql = {formatted_toml}\n");
        let parsed_item = snippet
            .parse::<toml_edit::DocumentMut>()
            .map_err(|e| PipeMdError::TomlParse {
                line: block.span.start_line,
                block: format!("node:{node_id}"),
                source: e,
            })?;
        let mut new_v = parsed_item["sql"].as_value().unwrap().clone();
        if let Some(old_v) = doc.get("sql").and_then(|i| i.as_value()) {
            *new_v.decor_mut() = old_v.decor().clone();
        }
        doc["sql"] = Item::Value(new_v);

        let mut rendered = doc.to_string();
        if !rendered.ends_with('\n') && block.raw_toml.ends_with('\n') {
            rendered.push('\n');
        }

        let mut out = String::with_capacity(self.raw.len() + rendered.len());
        out.push_str(&self.raw[..block.body_span.start]);
        out.push_str(&rendered);
        out.push_str(&self.raw[block.body_span.end..]);
        Ok(out)
    }

    /// Set or remove (`None`) several settings of a node at once.
    pub fn patch_node_settings(
        &self,
        node_id: &str,
        settings: Vec<(String, Option<Item>)>,
    ) -> Result<String, PipeMdError> {
        let block = self
            .find_node(node_id)
            .ok_or_else(|| PipeMdError::NodeNotFound { node_id: node_id.to_string() })?;
        self.with_settings(block, node_id, settings)
    }

    /// The same for the `pipeline` block at the top of the file.
    pub fn patch_pipeline_settings(&self, settings: Vec<(String, Option<Item>)>) -> Result<String, PipeMdError> {
        self.patch_block_settings(BlockKind::Pipeline, settings)
    }

    /// The same for the first block of a kind.
    pub fn patch_block_settings(&self, kind: BlockKind, settings: Vec<(String, Option<Item>)>) -> Result<String, PipeMdError> {
        let name = format!("{kind:?}").to_lowercase();
        let block = self.blocks_of_kind(kind).next().ok_or_else(|| PipeMdError::NodeNotFound { node_id: name.clone() })?;
        self.with_settings(block, &name, settings)
    }

    fn with_settings(&self, block: &crate::parser::TomlBlock, node_id: &str, settings: Vec<(String, Option<Item>)>) -> Result<String, PipeMdError> {
        let mut doc = block.doc.clone();
        for (key, item) in settings {
            let Some(item) = item else {
                doc.remove(&key);
                continue;
            };
            if item.to_string().contains("~~~~") {
                return Err(PipeMdError::ForbiddenFenceInValue { node_id: node_id.to_string(), key });
            }
            match doc.get_mut(&key) {
                Some(old) => replace_item(old, item),
                None => doc[&key] = item,
            }
        }
        let mut rendered = doc.to_string();
        if !rendered.ends_with('\n') && block.raw_toml.ends_with('\n') {
            rendered.push('\n');
        }
        let mut out = self.raw.clone();
        out.replace_range(block.body_span.start..block.body_span.end, &rendered);
        Ok(out)
    }

    /// Give every output of a `transform.map` a mapping table, and take away the tables of outputs
    /// that are gone. A new table starts with the rows of the first one, or with one row.
    pub fn sync_mappings(&self, node_id: &str) -> Result<String, PipeMdError> {
        let block = self.find_node(node_id).ok_or_else(|| PipeMdError::NodeNotFound { node_id: node_id.to_string() })?;
        let outputs = block.doc.get("outputs").and_then(|i| i.as_table_like());
        let names: Vec<(String, bool)> = outputs
            .into_iter()
            .flat_map(|t| t.iter().map(|(k, v)| (k.to_string(), v.as_table_like().is_some_and(|o| o.contains_key("mapping")))).collect::<Vec<_>>())
            .collect();
        let prefix = format!("{node_id}.");
        let own: Vec<_> = self.tables.iter().filter(|t| t.kind == TableAnchorKind::Mapping && t.key.starts_with(&prefix)).collect();
        let first = own.first().map(|t| self.raw[t.span.start..t.span.end].trim_end().to_string());
        let rows = first.unwrap_or_else(|| "| target | type | expr | note |\n| :--- | :--- | :--- | :--- |".to_string());
        let mut out = self.raw.clone();
        let end = own.last().map_or(block.span.end, |t| t.span.end.max(block.span.end));
        let mut new = String::new();
        for (name, inside) in &names {
            let key = format!("{prefix}{name}");
            if !inside && !own.iter().any(|t| t.key == key) {
                new.push_str(&format!("\n\n#### Mapping: `{key}`\n\n{rows}"));
            }
        }
        if !new.is_empty() {
            let at = self.raw[..end].trim_end().len();
            out.insert_str(at, &new);
        }
        for t in own.iter().rev().filter(|t| !names.iter().any(|(n, _)| t.key == format!("{prefix}{n}"))) {
            let start = self.raw[..t.span.start].rfind("#### ").unwrap_or(t.span.start);
            let end = t.span.end + self.raw[t.span.end..].len() - self.raw[t.span.end..].trim_start_matches('\n').len();
            out.replace_range(start..end, "");
        }
        parse_pipe_md(&out)?;
        Ok(out)
    }

    /// Set what the file gives back when it is used as a subflow: names, and `node` or
    /// `node.output`. The form that is there, and remarks on what stays, are kept.
    pub fn patch_outputs(&self, outputs: &[(String, String)]) -> Result<String, PipeMdError> {
        let block = self
            .blocks_of_kind(BlockKind::Pipeline)
            .next()
            .ok_or_else(|| PipeMdError::NodeNotFound { node_id: "pipeline".to_string() })?;
        let mut doc = block.doc.clone();
        if outputs.is_empty() {
            doc.remove("outputs");
        } else {
            if doc.get("outputs").and_then(|i| i.as_table_like()).is_none() {
                doc["outputs"] = Item::Value(Value::InlineTable(toml_edit::InlineTable::new()));
            }
            let item = &mut doc["outputs"];
            let table = item.as_table_like_mut().expect("made above");
            let names: Vec<String> = table.iter().map(|(k, _)| k.to_string()).collect();
            for gone in names.iter().filter(|n| !outputs.iter().any(|(o, _)| o == *n)) {
                table.remove(gone);
            }
            for (name, from) in outputs {
                match table.get_mut(name) {
                    Some(old) if old.as_str() == Some(from) => {}
                    Some(old) => replace_toml_str_preserving_decor(old, from),
                    None => {
                        table.insert(name, toml_edit::value(from.as_str()));
                    }
                }
            }
            if let Some(t) = item.as_inline_table_mut() {
                t.fmt();
            }
        }
        let mut rendered = doc.to_string();
        if !rendered.ends_with('\n') && block.raw_toml.ends_with('\n') {
            rendered.push('\n');
        }
        let mut out = self.raw.clone();
        out.replace_range(block.body_span.start..block.body_span.end, &rendered);
        parse_pipe_md(&out)?;
        Ok(out)
    }

    /// Surgically update an upstream input edge on a stage:
    /// - `transform.sql` and `subflow`: updates `[inputs].<alias>` (default `"main"`)
    /// - stages with named inputs (see [`named_inputs`]): updates the one called `alias`, otherwise
    ///   the first empty one
    /// - `transform.union`: adds to the `inputs` list
    /// - all other stages: updates `input`
    pub fn patch_node_input(
        &self,
        node_id: &str,
        input_ref: &str,
        alias: Option<&str>,
    ) -> Result<String, PipeMdError> {
        if input_ref.contains("~~~~") {
            return Err(PipeMdError::ForbiddenFenceInValue {
                node_id: node_id.to_string(),
                key: "input".to_string(),
            });
        }

        let block = self
            .find_node(node_id)
            .ok_or_else(|| PipeMdError::NodeNotFound {
                node_id: node_id.to_string(),
            })?;

        let mut doc = block.doc.clone();
        let st_type = doc
            .get("type")
            .and_then(|i| i.as_str())
            .unwrap_or("")
            .to_string();

        match st_type.as_str() {
            "transform.sql" | "subflow" => {
                if doc.get("inputs").and_then(|i| i.as_table()).is_none() {
                    doc["inputs"] = Item::Table(Table::new());
                }
                let tbl = doc["inputs"].as_table_mut().unwrap();
                let key = match alias {
                    Some(k) => k.to_string(),
                    None => {
                        // Never duplicate an already connected input reference.
                        if let Some((existing_k, _)) =
                            tbl.iter().find(|(_, v)| v.as_str() == Some(input_ref))
                        {
                            existing_k.to_string()
                        } else if tbl
                            .get("main")
                            .and_then(|v| v.as_str())
                            .map(|s| s.is_empty())
                            .unwrap_or(true)
                        {
                            "main".to_string()
                        } else {
                            let base = input_ref.replace('.', "_");
                            if !tbl.contains_key(&base) && !base.is_empty() {
                                base
                            } else {
                                let mut n = 2usize;
                                loop {
                                    let cand = format!("in_{n}");
                                    if !tbl.contains_key(&cand) {
                                        break cand;
                                    }
                                    n += 1;
                                }
                            }
                        }
                    }
                };
                let mut new_v = Value::from(input_ref);
                if let Some(old_v) = tbl.get(&key).and_then(|i| i.as_value()) {
                    *new_v.decor_mut() = old_v.decor().clone();
                }
                tbl[&key] = Item::Value(new_v);
            }
            "transform.union" => {
                let mut refs = string_list(&doc, "inputs");
                if !refs.iter().any(|r| r == input_ref) {
                    refs.push(input_ref.to_string());
                }
                set_string_list(&mut doc, "inputs", &refs);
            }
            "exec.db" | "source.db" => {
                let mut refs = string_list(&doc, "after");
                if !refs.iter().any(|r| r == input_ref) {
                    refs.push(input_ref.to_string());
                }
                set_string_list(&mut doc, "after", &refs);
            }
            ty if !named_inputs(ty, &doc).is_empty() => {
                if let Some(item) = doc.get_mut("more") {
                    *item = std::mem::take(item)
                        .into_array_of_tables()
                        .map_or_else(|i| i, Item::ArrayOfTables);
                }
                let names = named_inputs(ty, &doc);
                let empty = |k: &String| named_input(&doc, k).map_or(true, |s| s.is_empty());
                let target = match alias {
                    Some(a) if names.iter().any(|n| n == a) => Some(a.to_string()),
                    Some(a) if more_index(ty, a) == Some(more_len(&doc)) => Some(a.to_string()),
                    Some(_) => Some(names[0].clone()),
                    None => names.iter().find(|n| empty(n)).cloned(),
                };
                match target {
                    Some(a) if more_index(ty, &a).is_some() => {
                        let idx = more_index(ty, &a).unwrap();
                        let key = more_key(ty).unwrap();
                        if doc.get("more").and_then(|i| i.as_array_of_tables()).is_none() {
                            doc["more"] = Item::ArrayOfTables(ArrayOfTables::new());
                        }
                        let arr = doc["more"].as_array_of_tables_mut().unwrap();
                        if let Some(tbl) = arr.get_mut(idx) {
                            let mut new_v = Value::from(input_ref);
                            if let Some(old_v) = tbl.get(key).and_then(|i| i.as_value()) {
                                *new_v.decor_mut() = old_v.decor().clone();
                            }
                            tbl[key] = Item::Value(new_v);
                        } else {
                            let mut tbl = Table::new();
                            tbl[key] = Item::Value(Value::from(input_ref));
                            arr.push(tbl);
                        }
                    }
                    Some(key) => {
                        let mut new_v = Value::from(input_ref);
                        if let Some(old_v) = doc.get(key.as_str()).and_then(|i| i.as_value()) {
                            *new_v.decor_mut() = old_v.decor().clone();
                        }
                        doc[key.as_str()] = Item::Value(new_v);
                    }
                    None => {
                        if let Some(key) = more_key(ty) {
                            if doc.get("more").and_then(|i| i.as_array_of_tables()).is_none() {
                                doc["more"] = Item::ArrayOfTables(ArrayOfTables::new());
                            }
                            let mut tbl = Table::new();
                            tbl[key] = Item::Value(Value::from(input_ref));
                            doc["more"].as_array_of_tables_mut().unwrap().push(tbl);
                        } else {
                            let key = &names[0];
                            let mut new_v = Value::from(input_ref);
                            if let Some(old_v) = doc.get(key.as_str()).and_then(|i| i.as_value()) {
                                *new_v.decor_mut() = old_v.decor().clone();
                            }
                            doc[key.as_str()] = Item::Value(new_v);
                        }
                    }
                }
            }
            "sink.file" if alias.is_some_and(|a| further_sheet(&doc, a)) => {
                doc["more_sheets"][alias.expect("just asked")] = toml_edit::value(input_ref);
            }
            _ => {
                let mut new_v = Value::from(input_ref);
                if let Some(old_v) = doc.get("input").and_then(|i| i.as_value()) {
                    *new_v.decor_mut() = old_v.decor().clone();
                }
                doc["input"] = Item::Value(new_v);
            }
        }

        let mut rendered = doc.to_string();
        if !rendered.ends_with('\n') && block.raw_toml.ends_with('\n') {
            rendered.push('\n');
        }

        let mut out = String::with_capacity(self.raw.len() + rendered.len());
        out.push_str(&self.raw[..block.body_span.start]);
        out.push_str(&rendered);
        out.push_str(&self.raw[block.body_span.end..]);
        Ok(out)
    }

    /// Surgically disconnect a named upstream input edge from a stage.
    /// - `transform.sql` and `subflow`: removes `alias` from `[inputs]`
    /// - stages with named inputs: clears the one called `alias`
    /// - `transform.union`: takes the reference `alias` off the `inputs` list
    /// - other stages: clears `input`
    pub fn remove_node_input(
        &self,
        node_id: &str,
        alias: &str,
    ) -> Result<String, PipeMdError> {
        let block = self
            .find_node(node_id)
            .ok_or_else(|| PipeMdError::NodeNotFound {
                node_id: node_id.to_string(),
            })?;

        let mut doc = block.doc.clone();
        let st_type = doc
            .get("type")
            .and_then(|i| i.as_str())
            .unwrap_or("")
            .to_string();

        match st_type.as_str() {
            "transform.sql" | "subflow" => {
                if let Some(tbl) = doc.get_mut("inputs").and_then(|i| i.as_table_mut()) {
                    tbl.remove(alias);
                }
            }
            "transform.union" => {
                let refs: Vec<String> =
                    string_list(&doc, "inputs").into_iter().filter(|r| r != alias).collect();
                set_string_list(&mut doc, "inputs", &refs);
            }
            "exec.db" | "source.db" => {
                let refs: Vec<String> = string_list(&doc, "after").into_iter().filter(|r| r != alias).collect();
                set_string_list(&mut doc, "after", &refs);
            }
            ty if !named_inputs(ty, &doc).is_empty() => {
                if let Some(idx) = more_index(ty, alias) {
                    if let Some(item) = doc.get_mut("more") {
                        *item = std::mem::take(item)
                            .into_array_of_tables()
                            .map_or_else(|i| i, Item::ArrayOfTables);
                    }
                    let empty = if let Some(arr) = doc.get_mut("more").and_then(|i| i.as_array_of_tables_mut()) {
                        if idx < arr.len() {
                            arr.remove(idx);
                        }
                        arr.is_empty()
                    } else {
                        false
                    };
                    if empty {
                        doc.remove("more");
                    }
                } else {
                    let names = named_inputs(ty, &doc);
                    let key = names
                        .iter()
                        .find(|n| n.as_str() == alias)
                        .unwrap_or(&names[0]);
                    doc[key.as_str()] = Item::Value(Value::from(""));
                }
            }
            // Without its rows there is no such sheet.
            "sink.file" if further_sheet(&doc, alias) => {
                let left = doc.get_mut("more_sheets").and_then(|i| i.as_table_like_mut()).map(|t| {
                    t.remove(alias);
                    t.len()
                });
                if left == Some(0) {
                    doc.remove("more_sheets");
                }
            }
            _ => {
                doc["input"] = Item::Value(Value::from(""));
            }
        }

        let mut rendered = doc.to_string();
        if !rendered.ends_with('\n') && block.raw_toml.ends_with('\n') {
            rendered.push('\n');
        }

        let mut out = String::with_capacity(self.raw.len() + rendered.len());
        out.push_str(&self.raw[..block.body_span.start]);
        out.push_str(&rendered);
        out.push_str(&self.raw[block.body_span.end..]);
        Ok(out)
    }

    /// Insert a new stage Markdown section cleanly right before `## 4.` (tests section)
    /// when present, otherwise append to the end of the document. Validates with `parse_pipe_md`.
    pub fn append_node_block(&self, section_markdown: &str) -> Result<String, PipeMdError> {
        let insertion = format!("\n{}\n", section_markdown.trim_matches('\n'));
        let out = if let Some(pos) = self.raw.find("\n## 4.") {
            let prefix = self.raw[..pos].trim_end();
            let sep = if prefix.ends_with("---") {
                "\n"
            } else {
                "\n\n---\n"
            };
            let mut s = String::with_capacity(self.raw.len() + insertion.len() + 8);
            s.push_str(prefix);
            s.push_str(sep);
            s.push_str(&insertion);
            s.push_str(&self.raw[pos..]);
            s
        } else {
            let prefix = self.raw.trim_end();
            let sep = if prefix.ends_with("---") {
                "\n"
            } else {
                "\n\n---\n"
            };
            let mut s = String::with_capacity(self.raw.len() + insertion.len() + 8);
            s.push_str(prefix);
            s.push_str(sep);
            s.push_str(&insertion);
            s
        };
        // Validate round-trip parsing (catches any forbidden `~~~~` or broken TOML).
        parse_pipe_md(&out)?;
        Ok(out)
    }

    /// What a file says about a node: its block and the tables that belong to it.
    pub fn node_text(&self, node_id: &str) -> Option<&str> {
        let block = self.find_node(node_id)?;
        Some(&self.raw[block.span.start..self.end_of(block, node_id)])
    }

    fn end_of(&self, block: &crate::TomlBlock, node_id: &str) -> usize {
        let mut end = block.span.end;
        // Include any anchored `#### Mapping: `<node_id>.*`` or `#### Transitions: `<node_id>`` tables.
        let map_prefix = format!("{node_id}.");
        for tbl in &self.tables {
            let belongs = (tbl.kind == TableAnchorKind::Mapping && tbl.key.starts_with(&map_prefix))
                || (tbl.kind == TableAnchorKind::Transitions && tbl.key == node_id);
            if belongs && tbl.span.start >= end {
                let gap = &self.raw[end..tbl.span.start];
                // Only absorb if no other TOML block or major section heading lies in between.
                if !gap.contains("~~~~toml") && !gap.contains("\n## ") && !gap.contains("\n### ") {
                    end = tbl.span.end;
                }
            }
        }
        end
    }

    /// Surgically remove a stage block along with its immediately preceding heading/callout
    /// and any immediately following `#### Mapping: \`<node_id>.*\`` tables.
    pub fn delete_node_block(&self, node_id: &str) -> Result<String, PipeMdError> {
        let block = self
            .find_node(node_id)
            .ok_or_else(|| PipeMdError::NodeNotFound {
                node_id: node_id.to_string(),
            })?;

        let mut start = block.span.start;
        // Walk backwards over blank lines, `> **上游...**` callouts, and `### ...` heading.
        let mut saw_heading = false;
        while start > 0 {
            let prefix = &self.raw[..start];
            let prev_nl = prefix.trim_end_matches('\n').rfind('\n').map(|i| i + 1).unwrap_or(0);
            let line = self.raw[prev_nl..start].trim();
            if line.is_empty() {
                start = prev_nl;
                continue;
            }
            if !saw_heading && line.starts_with("> ") {
                start = prev_nl;
                continue;
            }
            if !saw_heading && line.starts_with("### ") {
                start = prev_nl;
                saw_heading = true;
                continue;
            }
            if line == "---" && saw_heading {
                start = prev_nl;
                break;
            }
            break;
        }

        let end = self.end_of(block, node_id);

        let mut combined = String::with_capacity(self.raw.len());
        combined.push_str(self.raw[..start].trim_end_matches('\n'));
        let tail = self.raw[end..].trim_start_matches('\n');
        if !tail.is_empty() {
            combined.push_str("\n\n");
            combined.push_str(tail);
        }
        if !combined.ends_with('\n') {
            combined.push('\n');
        }

        parse_pipe_md(&combined)?;
        Ok(combined)
    }

    /// Losslessly rename a stage across TOML blocks, downstream references, test targets,
    /// Markdown section headings, callouts, and `#### Mapping:` / `#### Transitions:` anchors.
    pub fn rename_node(&self, old_id: &str, new_id: &str) -> Result<String, PipeMdError> {
        let new_id = new_id.trim();
        if new_id.is_empty() || !new_id.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(PipeMdError::InvalidNodeId {
                node_id: new_id.to_string(),
            });
        }
        if self.find_node(old_id).is_none() {
            return Err(PipeMdError::NodeNotFound {
                node_id: old_id.to_string(),
            });
        }
        if old_id == new_id {
            return Ok(self.raw.clone());
        }
        if self.find_node(new_id).is_some() {
            return Err(PipeMdError::DuplicateNode {
                node_id: new_id.to_string(),
            });
        }

        let mut replacements: Vec<(usize, usize, String)> = Vec::new();
        for block in &self.blocks {
            let mut doc = block.doc.clone();
            let mut changed = false;

            match block.kind {
                BlockKind::Node => {
                    if doc.get("id").and_then(|i| i.as_str()) == Some(old_id) {
                        replace_toml_str_preserving_decor(&mut doc["id"], new_id);
                        changed = true;
                    }
                    changed |= rewrite_refs(&mut doc, &mut |r| rewrite_stage_ref(r, old_id, new_id));
                }
                BlockKind::Pipeline => {
                    changed = rewrite_table(&mut doc, "outputs", &mut |r| rewrite_stage_ref(r, old_id, new_id));
                }
                BlockKind::Test => {
                    if let Some(cur) = doc.get("target").and_then(|i| i.as_str()) {
                        if let Some(next) = rewrite_stage_ref(cur, old_id, new_id) {
                            replace_toml_str_preserving_decor(&mut doc["target"], &next);
                            changed = true;
                        }
                    }
                    if let Some(cur) = doc.get("assert").and_then(|i| i.as_str()) {
                        let next = rename_in_assertion(cur, old_id, new_id);
                        if next != cur {
                            replace_toml_str_preserving_decor(&mut doc["assert"], &next);
                            changed = true;
                        }
                    }
                }
                _ => {}
            }

            if changed {
                let mut rendered = doc.to_string();
                if !rendered.ends_with('\n') && block.raw_toml.ends_with('\n') {
                    rendered.push('\n');
                }
                replacements.push((block.body_span.start, block.body_span.end, rendered));
            }
        }

        let mut out = self.raw.clone();
        replacements.sort_by(|a, b| b.0.cmp(&a.0));
        for (start, end, rendered) in replacements {
            out.replace_range(start..end, &rendered);
        }

        // Update Markdown anchor headings and stage headings/callouts outside code fences.
        let old_exact = format!("`{old_id}`");
        let new_exact = format!("`{new_id}`");
        let old_port = format!("`{old_id}.");
        let new_port = format!("`{new_id}.");

        let mut rebuilt = String::with_capacity(out.len());
        let mut in_fence = false;
        let mut fence_prefix: &'static str = "";
        for line in out.split_inclusive('\n') {
            let trimmed = line.trim_start();
            if !in_fence {
                if trimmed.starts_with("~~~~") {
                    in_fence = true;
                    fence_prefix = "~~~~";
                    rebuilt.push_str(line);
                    continue;
                }
                if trimmed.starts_with("```") {
                    in_fence = true;
                    fence_prefix = "```";
                    rebuilt.push_str(line);
                    continue;
                }
                let is_target_md = line.starts_with("#### Mapping:")
                    || line.starts_with("#### Transitions:")
                    || line.starts_with("### ")
                    || line.starts_with("> ");
                if is_target_md {
                    let updated = line
                        .replace(&old_exact, &new_exact)
                        .replace(&old_port, &new_port);
                    rebuilt.push_str(&updated);
                } else {
                    rebuilt.push_str(line);
                }
            } else {
                if trimmed.starts_with(fence_prefix) {
                    in_fence = false;
                    fence_prefix = "";
                }
                rebuilt.push_str(line);
            }
        }

        parse_pipe_md(&rebuilt)?;
        Ok(rebuilt)
    }

    /// Surgically replace an anchored native GFM Markdown table while preserving all
    /// surrounding headings, prose, and TOML blocks untouched.
    pub fn patch_table(
        &self,
        kind: TableAnchorKind,
        key: &str,
        new_table_md: &str,
    ) -> Result<String, PipeMdError> {
        let anchored = self
            .find_table(kind, key)
            .ok_or_else(|| PipeMdError::TableNotFound {
                kind: kind.as_str().to_string(),
                key: key.to_string(),
            })?;

        let orig = &self.raw[anchored.span.start..anchored.span.end];
        let mut rendered = new_table_md.to_string();
        if orig.ends_with('\n') && !rendered.ends_with('\n') {
            rendered.push('\n');
        }

        let mut out = String::with_capacity(self.raw.len() + rendered.len());
        out.push_str(&self.raw[..anchored.span.start]);
        out.push_str(&rendered);
        out.push_str(&self.raw[anchored.span.end..]);
        Ok(out)
    }
}

/// The assertion of a contract with `old.COUNT()` as `new.COUNT()`. Columns, which have no dot after
/// them, and ports, which have one before them, keep their names.
fn rename_in_assertion(text: &str, old: &str, new: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut last = 0;
    for (at, _) in text.match_indices(old) {
        let before = text[..at].chars().next_back();
        let starts = !before.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.');
        if at >= last && starts && text[at + old.len()..].starts_with('.') {
            out.push_str(&text[last..at]);
            out.push_str(new);
            last = at + old.len();
        }
    }
    out.push_str(&text[last..]);
    out
}
