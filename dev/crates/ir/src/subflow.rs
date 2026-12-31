//! `type = "subflow"`: a node that stands for another `.pipe.md`. That file says in its
//! `~~~~toml pipeline` block what goes in and what comes out:
//!
//! ```toml
//! inputs = ["raw"]
//! outputs = { valid = "tr_map.valid", bad = "tr_map.reject" }
//! ```
//!
//! Instead of `inputs`, a table `[input.raw]` for each input also says which columns it needs. A
//! service can only call files that do.
//!
//! Before compiling, its nodes take the place of the node, with the node's id and `__` in front, so
//! everything after the compiler sees one ordinary pipeline.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::sync::OnceLock;

use pipemd::{parse_pipe_md, rewrite_refs, BlockKind, PipeDocument};
use regex::{Captures, Regex};
use toml_edit::{DocumentMut, Item, TableLike, Value};

use crate::compiler::{invalid, parse_frontmatter, FlowInput, Frontmatter, InputCheck};
use crate::dataset::day_param;
use crate::defaults::ProjectDefaults;
use crate::params::ParamDef;
use crate::unfinished::Todo;
use crate::IrError;

/// What a `subflow` node says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubflowCall {
    /// The file, from the project's directory.
    pub pipe: String,
    /// Name inside, and what goes there.
    pub inputs: Vec<(String, String)>,
    pub params: Vec<(String, String)>,
}

pub(crate) fn parse_call(doc: &DocumentMut, id: &str) -> Result<SubflowCall, IrError> {
    if let Some((k, _)) = doc.iter().find(|(k, _)| !["id", "type", "pipe", "inputs", "params"].contains(k)) {
        return Err(invalid(id, &format!("unknown setting '{k}'; this node has: pipe, inputs, params")));
    }
    let pipe = doc.get("pipe").and_then(Item::as_str).map(str::trim).filter(|p| !p.is_empty());
    let pipe = pipe.ok_or_else(|| invalid(id, "'pipe' is not filled in; it names the other .pipe.md file"))?;
    let up = pipe.split(['/', '\\']).any(|s| s == "..");
    if up || Path::new(pipe).is_absolute() || !pipe.ends_with(".pipe.md") {
        return Err(invalid(id, "'pipe' must be a .pipe.md file, as a path from the project's directory"));
    }
    Ok(SubflowCall { pipe: pipe.to_string(), inputs: pairs(doc, "inputs", id)?, params: pairs(doc, "params", id)? })
}

/// A table of names and single values.
pub(crate) fn pairs(doc: &DocumentMut, key: &str, id: &str) -> Result<Vec<(String, String)>, IrError> {
    let Some(item) = doc.get(key) else { return Ok(Vec::new()) };
    let table: &dyn TableLike = item.as_table_like().ok_or_else(|| invalid(id, &format!("'{key}' must be a table")))?;
    let text = |v: &Item| match v.as_value()? {
        Value::String(s) => Some(s.value().trim().to_string()),
        v @ (Value::Integer(_) | Value::Boolean(_) | Value::Float(_)) => Some(v.to_string().trim().to_string()),
        _ => None,
    };
    let one = |(k, v): (&str, &Item)| match text(v) {
        Some(v) => Ok((k.to_string(), v)),
        None => Err(invalid(id, &format!("'{key}.{k}' must be a single value"))),
    };
    table.iter().map(one).collect()
}

/// What a file offers to a `subflow` node: inputs, outputs and parameters.
pub struct Interface {
    pub inputs: Vec<FlowInput>,
    pub outputs: Vec<String>,
    pub params: Vec<ParamDef>,
}

/// For the settings form, which is there before everything is filled in.
pub fn interface(node: &DocumentMut, defaults: &ProjectDefaults) -> Result<Interface, IrError> {
    let raw = load(&parse_call(node, "subflow")?, defaults, "subflow")?;
    let fm = parse_frontmatter(&parse_pipe_md(&raw)?, defaults)?;
    Ok(Interface { inputs: fm.inputs, outputs: fm.outputs.into_iter().map(|(n, _)| n).collect(), params: fm.params })
}

/// Read the file a `subflow` node names.
pub(crate) fn load(call: &SubflowCall, defaults: &ProjectDefaults, id: &str) -> Result<String, IrError> {
    fs::read_to_string(defaults.root.join(&call.pipe)).map_err(|e| invalid(id, &format!("cannot read '{}': {e}", call.pipe)))
}

/// One file, with its place in the whole.
pub(crate) struct Scope {
    pub doc: PipeDocument,
    /// In front of the ids of its nodes. Empty for the pipeline itself.
    pub prefix: String,
    /// The parameter with its business date.
    pub day: Option<String>,
    /// The id in the file.
    pub id: String,
    /// The subflow node and its file, for messages.
    at: Option<(String, String)>,
    parent: usize,
    inputs: Vec<(String, String)>,
    declared: Vec<FlowInput>,
    outputs: Vec<(String, String)>,
    subs: HashMap<String, usize>,
}

/// A pipeline with the files it uses.
pub(crate) struct Expanded {
    pub scopes: Vec<Scope>,
    pub params: Vec<ParamDef>,
}

impl Expanded {
    /// With `skip_broken`, subflows that cannot be read are left out.
    pub fn new(doc: &PipeDocument, fm: &Frontmatter, defaults: &ProjectDefaults, skip_broken: bool) -> Result<Self, IrError> {
        let top = Scope {
            doc: doc.clone(),
            prefix: String::new(),
            day: day_param(fm),
            id: fm.id().to_string(),
            at: None,
            parent: 0,
            inputs: Vec::new(),
            declared: fm.inputs.clone(),
            outputs: fm.outputs.clone(),
            subs: HashMap::new(),
        };
        let mut out = Self { scopes: vec![top], params: fm.params.clone() };
        let names = fm.params.iter().map(|p| (p.name.clone(), p.name.clone())).collect();
        out.add_subflows(0, &names, &[], fm, defaults, skip_broken)?;
        Ok(out)
    }

    /// `names` gives the final name of each parameter of scope `at`.
    fn add_subflows(
        &mut self,
        at: usize,
        names: &HashMap<String, String>,
        chain: &[String],
        fm: &Frontmatter,
        defaults: &ProjectDefaults,
        skip_broken: bool,
    ) -> Result<(), IrError> {
        let calls: Vec<DocumentMut> = self.scopes[at]
            .doc
            .blocks_of_kind(BlockKind::Node)
            .filter(|b| b.doc.get("type").and_then(Item::as_str) == Some("subflow"))
            .map(|b| b.doc.clone())
            .collect();
        for call in calls {
            let before = (self.scopes.len(), self.params.len());
            match self.add_subflow(at, &call, names, chain, fm, defaults, skip_broken) {
                Err(_) if skip_broken => {
                    self.scopes.truncate(before.0);
                    self.params.truncate(before.1);
                    self.scopes[at].subs.retain(|_, s| *s < before.0);
                }
                done => done?,
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn add_subflow(
        &mut self,
        parent: usize,
        call: &DocumentMut,
        names: &HashMap<String, String>,
        chain: &[String],
        fm: &Frontmatter,
        defaults: &ProjectDefaults,
        skip_broken: bool,
    ) -> Result<(), IrError> {
        let short = call.get("id").and_then(Item::as_str).unwrap_or_default().to_string();
        let id = format!("{}{short}", self.scopes[parent].prefix);
        let settings = parse_call(call, &id)?;
        let file = settings.pipe.clone();
        let mut chain = chain.to_vec();
        if chain.contains(&file) {
            return Err(invalid(&id, &format!("'{file}' uses itself: {} > {file}", chain.join(" > "))));
        }
        chain.push(file.clone());
        let inside = |e: IrError| invalid(&id, &format!("{file}: {e}"));

        let raw = load(&settings, defaults, &id)?;
        let doc = parse_pipe_md(&raw).map_err(|e| inside(e.into()))?;
        let inner = parse_frontmatter(&doc, defaults).map_err(inside)?;
        let list = |names: Vec<&str>| if names.is_empty() { "none".to_string() } else { names.join(", ") };
        for name in inner.inputs.iter().map(|i| &i.name) {
            if doc.find_node(name).is_some() {
                return Err(invalid(&id, &format!("{file}: '{name}' is both an input and a node")));
            }
            if !settings.inputs.iter().any(|(n, r)| n == name && !r.is_empty()) {
                return Err(invalid(&id, &format!("input '{name}' of '{file}' is not connected; set it in [inputs]")));
            }
        }
        if let Some((name, _)) = settings.inputs.iter().find(|(n, _)| !inner.inputs.iter().any(|i| i.name == **n)) {
            let known = list(inner.inputs.iter().map(|i| i.name.as_str()).collect());
            return Err(invalid(&id, &format!("'{file}' has no input '{name}' (inputs: {known})")));
        }
        if let Some((name, _)) = settings.params.iter().find(|(n, _)| !inner.params.iter().any(|p| p.name == *n)) {
            let known = list(inner.params.iter().map(|p| p.name.as_str()).collect());
            return Err(invalid(&id, &format!("'{file}' has no parameter '{name}' (parameters: {known})")));
        }
        if let Some(set) = inner.param_sets.iter().find(|s| !fm.param_sets.contains(s)) {
            return Err(invalid(&id, &format!("'{file}' needs param_sets = [\"{set}\"] in this pipeline too")));
        }

        let own_id = inner.id().to_string();
        let day = day_param(&inner);
        // Its parameters: given here, taken from the pipeline by name, or its own default.
        let mut own_names = HashMap::new();
        let before = self.params.len();
        for p in inner.params {
            let given = settings.params.iter().find(|(n, _)| *n == p.name).map(|(_, v)| v.as_str());
            let passed_on = match given {
                Some(v) => whole_reference(v).map(String::from),
                None => names.get(&p.name).cloned(),
            };
            let name = if let Some(outer) = passed_on {
                let Some(from) = self.params.iter().find(|q| q.name == outer) else {
                    return Err(invalid(&id, &format!("params.{} = '${outer}', but this pipeline has no such parameter", p.name)));
                };
                if from.param_type != p.param_type {
                    return Err(invalid(&id, &format!("parameter '{}' has another type in '{file}' than '{outer}' here", p.name)));
                }
                outer
            } else {
                if let Some(v) = given.filter(|v| parameters().is_match(v)) {
                    return Err(invalid(&id, &format!("params.{} = \"{v}\" mixes text and parameters; give a plain value or only \"$name\"", p.name)));
                }
                if given.is_none() && p.required && p.is_open() {
                    return Err(invalid(&id, &format!("'{file}' needs parameter '{}'; set it in [params]", p.name)));
                }
                let name = format!("{id}__{}", p.name);
                let from = p.from.filter(|_| given.is_none());
                let default = given.map(String::from).or(p.default);
                self.params.push(ParamDef { name: name.clone(), param_type: p.param_type, required: p.required, default, from });
                name
            };
            own_names.insert(p.name, name);
        }

        for from in self.params[before..].iter_mut().filter_map(|p| p.from.as_mut()) {
            from.day = own_names.get(&from.day).cloned().unwrap_or_default();
            from.part = from.part.take().map(|t| rename_params(&t, &own_names));
        }
        let day = day.and_then(|d| own_names.get(&d).cloned());
        let mut doc = parse_pipe_md(&rename_params(&raw, &own_names)).map_err(|e| inside(e.into()))?;
        let prefix = format!("{id}__");
        for t in &mut doc.tables {
            t.key = format!("{prefix}{}", t.key);
        }
        for b in doc.blocks.iter_mut().filter(|b| b.kind == BlockKind::Node) {
            if b.doc.get("type").and_then(Item::as_str) == Some("transform.scd2") {
                let name = b.doc.get("biz_date_param").and_then(Item::as_str).unwrap_or("biz_date").to_string();
                if let Some(new) = own_names.get(&name).filter(|n| **n != name) {
                    b.doc["biz_date_param"] = toml_edit::value(new.as_str());
                }
            }
        }
        let at = self.scopes.len();
        self.scopes[parent].subs.insert(short, at);
        self.scopes.push(Scope {
            doc,
            prefix,
            day,
            id: own_id,
            at: Some((id.clone(), file.clone())),
            parent,
            inputs: settings.inputs,
            declared: inner.inputs,
            outputs: inner.outputs,
            subs: HashMap::new(),
        });
        self.add_subflows(at, &own_names, &chain, fm, defaults, skip_broken)?;
        self.check_outputs(at)
    }

    /// An output that names no node would only be noticed where it is read.
    pub fn check_outputs(&self, at: usize) -> Result<(), IrError> {
        let s = &self.scopes[at];
        for (name, inner) in &s.outputs {
            let root = inner.split('.').next().unwrap_or(inner);
            if !s.inputs.iter().any(|(n, _)| n == root) && s.doc.find_node(root).is_none() {
                return Err(self.wrong(at, &format!("output '{name}' is '{inner}', but there is no node '{root}'")));
            }
            self.resolve(at, inner)?;
        }
        Ok(())
    }

    /// What a reference in scope `at` means in the whole pipeline.
    pub fn resolve(&self, at: usize, reference: &str) -> Result<String, IrError> {
        self.follow(at, reference, &mut HashSet::new())
    }

    fn follow(&self, at: usize, reference: &str, seen: &mut HashSet<(usize, String)>) -> Result<String, IrError> {
        let scope = &self.scopes[at];
        let reference = reference.trim();
        if !seen.insert((at, reference.to_string())) {
            return Err(IrError::CycleDetected { stages: vec![format!("{}{reference}", scope.prefix)] });
        }
        let (root, port) = reference.split_once('.').map_or((reference, None), |(a, b)| (a, Some(b)));
        if let Some((_, given)) = scope.inputs.iter().find(|(n, _)| n == root) {
            if let Some(port) = port {
                return Err(self.wrong(at, &format!("'{root}' is an input and has no output '{port}'")));
            }
            return self.follow(scope.parent, given, seen);
        }
        let Some(&sub) = scope.subs.get(root) else {
            let plain = reference.is_empty();
            return Ok(if plain { String::new() } else { format!("{}{reference}", scope.prefix) });
        };
        let outputs = &self.scopes[sub].outputs;
        let output = match port {
            Some(p) => outputs.iter().find(|(n, _)| n == p),
            None if outputs.len() == 1 => outputs.first(),
            None => None,
        };
        let Some((_, inner)) = output else {
            let known: Vec<_> = outputs.iter().map(|(n, _)| format!("{root}.{n}")).collect();
            let m = if known.is_empty() {
                format!("subflow '{root}' has no outputs")
            } else {
                format!("'{reference}' is not an output of the subflow; choose one of: {}", known.join(", "))
            };
            return Err(self.wrong(at, &m));
        };
        self.follow(sub, inner, seen)
    }

    /// Which columns the subflows ask of what goes in.
    pub fn input_checks(&self) -> Result<Vec<InputCheck>, IrError> {
        let mut out = Vec::new();
        for s in &self.scopes {
            let Some((subflow, _)) = &s.at else { continue };
            for input in s.declared.iter().filter(|i| !i.columns.is_empty()) {
                let Some((_, given)) = s.inputs.iter().find(|(n, _)| *n == input.name) else { continue };
                let reference = self.resolve(s.parent, given)?;
                out.push(InputCheck { reference, subflow: subflow.clone(), input: input.clone() });
            }
        }
        out.sort_by(|a, b| (&a.subflow, &a.input.name).cmp(&(&b.subflow, &b.input.name)));
        Ok(out)
    }

    fn wrong(&self, at: usize, message: &str) -> IrError {
        match &self.scopes[at].at {
            Some((id, file)) => invalid(id, &format!("{file}: {message}")),
            None => invalid("pipeline", message),
        }
    }

    /// The nodes of a subflow, for whoever waits for all of it.
    fn nodes(&self, at: usize) -> Vec<String> {
        let s = &self.scopes[at];
        let ids = s.doc.blocks_of_kind(BlockKind::Node).filter_map(|b| b.id());
        ids.flat_map(|id| s.subs.get(id).map_or_else(|| vec![format!("{}{id}", s.prefix)], |sub| self.nodes(*sub))).collect()
    }

    /// The settings of a node of scope `at` as they are in the whole pipeline.
    pub fn node(&self, at: usize, doc: &DocumentMut) -> Result<DocumentMut, IrError> {
        let scope = &self.scopes[at];
        let mut doc = doc.clone();
        if scope.subs.is_empty() && scope.at.is_none() {
            return Ok(doc);
        }
        if let Some(waits) = doc.get_mut("after").and_then(Item::as_array_mut) {
            let mut all = toml_edit::Array::new();
            for w in waits.iter() {
                match w.as_str().and_then(|w| scope.subs.get(w)) {
                    // `/` marks a name that is final already; no id can hold it.
                    Some(sub) => all.extend(self.nodes(*sub).into_iter().map(|n| format!("/{n}"))),
                    None => all.push(w.clone()),
                }
            }
            *waits = all;
        }
        let mut problem = None;
        let own = doc.get("on_parse_error").and_then(|t| t.get("route_to")).and_then(Item::as_str).map(String::from);
        rewrite_refs(&mut doc, &mut |r| {
            if let Some(done) = r.strip_prefix('/') {
                return Some(done.to_string());
            }
            // "reject" is the port here, not a node.
            if r == "reject" && own.as_deref() == Some("reject") {
                return None;
            }
            self.resolve(at, r).map_err(|e| problem.get_or_insert(e)).ok()
        });
        match problem {
            Some(e) => Err(e),
            None => Ok(doc),
        }
    }

    /// The assertion of a contract of scope `at`.
    pub fn contract(&self, at: usize, assertion: &str) -> Result<String, IrError> {
        static RE: OnceLock<Regex> = OnceLock::new();
        let re = RE.get_or_init(|| {
            Regex::new(r"\b([A-Za-z_][A-Za-z0-9_]*(?:\.[a-z_][A-Za-z0-9_]*)?)\.(RAW_COUNT|COUNT|PARSED|GROUP_BY)\b").expect("valid regex")
        });
        let mut problem = None;
        let text = re.replace_all(assertion, |c: &Captures| match self.resolve(at, &c[1]) {
            Ok(r) => format!("{r}.{}", &c[2]),
            Err(e) => {
                problem.get_or_insert(e);
                String::new()
            }
        });
        match problem {
            Some(e) => Err(e),
            None => Ok(text.into_owned()),
        }
    }

    /// What is still to be done in the files of the subflows. The node is that of the subflow with its file.
    pub fn unfinished(&self) -> Result<Vec<Todo>, IrError> {
        let mut out = Vec::new();
        for (at, scope) in self.scopes.iter().enumerate() {
            let Some((id, file)) = &scope.at else { continue };
            let all = crate::unfinished::unfinished(&scope.doc).map_err(|e| self.located(at, e))?;
            out.extend(all.into_iter().map(|t| Todo { node: Some([Some(format!("{id} ({file})")), t.node].into_iter().flatten().collect::<Vec<_>>().join(": ")), text: t.text }));
        }
        Ok(out)
    }

    /// Say in which file an error is.
    pub fn located(&self, at: usize, e: IrError) -> IrError {
        match &self.scopes[at].at {
            Some((id, file)) => invalid(id, &format!("{file}: {e}")),
            None => e,
        }
    }

    /// What can be read from the subflows of the pipeline itself: `node.output`, and `node` for the
    /// first output, with what each one is.
    pub fn aliases(&self) -> Result<BTreeMap<String, String>, IrError> {
        let mut out = BTreeMap::new();
        for (id, &sub) in &self.scopes[0].subs {
            for (i, (name, inner)) in self.scopes[sub].outputs.iter().enumerate() {
                let r = self.resolve(sub, inner)?;
                if i == 0 {
                    out.insert(id.clone(), r.clone());
                }
                out.insert(format!("{id}.{name}"), r);
            }
        }
        Ok(out)
    }
}

/// `$name` or `${param.name}` and nothing else.
fn whole_reference(value: &str) -> Option<&str> {
    // A pattern after a colon, `${param.day:yyyyMM}`, makes it more than the parameter.
    let name = value.strip_prefix("${param.").and_then(|v| v.strip_suffix('}')).or_else(|| value.strip_prefix('$'))?;
    name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_').then_some(name)
}

/// `$name`, `${param.name}` and `${param.name:yyyy-MM-dd}`.
fn parameters() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\$(?:\{param\.([A-Za-z0-9_]+)(:[^{}]*)?\}|([A-Za-z_][A-Za-z0-9_]*))").expect("valid regex"))
}

fn rename_params(raw: &str, names: &HashMap<String, String>) -> String {
    parameters().replace_all(raw, |c: &Captures| {
        let (name, braces) = c.get(1).map_or_else(|| (&c[3], false), |m| (m.as_str(), true));
        match names.get(name) {
            Some(new) if braces => format!("${{param.{new}{}}}", c.get(2).map_or("", |p| p.as_str())),
            Some(new) => format!("${new}"),
            None => c[0].to_string(),
        }
    })
    .into_owned()
}
