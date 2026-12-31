use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use chrono::{NaiveDate, NaiveDateTime, NaiveTime, Utc};
use regex::Regex;
use toml_edit::{DocumentMut, Item, Table, TableLike};

use crate::calendar::{DayWord, Workdays};
use crate::dates::{parse_day, DatePattern};
use crate::defaults::{ProjectDefaults, CALENDAR};
use crate::kafka::KafkaServer;
use crate::remote::{load_file_servers, FileServer};
use crate::schema::FieldType;
use crate::IrError;

/// Origin recorded for every resolved parameter (anti-blackbox auditability).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParamSource {
    Default,
    ParamSet(String),
    Sequence,
    Runtime,
    /// The value for the first run of a parameter with `from`; whether this is one is not known yet.
    FirstRun,
    /// What the run of an earlier day left in a dataset.
    Dataset { name: String, day: String },
}

impl std::fmt::Display for ParamSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Default => write!(f, "default"),
            Self::ParamSet(name) => write!(f, "param_set:{name}"),
            Self::Sequence => write!(f, "sequence"),
            Self::Runtime => write!(f, "runtime"),
            Self::FirstRun => write!(f, "default of the first run"),
            Self::Dataset { name, day } => write!(f, "dataset:{name} {day}"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ParamDef {
    pub name: String,
    pub param_type: FieldType,
    pub required: bool,
    pub default: Option<String>,
    /// The value comes from an earlier day of a dataset; `default` is for the first run.
    pub from: Option<ParamFrom>,
}

/// One column of the only row of a dataset, on the newest day before the business date.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParamFrom {
    pub dataset: String,
    pub column: String,
    pub part: Option<String>,
    /// The parameter with the business date.
    pub day: String,
}

impl ParamDef {
    /// Must somebody give it a value?
    pub fn is_open(&self) -> bool {
        self.default.is_none() && self.from.is_none()
    }
}

#[derive(Debug, Clone)]
pub struct ParamValue {
    pub value: String,
    pub param_type: FieldType,
    pub source: ParamSource,
}

#[derive(Debug, Clone, Default)]
pub struct ResolvedParams {
    pub env: HashMap<String, String>,
    pub env_sources: HashMap<String, ParamSource>,
    pub params: HashMap<String, ParamValue>,
    pub sys: HashMap<String, String>,
    /// Databases of the chosen environment, by connection name.
    pub connections: HashMap<String, Connection>,
    /// File servers of the chosen environment, by connection name.
    pub file_servers: HashMap<String, FileServer>,
    /// What must outlive a run, such as key maps, for the chosen environment. Empty in tests.
    pub state_dir: PathBuf,
    pub project_root: PathBuf,
    /// The business date with its calendar. `None` in tests.
    pub workdays: Option<Workdays>,
}

/// The databases `source.db` and `sink.db` work with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbKind {
    Postgres,
    /// MariaDB too.
    MySql,
    SqlServer,
    Oracle,
    Db2,
}

impl DbKind {
    const NAMES: [(&'static str, Self, u16); 6] = [
        ("postgres", Self::Postgres, 5432),
        ("mysql", Self::MySql, 3306),
        ("mariadb", Self::MySql, 3306),
        ("sqlserver", Self::SqlServer, 1433),
        ("oracle", Self::Oracle, 1521),
        ("db2", Self::Db2, 50000),
    ];
}

/// One `[<env>.<name>]` entry of `connections.toml`. It never holds a password, only the name of
/// the environment variable that does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connection {
    pub name: String,
    pub kind: DbKind,
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub password_env: String,
    /// Encrypted unless switched off; the default is on for every host but this machine.
    pub tls: bool,
    /// Extra certificate authority (PEM file) to trust.
    pub ca_file: Option<String>,
}

/// Read the connections of one environment. No file means no connections.
pub fn load_connections(project_root: &Path, env_name: &str) -> Result<HashMap<String, Connection>, IrError> {
    let fail = |message: String| IrError::ConfigParse { path: project_root.join("connections.toml").display().to_string(), message };
    let mut out = HashMap::new();
    for (name, t) in connection_tables(project_root, env_name)? {
        let at = format!("[{env_name}.{name}]");
        if t.get("type").and_then(|k| k.as_str()).is_some_and(|k| FileServer::TYPES.contains(&k) || k == KafkaServer::TYPE) {
            continue; // See `load_file_servers` and `load_kafka_servers`.
        }
        let known = ["type", "host", "port", "database", "user", "password_env", "tls", "ca_file"];
        if t.contains_key("password") {
            return Err(fail(format!(
                "{at} holds a password; put it in an environment variable and name that in password_env"
            )));
        }
        if let Some((k, _)) = t.iter().find(|(k, _)| !known.contains(k)) {
            return Err(fail(format!("{at} has an unknown setting '{k}'; known: {}", known.join(", "))));
        }
        let text = |k: &str| t.get(k).and_then(|v| v.as_str()).map(String::from);
        let need = |k: &str| text(k).ok_or_else(|| fail(format!("{at} needs '{k}'")));
        let kind = need("type")?;
        let Some((_, kind, default_port)) = DbKind::NAMES.iter().find(|(n, ..)| *n == kind) else {
            let known: Vec<_> = DbKind::NAMES.iter().map(|(n, ..)| *n).chain(FileServer::TYPES).chain([KafkaServer::TYPE]).collect();
            return Err(fail(format!("{at} type = \"{kind}\" is not supported; known: {}", known.join(", "))));
        };
        let host = need("host")?;
        let port = match t.get("port") {
            None => *default_port,
            Some(p) => p
                .as_integer()
                .and_then(|p| u16::try_from(p).ok())
                .ok_or_else(|| fail(format!("{at} port must be a number up to 65535")))?,
        };
        let tls = match t.get("tls") {
            None => !(host.starts_with('/') || ["localhost", "127.0.0.1", "::1"].contains(&host.as_str())),
            Some(v) => v.as_bool().ok_or_else(|| fail(format!("{at} tls must be true or false")))?,
        };
        let password_env = text("password_env")
            .unwrap_or_else(|| format!("{}_PASSWORD", name.replace('-', "_").to_ascii_uppercase()));
        let c = Connection {
            name: name.to_string(),
            kind: *kind,
            host,
            port,
            database: need("database")?,
            user: need("user")?,
            password_env,
            tls,
            ca_file: text("ca_file"),
        };
        out.insert(name.to_string(), c);
    }
    Ok(out)
}

impl ResolvedParams {
    /// Build built-in read-only `${sys.*}` values.
    pub fn default_sys(timezone: &str) -> HashMap<String, String> {
        // Business dates follow the project's time zone, whatever that of the machine is.
        let now = Utc::now().with_timezone(&timezone.parse().unwrap_or(chrono_tz::Asia::Hong_Kong));
        let today = now.date_naive();
        let mut sys = HashMap::new();
        sys.insert("today_biz_date".to_string(), today.format("%Y-%m-%d").to_string());
        sys.insert(
            "run_id".to_string(),
            // Microseconds and process id keep runs started in the same second apart.
            format!("{}_{:x}", now.format("run_%Y%m%d_%H%M%S_%6f"), std::process::id()),
        );
        sys.insert("attempt_id".to_string(), "1".to_string());
        sys
    }
}

/// The settings of every connection of one environment. `extends = "dev"` in an environment starts
/// from the connections of another one; a connection that is written again changes only what it says.
pub(crate) fn connection_tables(project_root: &Path, env_name: &str) -> Result<BTreeMap<String, Table>, IrError> {
    let path = project_root.join("connections.toml");
    if !path.exists() {
        return Ok(BTreeMap::new());
    }
    let fail = |message: String| IrError::ConfigParse { path: path.display().to_string(), message };
    let raw = fs::read_to_string(&path).map_err(|e| IrError::Io { path: path.display().to_string(), source: e })?;
    let doc = raw.parse::<DocumentMut>().map_err(|e| fail(e.to_string()))?;
    let mut chain: Vec<&dyn TableLike> = Vec::new();
    let mut seen = HashSet::new();
    let mut next = Some(env_name.to_string());
    while let Some(env) = next.take() {
        let Some(t) = doc.get(&env).and_then(|i| i.as_table_like()) else {
            if chain.is_empty() {
                return Ok(BTreeMap::new());
            }
            return Err(fail(format!("extends = \"{env}\", but there is no [{env}.…]")));
        };
        if !seen.insert(env.clone()) {
            return Err(fail(format!("[{env}] extends itself")));
        }
        chain.push(t);
        next = match t.get("extends").filter(|e| !e.is_table_like()) {
            None => None,
            Some(e) => Some(e.as_str().ok_or_else(|| fail(format!("extends in [{env}] must be the name of an environment")))?.to_string()),
        };
    }
    let mut out: BTreeMap<String, Table> = BTreeMap::new();
    for t in chain.into_iter().rev() {
        for (name, item) in t.iter().filter(|(k, i)| *k != "extends" || i.is_table_like()) {
            let new = item.as_table_like().ok_or_else(|| fail(format!("[{env_name}.{name}] must be a table")))?;
            let kind = |t: &dyn TableLike| t.get("type").and_then(|k| k.as_str()).map(String::from);
            let into = out.entry(name.to_string()).or_default();
            // Another kind of server has nothing in common with the first.
            if kind(new).is_some() && kind(new) != kind(into) {
                into.clear();
            }
            for (k, v) in new.iter() {
                into.insert(k, v.clone());
            }
        }
    }
    Ok(out)
}

/// `state/<env>` in the project, or `[state] dir` of `clearpipe.toml`, such as a shared disk.
pub fn state_dir(project_root: &Path, env_name: &str) -> Result<PathBuf, IrError> {
    let path = project_root.join("clearpipe.toml");
    let configured = match fs::read_to_string(&path) {
        Ok(raw) => {
            let doc = raw.parse::<DocumentMut>().map_err(|e| IrError::ConfigParse {
                path: path.display().to_string(),
                message: e.to_string(),
            })?;
            doc.get("state").and_then(|s| s.get("dir")).and_then(|d| d.as_str()).map(String::from)
        }
        Err(_) => None,
    };
    Ok(crate::project_of(project_root).join(configured.as_deref().unwrap_or("state")).join(env_name))
}

/// Load a `params/<name>.toml` file and flatten `[env]` honoring `extends = "<parent>"` chains.
pub fn load_param_set(
    project_root: &Path,
    name: &str,
    env_name: &str,
) -> Result<HashMap<String, String>, IrError> {
    let path = project_root.join("params").join(format!("{name}.toml"));
    let raw = fs::read_to_string(&path).map_err(|e| IrError::Io {
        path: path.display().to_string(),
        source: e,
    })?;
    param_set_values(&raw, name, env_name)
}

/// The same from the text of the file.
pub fn param_set_values(raw: &str, name: &str, env_name: &str) -> Result<HashMap<String, String>, IrError> {
    let doc = raw.parse::<DocumentMut>().map_err(|e| IrError::ConfigParse {
        path: format!("params/{name}.toml"),
        message: e.to_string(),
    })?;
    let mut visited = HashSet::new();
    resolve_env_table(&doc, env_name, &mut visited, name)
}

/// A value of a parameter file as text, without the remark that may follow it.
pub fn param_text(item: &Item) -> String {
    match item.as_value() {
        Some(toml_edit::Value::String(s)) => s.value().clone(),
        Some(toml_edit::Value::Integer(i)) => i.value().to_string(),
        Some(v) => v.clone().decorated("", "").to_string(),
        None => item.to_string().trim().to_string(),
    }
}

fn resolve_env_table(
    doc: &DocumentMut,
    env_name: &str,
    visited: &mut HashSet<String>,
    set_name: &str,
) -> Result<HashMap<String, String>, IrError> {
    if !visited.insert(env_name.to_string()) {
        return Err(IrError::ParamCycle {
            set: set_name.to_string(),
            env: env_name.to_string(),
        });
    }
    let tbl: &Table = doc
        .get(env_name)
        .and_then(|i| i.as_table())
        .ok_or_else(|| IrError::MissingParamEnv {
            set: set_name.to_string(),
            env: env_name.to_string(),
        })?;

    let mut out = if let Some(parent) = tbl.get("extends").and_then(|i| i.as_str()) {
        resolve_env_table(doc, parent, visited, set_name)?
    } else {
        HashMap::new()
    };

    for (k, item) in tbl.iter() {
        if k == "extends" {
            continue;
        }
        out.insert(k.to_string(), param_text(item));
    }

    visited.remove(env_name);
    Ok(out)
}

/// Whether this can be the name of an environment, such as `dev` or `prod-hk`. Empty is the one
/// without a name.
pub fn is_env_name(name: &str) -> bool {
    name.chars().all(|c| c.is_ascii_alphanumeric() || "_-.".contains(c)) && !name.starts_with('.') && !name.contains("..")
}

/// Resolve all 4-tier parameters: `param_sets` -> Job `[params]` default -> Runtime `-p`.
/// `sys` may name a "calendar"; otherwise the one of the project says which days are business days.
/// Strictly distinguishes omitted runtime key (uses default) from explicit empty `-p key=""`.
pub fn resolve_params(
    project_root: &Path,
    param_set_names: &[String],
    param_defs: &[ParamDef],
    env_name: &str,
    runtime_overrides: &HashMap<String, String>,
    sys_override: Option<HashMap<String, String>>,
) -> Result<ResolvedParams, IrError> {
    // The name becomes part of a path, such as datasets/<environment>, and a page can send any text.
    if !is_env_name(env_name) {
        return Err(IrError::InvalidPlaceholder {
            placeholder: "${sys.env}".to_string(),
            message: format!("'{env_name}' cannot be the name of an environment; use letters, digits, '_', '-' and '.'"),
        });
    }
    for name in runtime_overrides.keys() {
        if !param_defs.iter().any(|d| d.name == *name) {
            return Err(IrError::UnknownParam {
                name: name.clone(),
                known: param_defs.iter().map(|d| d.name.clone()).collect::<Vec<_>>().join(", "),
            });
        }
    }

    let project = ProjectDefaults::load_from_dir(project_root)?;
    let mut sys = sys_override.unwrap_or_else(|| ResolvedParams::default_sys(&project.timezone));
    sys.insert("env".to_string(), env_name.to_string());
    let (calendar, named) = match (sys.get("calendar"), project.calendar) {
        (Some(c), _) => (c.clone(), true),
        (None, Some(c)) => (c, true),
        (None, None) => (CALENDAR.to_string(), false),
    };
    let today = sys.get("today_biz_date").and_then(|d| parse_day(d));
    let mut workdays = today.map(|d| Workdays::load(project_root, &calendar, named, d));
    // The other dates are relative to the business date being run, which may not be today.
    let mut biz_date = None;
    if let Some(def) = param_defs.iter().find(|d| d.name == "biz_date") {
        let given = runtime_overrides.get(&def.name);
        if let Some(raw) = given.or(def.default.as_ref()) {
            let v = if given.is_some() { raw.clone() } else { expand_sys_only(raw, &sys, workdays.as_ref())? };
            let v = worked_out(def, v, workdays.as_ref())?;
            if let (Some(w), Some(d)) = (&mut workdays, parse_day(v.trim())) {
                w.biz_date = d;
            }
            biz_date = Some(v);
        }
    }
    // A calendar without this year is an error only for those who ask, see `expand_text`.
    match workdays.as_ref().and_then(|w| w.day(DayWord::previous()).ok()) {
        Some(d) => sys.insert(PREVIOUS.to_string(), d.to_string()),
        None => sys.remove(PREVIOUS),
    };
    let mut resolved = ResolvedParams {
        env: HashMap::new(),
        env_sources: HashMap::new(),
        params: HashMap::new(),
        sys,
        connections: load_connections(project_root, env_name)?,
        file_servers: load_file_servers(project_root, env_name)?,
        state_dir: state_dir(project_root, env_name)?,
        project_root: crate::project_of(project_root),
        workdays,
    };

    for set_name in param_set_names {
        let entries = load_param_set(project_root, set_name, env_name)?;
        for (k, v) in entries {
            resolved.env.insert(k.clone(), v);
            resolved
                .env_sources
                .insert(k, ParamSource::ParamSet(format!("{set_name}.{env_name}")));
        }
    }

    for def in param_defs {
        if let Some(rt_val) = runtime_overrides.get(&def.name) {
            resolved.params.insert(
                def.name.clone(),
                ParamValue {
                    value: biz_date.clone().filter(|_| def.name == "biz_date").unwrap_or_else(|| rt_val.clone()),
                    param_type: def.param_type.clone(),
                    source: ParamSource::Runtime,
                },
            );
        } else if let Some(default_raw) = &def.default {
            let expanded = match &biz_date {
                Some(v) if def.name == "biz_date" => v.clone(),
                _ => expand_sys_only(default_raw, &resolved.sys, resolved.workdays.as_ref())?,
            };
            resolved.params.insert(
                def.name.clone(),
                ParamValue {
                    value: expanded,
                    param_type: def.param_type.clone(),
                    source: if def.from.is_some() { ParamSource::FirstRun } else { ParamSource::Default },
                },
            );
        } else if def.required && def.from.is_none() {
            return Err(IrError::MissingRequiredParam {
                name: def.name.clone(),
            });
        }
    }

    for def in param_defs {
        if let Some(p) = resolved.params.get_mut(&def.name) {
            let value = worked_out(def, std::mem::take(&mut p.value), resolved.workdays.as_ref())?;
            p.value = checked_value(&def.name, &value, &def.param_type)?;
        }
    }
    Ok(resolved)
}

const PREVIOUS: &str = "prev_biz_date";

/// A date such as `last_month_end_business - 1` as the day that it stands for.
fn worked_out(def: &ParamDef, value: String, workdays: Option<&Workdays>) -> Result<String, IrError> {
    let word = DayWord::parse(&value).filter(|_| def.param_type == FieldType::Date);
    let (Some(word), Some(w)) = (word, workdays) else { return Ok(value) };
    w.day(word).map(|d| d.to_string()).map_err(|message| IrError::InvalidPlaceholder { placeholder: format!("{} = {value}", def.name), message })
}

/// `${sys.key}`; the days that depend on a calendar are worked out here, so that what is missing in
/// it is told only to those who need it.
fn sys_value(key: &str, placeholder: &str, sys: &HashMap<String, String>, workdays: Option<&Workdays>) -> Result<String, IrError> {
    let word = if key == PREVIOUS { Some(DayWord::previous()) } else { DayWord::parse(key) };
    match (sys.get(key), word, workdays) {
        (Some(v), ..) => Ok(v.clone()),
        (None, Some(word), Some(w)) => {
            w.day(word).map(|d| d.to_string()).map_err(|message| IrError::InvalidPlaceholder { placeholder: placeholder.to_string(), message })
        }
        _ => Err(IrError::UnknownPlaceholder { placeholder: placeholder.to_string() }),
    }
}

/// Check a parameter against its type. A date is kept as `2026-12-22`, however it was given.
pub fn checked_value(name: &str, value: &str, param_type: &FieldType) -> Result<String, IrError> {
    let v = value.trim();
    let number = |v: &str| {
        let digits = v.strip_prefix(['-', '+']).unwrap_or(v);
        let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
        let plain = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        (!int.is_empty() && plain(int) && plain(frac))
            .then(|| (int.trim_start_matches('0').len(), frac.trim_end_matches('0').len()))
    };
    if let (FieldType::Date, Some(d)) = (param_type, parse_day(v)) {
        return Ok(d.to_string());
    }
    let (ok, wanted) = match param_type {
        FieldType::String => return Ok(value.to_string()),
        FieldType::Int64 => (v.parse::<i64>().is_ok(), "a whole number".to_string()),
        FieldType::Boolean => (matches!(v, "true" | "false"), "true or false".to_string()),
        FieldType::Double => (crate::schema::parse_double(v).is_some(), "a number such as 0.05 or 5e-2".to_string()),
        FieldType::Date => (false, format!("a date such as 20261222 or 2026-12-22, or {}", DayWord::EXAMPLES)),
        FieldType::Timestamp => (
            ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"]
                .iter()
                .any(|f| NaiveDateTime::parse_from_str(v, f).is_ok()),
            "a time such as 2026-12-22 18:30:00".to_string(),
        ),
        FieldType::Decimal { precision, scale } => {
            let (p, s) = (*precision as usize, (*scale).max(0) as usize);
            (
                number(v).is_some_and(|(int, frac)| frac <= s && int + s <= p),
                format!("a number with at most {s} decimal places and {p} digits"),
            )
        }
    };
    if ok {
        return Ok(v.to_string());
    }
    Err(IrError::InvalidParam { name: name.to_string(), value: value.to_string(), wanted })
}

fn expand_sys_only(input: &str, sys: &HashMap<String, String>, workdays: Option<&Workdays>) -> Result<String, IrError> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"\$\{sys\.([A-Za-z0-9_]+)\}").expect("valid regex"));
    let mut result = String::with_capacity(input.len());
    let mut last = 0;
    for caps in re.captures_iter(input) {
        let m = caps.get(0).unwrap();
        result.push_str(&input[last..m.start()]);
        let key = &caps[1];
        result.push_str(&sys_value(key, m.as_str(), sys, workdays)?);
        last = m.end();
    }
    result.push_str(&input[last..]);
    Ok(result)
}

/// A date the way file names have it, `20261222`, or in the notation after the colon of
/// `${param.biz_date:yyyy-MM-dd}`.
fn write_day(day: NaiveDate, pattern: Option<&str>) -> Result<String, String> {
    let Some(pattern) = pattern else { return Ok(day.format("%Y%m%d").to_string()) };
    let pattern = DatePattern::for_writing(pattern)?;
    if pattern.has_time() {
        return Err(format!("a date has no time of day, which '{pattern}' asks for"));
    }
    Ok(pattern.text_of(day.and_time(NaiveTime::MIN)))
}

/// A value outside a path, such as an argument or variable of a script: dates are `20261222` there
/// too, everything else stays as it is.
pub fn date_text(value: &str) -> String {
    match parse_day(value) {
        Some(d) if value.len() == 10 => d.format("%Y%m%d").to_string(),
        _ => value.to_string(),
    }
}

/// Fill in the parameters that `value` knows, and leave every other placeholder.
pub fn fill_params(text: &str, value: impl Fn(&str) -> Option<String>) -> String {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"\$\{param\.([A-Za-z0-9_]+)(?::([^{}]*))?\}").expect("valid regex"));
    re.replace_all(text, |c: &regex::Captures| {
        let filled = value(&c[1]).and_then(|v| match parse_day(&v) {
            Some(d) if v.len() == 10 => write_day(d, c.get(2).map(|m| m.as_str())).ok(),
            _ => c.get(2).is_none().then_some(v),
        });
        filled.unwrap_or_else(|| c[0].to_string())
    })
    .into_owned()
}

/// Expand `${env.*}`, `${param.*}`, `${sys.*}`, and `${secret.*}` inside URI/path fields only.
/// Dates become `20261222`; `${param.biz_date:yyyy-MM-dd}` asks for another form.
/// Rejects any expanded path containing `..` path traversal segments.
pub fn expand_uri_template(template: &str, resolved: &ResolvedParams) -> Result<String, IrError> {
    let out = expand_text(template, resolved, |v| v)?;
    // Guard against path traversal (`..` segment).
    if out.split(['/', '\\']).any(|seg| seg == "..") {
        return Err(IrError::PathTraversal { uri: out });
    }
    Ok(out)
}

/// Fill in the placeholders of a text that is not a path. `write` says how a value is written there.
pub fn expand_text(template: &str, resolved: &ResolvedParams, write: impl Fn(String) -> String) -> Result<String, IrError> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"\$\{(env|param|sys|secret)\.([A-Za-z0-9_./+-]+)(?::([^{}]*))?\}").expect("valid uri regex")
    });

    // A misspelt namespace would otherwise end up in the file name.
    // `${row.…}` was checked by the compiler; it is filled in for each row.
    let left = re.replace_all(template, "").replace("${row.", "");
    if let Some(start) = left.find("${") {
        let end = left[start..].find('}').map_or(left.len(), |e| start + e + 1);
        return Err(IrError::UnknownPlaceholder { placeholder: left[start..end].to_string() });
    }

    let mut out = String::with_capacity(template.len());
    let mut last = 0;
    for caps in re.captures_iter(template) {
        let m = caps.get(0).unwrap();
        out.push_str(&template[last..m.start()]);
        let ns = &caps[1];
        let key = &caps[2];
        let pattern = caps.get(3).map(|p| p.as_str());
        let mut day = None;
        let replacement = match ns {
            "env" => resolved
                .env
                .get(key)
                .cloned()
                .ok_or_else(|| IrError::UnknownPlaceholder {
                    placeholder: m.as_str().to_string(),
                })?,
            "param" => resolved
                .params
                .get(key)
                .map(|p| {
                    day = (p.param_type == FieldType::Date).then(|| parse_day(&p.value)).flatten();
                    p.value.clone()
                })
                .ok_or_else(|| IrError::UnknownPlaceholder {
                    placeholder: m.as_str().to_string(),
                })?,
            "sys" => {
                let v = sys_value(key, m.as_str(), &resolved.sys, resolved.workdays.as_ref())?;
                day = parse_day(&v);
                v
            }
            "secret" => {
                let env_key = key.replace(['/', '.', '-'], "_").to_ascii_uppercase();
                std::env::var(&env_key).map_err(|_| IrError::MissingSecret {
                    key: key.to_string(),
                    env_var: env_key,
                })?
            }
            _ => unreachable!(),
        };
        let wrong = |message| IrError::InvalidPlaceholder { placeholder: m.as_str().to_string(), message };
        match (day, pattern) {
            (Some(d), _) => out.push_str(&write(write_day(d, pattern).map_err(wrong)?)),
            (None, Some(_)) => return Err(wrong(format!("'{ns}.{key}' is not a date, so nothing can follow the colon"))),
            (None, None) => out.push_str(&write(replacement)),
        }
        last = m.end();
    }
    out.push_str(&template[last..]);
    Ok(out)
}
