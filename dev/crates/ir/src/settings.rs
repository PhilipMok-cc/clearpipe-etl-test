//! Names and kinds of settings. A misspelt name or a value of the wrong kind must not quietly
//! select the default.

use toml_edit::{DocumentMut, Item, TableLike};

use crate::IrError;

#[derive(Clone, Copy)]
enum Kind {
    Str,
    Bool,
    Int,
    Num,
    Strs,
    Table(&'static [Setting]),
    /// Named sub-tables that all have the same settings.
    Tables(&'static [Setting]),
    List(&'static [Setting]),
    /// Names and values are checked elsewhere, or have no effect.
    Any,
}
use Kind::*;

type Setting = (&'static str, Kind);

const PREFLIGHT: Kind = Table(&[("require_done_file", Bool), ("min_rows", Int), ("header_trailer", Bool)]);
const BREAKER: Kind = Table(&[("max_reject_rate", Num), ("max_row_drop_pct", Num)]);
const ON_PARSE_ERROR: Kind = Table(&[("route_to", Str)]);
const PARAM: &[Setting] = &[("type", Str), ("required", Bool), ("default", Any), ("from", Str), ("part", Str), ("description", Str)];
const PIPELINE: &[Setting] = &[
    ("unfinished", Any), ("version", Str), ("owner", Str), ("deterministic", Bool), ("param_sets", Strs), ("params", Tables(PARAM)),
    // Of a file that a subflow node uses.
    ("inputs", Strs), ("input", Any), ("outputs", Any),
    // Notes for people; nothing reads them.
    ("name", Any), ("description", Any), ("tags", Any), ("sla", Any), ("priority", Any),
];
const FUNCTION: &[Setting] =
    &[("name", Str), ("params", Any), ("returns", Str), ("body", Str), ("description", Any)];
const CONTRACT: &[Setting] = &[("assert", Str), ("tolerance", Num), ("on_fail", Str), ("description", Any)];
const FN_TEST: &[Setting] =
    // Function tests compare every case; `match_mode` changes nothing but is often written.
    &[("target", Str), ("match_mode", Str), ("cases", Table(&[("table", Str)])), ("description", Any)];
const STAGE_TEST: &[Setting] = &[
    ("target", Str), ("match_mode", Str), ("file", Str), ("tolerance", Num), ("relative_tolerance", Num),
    ("params", Any), ("inputs", Any), ("expect", Any), ("description", Any),
];
const FLOW_TEST: &[Setting] = &[
    ("read_files", Strs),
    ("match_mode", Str), ("tolerance", Num), ("relative_tolerance", Num),
    ("params", Any), ("inputs", Any), ("expect", Any), ("description", Any),
];
const FILE_SINK: &[Setting] =
    &[("input", Str), ("uri", Str), ("commit_protocol", Str), ("circuit_breaker", BREAKER)];

/// Settings of the nodes that do not call `known_keys` themselves.
fn settings_of(stage_type: &str) -> Option<&'static [Setting]> {
    Some(match stage_type {
        "source.csv" => &[
            ("uri", Str), ("has_header", Bool), ("delimiter", Str), ("encoding", Str), ("keep_text", Bool), ("schema", Any),
            ("pii", Any), ("on_parse_error", ON_PARSE_ERROR), ("preflight", PREFLIGHT),
        ],
        "source.parquet" => &[("uri", Str), ("schema", Any), ("preflight", PREFLIGHT)],
        "transform.sql" => &[
            ("sql", Str), ("inputs", Any),
            ("join_contracts", Tables(&[("cardinality", Str), ("on_violation", Str), ("keys", Strs)])),
        ],
        "transform.map" => &[
            ("input", Str), ("routing", Str), ("stage_vars", Any),
            ("outputs", Tables(&[
                ("when", Str), ("otherwise", Bool), ("unmapped", Str), ("drop", Strs), ("pii_policy", Str),
                ("mapping", Str),
            ])),
        ],
        "transform.dedup" => &[("input", Str), ("keys", Strs), ("order_by", Any), ("keep", Str)],
        "transform.scd2" => &[
            ("input", Str), ("target_uri", Str), ("business_keys", Strs), ("tracked_cols", Strs),
            ("eff_from_col", Str), ("eff_to_col", Str), ("is_current_col", Str), ("surrogate_key_col", Str),
            ("biz_date_param", Str), ("rerun_input", Str),
        ],
        "transform.fsm" => &[
            ("input", Str), ("initial_state", Str), ("pools", Strs), ("base_score", Int), ("pool_col", Str),
            ("score_col", Str), ("path_col", Str), ("reasons_col", Str), ("max_steps", Int), ("transitions", Str),
        ],
        "transform.waterfall" => &[
            ("supply", Str), ("demand", Str), ("links", Str), ("supply_key", Str), ("supply_amt", Str),
            ("demand_key", Str), ("demand_amt", Str), ("link_supply_key", Str), ("link_demand_key", Str),
            ("link_cap_col", Str), ("link_eff_col", Str), ("link_weight_col", Str), ("link_pass_col", Str),
            ("scale", Int),
            ("passes", List(&[
                ("name", Str), ("mode", Str), ("filter_value", Any), ("order_by", Strs), ("max_rounds", Int),
            ])),
        ],
        "sink.parquet" => FILE_SINK,
        "sink.csv" => &[
            ("input", Str), ("uri", Str), ("delimiter", Str), ("has_header", Bool), ("quotes", Str), ("encoding", Str),
            ("line_end", Str), ("null_text", Str), ("date_format", Str), ("timestamp_format", Str),
            ("commit_protocol", Str), ("circuit_breaker", BREAKER),
        ],
        _ => return None,
    })
}

pub(crate) fn check_node(doc: &DocumentMut, stage_type: &str, stage: &str) -> Result<(), IrError> {
    if let Some(settings) = settings_of(stage_type) {
        return check(doc.as_table(), settings, "", stage);
    }
    // `known_keys` checks the names of the other nodes, but not what is inside these.
    for (key, kind) in [("preflight", PREFLIGHT), ("circuit_breaker", BREAKER), ("on_parse_error", ON_PARSE_ERROR)] {
        if let Some(item) = doc.get(key) {
            let mut only = toml_edit::Table::new();
            only.insert(key, item.clone());
            check(&only, &[(key, kind)], "", stage)?;
        }
    }
    Ok(())
}

pub(crate) fn check_pipeline(doc: &DocumentMut) -> Result<(), IrError> {
    check(doc.as_table(), PIPELINE, "", "pipeline")
}

pub(crate) fn check_function(doc: &DocumentMut, name: &str) -> Result<(), IrError> {
    let fail = |m: &str| Err(IrError::InvalidConfig { stage: name.to_string(), message: m.to_string() });
    check(doc.as_table(), FUNCTION, "", name)?;
    if let Some(key) = ["id", "type"].iter().find(|k| doc.contains_key(k)) {
        return fail(&format!("unknown setting '{key}'; a function has 'name' and 'returns'"));
    }
    let Some(params) = doc.get("params") else { return Ok(()) };
    let Some(params) = params.as_array() else {
        return fail("'params' must be a list, such as [{ name = \"amt\", type = \"int\" }]");
    };
    for (i, p) in params.iter().enumerate() {
        if let Some(t) = p.as_inline_table() {
            check(t, &[("name", Str), ("type", Str)], &format!("params[{}].", i + 1), name)?;
        }
    }
    Ok(())
}

pub(crate) fn check_test(doc: &DocumentMut, id: &str) -> Result<(), IrError> {
    let fail = |message: String| Err(IrError::InvalidConfig { stage: id.to_string(), message });
    let settings = match doc.get("type") {
        Some(t) if t.as_str() == Some("contract") => CONTRACT,
        Some(t) if t.as_str() == Some("flow") => FLOW_TEST,
        Some(_) => return fail("'type' of a test can only be \"contract\" or \"flow\"; leave it out for other tests".to_string()),
        None if doc.get("target").and_then(Item::as_str).is_some_and(|t| t.starts_with("fn:")) => FN_TEST,
        None => STAGE_TEST,
    };
    check(doc.as_table(), settings, "", id)?;
    for key in ["params", "inputs", "expect"] {
        if doc.get(key).is_some_and(|v| !v.is_table_like()) {
            return fail(format!("'{key}' must be a table"));
        }
    }
    // Any other text would let a failed check publish.
    match doc.get("on_fail").and_then(Item::as_str) {
        None | Some("fail_job" | "warn") => Ok(()),
        Some(v) => fail(format!("on_fail = '{v}' must be \"fail_job\" or \"warn\"")),
    }
}

/// `key = { ... }` means the same as `[key]`, and `key = [{ ... }]` the same as `[[key]]`; the
/// parsers read only the second form.
pub(crate) fn expand_inline_tables(doc: &DocumentMut) -> DocumentMut {
    let mut doc = doc.clone();
    for key in ["schema", "inputs", "join_contracts", "stage_vars", "outputs", "on_parse_error", "params", "cases", "expect"] {
        expand(doc.as_table_mut(), key);
        if let ("join_contracts" | "outputs", Some(t)) = (key, doc.get_mut(key).and_then(Item::as_table_mut)) {
            let names: Vec<String> = t.iter().map(|(k, _)| k.to_string()).collect();
            names.iter().for_each(|n| expand(t, n));
        }
    }
    for key in ["passes", "more"] {
        if let Some(item) = doc.get_mut(key) {
            *item = std::mem::take(item).into_array_of_tables().map_or_else(|i| i, Item::ArrayOfTables);
        }
    }
    doc
}

fn expand(table: &mut toml_edit::Table, key: &str) {
    if let Some(item) = table.get_mut(key) {
        *item = std::mem::take(item).into_table().map_or_else(|i| i, Item::Table);
    }
}

fn check(table: &dyn TableLike, settings: &[Setting], path: &str, stage: &str) -> Result<(), IrError> {
    let fail = |message: String| Err(IrError::InvalidConfig { stage: stage.to_string(), message });
    for (key, item) in table.iter() {
        if path.is_empty() && ["id", "type", "unfinished"].contains(&key) {
            continue;
        }
        let name = format!("{path}{key}");
        let Some((_, kind)) = settings.iter().find(|(k, _)| *k == key) else {
            let known: Vec<&str> = settings.iter().map(|(k, _)| *k).collect();
            return fail(format!("unknown setting '{name}'; expected one of: {}", known.join(", ")));
        };
        let (ok, wanted) = match kind {
            Any => (true, ""),
            Str => (item.is_str(), "text in quotes"),
            Bool => (item.is_bool(), "true or false"),
            Int => (item.as_integer().is_some_and(|n| n >= 0 || key == "base_score"), "a whole number"),
            Num => (is_number(item), "a number"),
            Strs => (
                item.as_array().is_some_and(|a| a.iter().all(|v| v.is_str())),
                "a list of texts, such as [\"id\"]",
            ),
            Table(inner) => match item.as_table_like() {
                Some(t) => {
                    check(t, inner, &format!("{name}."), stage)?;
                    (true, "")
                }
                None => (false, "a table"),
            },
            Tables(inner) => match item.as_table_like() {
                Some(t) => {
                    for (sub, item) in t.iter() {
                        let Some(t) = item.as_table_like() else {
                            return fail(format!("'{name}.{sub}' must be a table"));
                        };
                        check(t, inner, &format!("{name}.{sub}."), stage)?;
                    }
                    (true, "")
                }
                None => (false, "a table"),
            },
            List(inner) => match item.as_array_of_tables() {
                Some(list) => {
                    for (i, t) in list.iter().enumerate() {
                        check(t, inner, &format!("{name}[{}].", i + 1), stage)?;
                    }
                    (true, "")
                }
                None => (item.as_array().is_some_and(|a| a.is_empty()), "a list of tables"),
            },
        };
        if !ok {
            return fail(format!("'{name}' must be {wanted}"));
        }
    }
    Ok(())
}

fn is_number(item: &Item) -> bool {
    item.is_float() || item.is_integer() || item.as_str().is_some_and(|s| s.trim().parse::<f64>().is_ok())
}
