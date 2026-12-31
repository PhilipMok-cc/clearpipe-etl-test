//! Parameters in the SQL that a database runs. `$name` is a value and is sent apart from the text.
//! `${param.x}`, `${env.x}` and `${sys.x}` are part of a name, such as the schema of `dev`, and become
//! text of the statement; so only what can be a name is filled in, whatever the statement looks like.

use std::ops::Range;
use std::sync::OnceLock;

use regex::Regex;

use crate::compiler::{invalid, PipelineIR, StageKind, StageNode};
use crate::dictionary::scripts;
use crate::params::{expand_text, DbKind, ResolvedParams};
use crate::IrError;

/// A placeholder in a statement.
struct Named<'a> {
    at: Range<usize>,
    text: &'a str,
    /// The quote of an identifier that holds nothing else, as in `"${env.schema}"`.
    quote: Option<char>,
}

/// The placeholders of a statement. Comments are left alone, and so is any other `${…}` in quotes,
/// which may be meant as text.
fn named(sql: &str) -> Vec<Named<'_>> {
    static PARTS: OnceLock<Regex> = OnceLock::new();
    static PLACES: OnceLock<Regex> = OnceLock::new();
    let parts = PARTS.get_or_init(|| Regex::new(r#"(?s)(--[^\n]*|/\*.*?\*/)|('[^']*'|"[^"]*"|`[^`]*`)|\$\{[^{}]*\}?"#).expect("valid regex"));
    let places = PLACES.get_or_init(|| Regex::new(r"\$\{(?:param|env|sys|secret|row)\.[^{}]*\}").expect("valid regex"));
    let mut out = Vec::new();
    for c in parts.captures_iter(sql) {
        let all = c.get(0).expect("the whole match");
        if c.get(1).is_some() {
            continue;
        }
        if c.get(2).is_none() {
            let brackets = sql[..all.start()].ends_with('[') && sql[all.end()..].starts_with(']');
            out.push(Named { at: all.range(), text: all.as_str(), quote: brackets.then_some('[') });
            continue;
        }
        for m in places.find_iter(all.as_str()) {
            let only = m.len() + 2 == all.len();
            let quote = all.as_str().chars().next().filter(|q| only && *q != '\'');
            out.push(Named { at: all.start() + m.start()..all.start() + m.end(), text: m.as_str(), quote });
        }
    }
    out
}

/// `$name` in a statement: where, and the name.
pub fn values(sql: &str) -> Vec<(Range<usize>, &str)> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"\$([A-Za-z_][A-Za-z0-9_]*)").expect("valid regex"));
    // `ora$ptt_x` and `v$session` are names.
    let inside_name = |at: usize| sql[..at].chars().next_back().is_some_and(|b| b.is_alphanumeric() || b == '_');
    re.captures_iter(sql)
        .filter_map(|c| Some((c.get(0)?.range(), c.get(1)?.as_str())))
        .filter(|(at, _)| !inside_name(at.start))
        .collect()
}

/// Why `value` cannot be put into a statement as (part of) a name; `None` when it can. `kind` is not
/// known while the connection is not set up.
fn refused(value: &str, quote: Option<char>, kind: Option<DbKind>) -> Option<String> {
    if value.is_empty() {
        return Some("it is empty".to_string());
    }
    let is = |k: DbKind| kind.is_none_or(|x| x == k);
    let in_quotes = match quote {
        Some('"') => true,
        Some('`') => is(DbKind::MySql),
        Some(_) => is(DbKind::SqlServer),
        None => false,
    };
    let plain = |c: char| c.is_alphanumeric() || c == '_' || c == '$';
    if in_quotes {
        // None of these ends the quotes, and none does harm should they not be quotes after all.
        let ok = |c: char| plain(c) || " -.#@".contains(c);
        return (!value.chars().all(ok) || value.contains("--"))
            .then(|| format!("'{value}' has characters that a name cannot have here; letters, digits, spaces and _ $ # - . @ can be used"));
    }
    // Elsewhere `#` starts a comment or is an operator.
    let hash = is(DbKind::SqlServer) || is(DbKind::Oracle) || is(DbKind::Db2);
    let part = |p: &str| p.chars().all(|c| plain(c) || (hash && c == '#')) && !p.starts_with('$');
    let parts: Vec<&str> = value.split('.').collect();
    let whole = !parts[0].is_empty() && !parts[parts.len() - 1].is_empty();
    // `sales..account` is the usual schema of another database.
    let gaps = parts.iter().filter(|p| p.is_empty()).count();
    if whole && parts.iter().all(|p| part(p)) && (gaps == 0 || (gaps == 1 && is(DbKind::SqlServer))) {
        return None;
    }
    Some(format!(
        "'{value}' is not a name; letters, digits, _ and dots can be used. For a value write $name instead; for a name with other characters put the placeholder alone in the quotes of the database, such as \"${{env.schema}}\""
    ))
}

/// The statement with its names filled in. The error never holds more than the placeholder and its value.
pub fn fill_names(sql: &str, resolved: &ResolvedParams, kind: Option<DbKind>) -> Result<String, IrError> {
    let mut out = String::with_capacity(sql.len());
    let mut last = 0;
    for n in named(sql) {
        out.push_str(&sql[last..n.at.start]);
        let value = match n.text.starts_with("${secret.") || n.text.starts_with("${row.") {
            true => return Err(wrong(n.text, "only param, env and sys can be used in SQL")),
            false => expand_text(n.text, resolved, |v| v)?,
        };
        if let Some(why) = refused(&value, n.quote, kind) {
            return Err(wrong(n.text, &why));
        }
        out.push_str(&value);
        last = n.at.end;
    }
    out.push_str(&sql[last..]);
    Ok(out)
}

fn wrong(placeholder: &str, message: &str) -> IrError {
    IrError::InvalidPlaceholder { placeholder: placeholder.to_string(), message: message.to_string() }
}

/// The SQL of a node that its database runs: the setting and the statement.
pub fn statements(node: &StageNode) -> Vec<(&'static str, &str)> {
    let query = match &node.kind {
        StageKind::SourceDb { sql: Some(sql), .. } => Some(("sql", sql.as_str())),
        _ => None,
    };
    let scripts = scripts(node).into_iter().flat_map(|(key, _, all)| all.iter().map(move |s| (key, s.as_str())));
    query.into_iter().chain(scripts).collect()
}

/// Every parameter that the SQL for a database names must be one of the pipeline.
pub(crate) fn check_params(ir: &PipelineIR) -> Result<(), IrError> {
    for id in &ir.topo_order {
        for (key, sql) in statements(&ir.stages[id]) {
            let names = named(sql);
            let names = names.iter().filter_map(|n| {
                let name = n.text.strip_prefix("${param.")?.trim_end_matches('}');
                Some((n.text.to_string(), name.split(':').next().unwrap_or(name)))
            });
            let values = values(sql).into_iter().map(|(_, n)| (format!("${n}"), n));
            for (shown, name) in names.chain(values) {
                if !ir.params.iter().any(|p| p.name == name) {
                    let known = ir.params.iter().map(|p| p.name.as_str()).collect::<Vec<_>>().join(", ");
                    return Err(invalid(id, &format!("'{key}' uses {shown}, but the pipeline has no parameter '{name}' (it has: {known})")));
                }
            }
        }
    }
    Ok(())
}

/// The statement for a parser that does not know placeholders: names with one are in quotes.
pub(crate) fn readable(sql: &str) -> String {
    let word = |c: char| c.is_alphanumeric() || "_$#".contains(c);
    let mut out = String::with_capacity(sql.len() + 8);
    let mut last = 0;
    let mut open = false;
    let all = named(sql);
    for (i, n) in all.iter().enumerate() {
        let before = &sql[last..n.at.start];
        let after = &sql[n.at.end..all.get(i + 1).map_or(sql.len(), |x| x.at.start)];
        // Quoted already, as a name or as text.
        if n.quote.is_some() || sql[..n.at.start].matches(['\'', '"', '`']).count() % 2 == 1 {
            out.push_str(before);
            out.push_str(n.text);
            last = n.at.end;
            continue;
        }
        if !open {
            let start = before.trim_end_matches(word).len();
            out.push_str(&before[..start]);
            out.push('"');
            out.push_str(&before[start..]);
        } else {
            out.push_str(before);
        }
        out.push_str(n.text);
        let rest = after.len() - after.trim_start_matches(word).len();
        let end = n.at.end + rest;
        open = all.get(i + 1).is_some_and(|x| x.at.start == end);
        out.push_str(&after[..rest]);
        if !open {
            out.push('"');
        }
        last = end;
    }
    out.push_str(&sql[last..]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::params::{ParamSource, ParamValue};
    use crate::schema::FieldType;

    fn resolved(value: &str) -> ResolvedParams {
        let mut r = ResolvedParams::default();
        r.env.insert("schema".into(), value.into());
        let param = |v: &str, t| ParamValue { value: v.into(), param_type: t, source: ParamSource::Runtime };
        r.params.insert("region".into(), param(value, FieldType::String));
        r.params.insert("biz_date".into(), param("2026-12-22", FieldType::Date));
        r.sys.insert("env".into(), "prod".into());
        r
    }

    fn fill(sql: &str, value: &str, kind: DbKind) -> Result<String, String> {
        fill_names(sql, &resolved(value), Some(kind)).map_err(|e| e.to_string())
    }

    const ALL: [DbKind; 5] = [DbKind::Postgres, DbKind::MySql, DbKind::SqlServer, DbKind::Oracle, DbKind::Db2];

    #[test]
    fn names_are_filled_in_and_values_are_left() {
        for kind in ALL {
            let sql = "SELECT * FROM ${env.schema}.acct_${param.region}_${param.biz_date:yyyyMM} WHERE d = $biz_date -- ${what}\n/* ${env.no} */ AND n <> '${x}'";
            let want = "SELECT * FROM dwh.acct_dwh_202612 WHERE d = $biz_date -- ${what}\n/* ${env.no} */ AND n <> '${x}'";
            assert_eq!(fill(sql, "dwh", kind).unwrap(), want);
            assert_eq!(fill("SELECT nextval('${env.schema}.seq'), \"${env.schema}\".a FROM ${sys.env}.t${param.biz_date}", "DWH", kind).unwrap(), "SELECT nextval('DWH.seq'), \"DWH\".a FROM prod.t20261222");
            assert_eq!(fill("SELECT * FROM ${env.schema}", "部門.account_1$", kind).unwrap(), "SELECT * FROM 部門.account_1$");
        }
    }

    #[test]
    fn only_a_name_gets_into_the_statement() {
        let bad = [
            "", "a b", "a;b", "a'b", "a\"b", "a`b", "a]b", "a)b", "a--", "a/*b", "a\\b", "a\nb", "a=1", "a,b", ".a", "a.", "a...b", "$1", "a.$b", "a-b", "a@b",
            "x; DROP TABLE t", "t WHERE 1=1", "(SELECT 1)", "a\u{0}", "a\u{a0}b",
        ];
        for kind in ALL {
            for v in bad {
                for sql in ["SELECT * FROM ${env.schema}.t", "SELECT '${env.schema}'", "SELECT * FROM ${param.region}"] {
                    assert!(fill(sql, v, kind).is_err(), "{kind:?} {sql} {v:?}");
                }
            }
            for v in ["", "a\"b", "a`b", "a]b", "a'b", "a\\b", "a;b", "a--b", "a/*b", "a\nb", "a(b"] {
                for sql in ["SELECT * FROM \"${env.schema}\".t", "SELECT * FROM `${env.schema}`.t", "SELECT * FROM [${env.schema}].t"] {
                    assert!(fill(sql, v, kind).is_err(), "{kind:?} {sql} {v:?}");
                }
            }
            assert_eq!(fill("SELECT * FROM \"${env.schema}\".t", "My-Data 1", kind).unwrap(), "SELECT * FROM \"My-Data 1\".t");
        }
        assert!(fill("SELECT ${secret.x}", "a", DbKind::Oracle).unwrap_err().contains("only"));
        assert!(fill("SELECT ${env.nope}", "a", DbKind::Oracle).unwrap_err().contains("${env.nope}"));
        assert!(fill("SELECT ${what}", "a", DbKind::Oracle).unwrap_err().contains("${what}"));
        assert!(fill("SELECT ${env.schema", "a", DbKind::Oracle).unwrap_err().contains("${env.schema"));
    }

    #[test]
    fn each_database_has_its_own_names() {
        for kind in ALL {
            let hash = [DbKind::SqlServer, DbKind::Oracle, DbKind::Db2].contains(&kind);
            assert_eq!(fill("SELECT * FROM ${env.schema}", "a#b", kind).is_ok(), hash, "{kind:?}");
            assert_eq!(fill("SELECT * FROM [${env.schema}]", "a b", kind).is_ok(), kind == DbKind::SqlServer, "{kind:?}");
            assert_eq!(fill("SELECT * FROM `${env.schema}`", "a b", kind).is_ok(), kind == DbKind::MySql, "{kind:?}");
            assert_eq!(fill("SELECT * FROM ${env.schema}", "sales..account", kind).is_ok(), kind == DbKind::SqlServer, "{kind:?}");
        }
    }

    #[test]
    fn a_parser_can_read_it() {
        for (sql, want) in [
            ("SELECT * FROM ${env.schema}.account a", "SELECT * FROM \"${env.schema}\".account a"),
            ("SELECT * FROM dw.acct_${param.a}_${param.b}x, y", "SELECT * FROM dw.\"acct_${param.a}_${param.b}x\", y"),
            ("SELECT * FROM ${env.a}${env.b}", "SELECT * FROM \"${env.a}${env.b}\""),
            ("SELECT * FROM ${env.a}.${env.b}", "SELECT * FROM \"${env.a}\".\"${env.b}\""),
            ("SELECT '${env.a}' FROM \"${env.b}\".t", "SELECT '${env.a}' FROM \"${env.b}\".t"),
            ("SELECT 1", "SELECT 1"),
        ] {
            assert_eq!(readable(sql), want);
        }
    }
}
