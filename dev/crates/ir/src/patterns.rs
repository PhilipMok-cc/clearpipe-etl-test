//! Finds mistakes in the regular expressions of SQL texts, and in the paths of `json_get` and
//! `xml_get`, before anything runs. DataFusion only reads a pattern when rows reach it, and then
//! names neither the setting nor a way out.

use regex::Regex;

use crate::compiler::{invalid, PipelineIR, StageKind};
use crate::fn_inline::{is_ident_continue, is_ident_start, parse_call_args};
use crate::tree::value_path;
use crate::IrError;

/// The functions with a pattern as their second argument, and where their flags are.
const FUNCTIONS: &[(&str, usize)] =
    &[("regexp_like", 2), ("regexp_match", 2), ("regexp_replace", 3), ("regexp_count", 3), ("regexp_instr", 5)];

/// Check the patterns in all the SQL that ClearPipe itself computes. SQL for a database is left to
/// that database, which has rules of its own. Format files are checked when they are read.
pub(crate) fn check_patterns(ir: &PipelineIR) -> Result<(), IrError> {
    for id in &ir.topo_order {
        let Some(stage) = ir.stages.get(id) else { continue };
        let check = |at: &str, sql: &str| check_sql(sql).map_err(|m| invalid(id, &format!("{at}: {m}")));
        match &stage.kind {
            StageKind::TransformMap { stage_vars, outputs, .. } => {
                for (name, sql) in stage_vars {
                    check(&format!("stage_vars '{name}'"), sql)?;
                }
                for o in outputs {
                    if let Some(sql) = &o.when {
                        check(&format!("'when' of output '{}'", o.port), sql)?;
                    }
                    for row in &o.mapping {
                        check(&format!("column '{}' of output '{}'", row.target, o.port), &row.expr)?;
                    }
                }
            }
            StageKind::TransformJoin { steps, .. } => {
                for s in steps {
                    check("'right_filter'", s.right_filter.as_deref().unwrap_or_default())?;
                }
            }
            StageKind::TransformLookup { steps, .. } => {
                for s in steps {
                    check("'ref_filter'", s.ref_filter.as_deref().unwrap_or_default())?;
                }
            }
            StageKind::SinkDb { delete_when: Some(sql), .. } => check("'delete_when'", sql)?,
            StageKind::TransformSql { compiled_sql, .. } => check("'sql'", compiled_sql)?,
            _ => {}
        }
    }
    Ok(())
}

/// Check the patterns that are written out in `sql`; one that comes from a column or a parameter is
/// only known when the pipeline runs.
pub(crate) fn check_sql(sql: &str) -> Result<(), String> {
    let mut i = 0;
    while let Some(ch) = sql[i..].chars().next() {
        let rest = &sql[i..];
        i += match ch {
            '\'' | '"' => quoted_len(rest),
            '-' if rest.starts_with("--") => rest.find('\n').unwrap_or(rest.len()),
            '/' if rest.starts_with("/*") => rest.find("*/").map_or(rest.len(), |n| n + 2),
            // `~~` is another way to write LIKE.
            '~' if rest.starts_with("~~") => 2,
            '~' => {
                let len = if rest.starts_with("~*") { 2 } else { 1 };
                let after = rest[len..].trim_start();
                if after.starts_with('\'') {
                    if let Some(p) = literal(&after[..quoted_len(after)]) {
                        compiles("~", &p, "")?;
                    }
                }
                len
            }
            c if is_ident_start(c) => {
                let len = rest.find(|c| !is_ident_continue(c)).unwrap_or(rest.len());
                let call = len + rest[len..].len() - rest[len..].trim_start().len();
                let name = rest[..len].to_ascii_lowercase();
                let tree = ["json_get", "xml_get"].contains(&name.as_str());
                if tree && rest[call..].starts_with('(') {
                    let args = parse_call_args(rest, call).map(|(a, _)| a).unwrap_or_default();
                    if let Some(path) = args.get(1).and_then(|a| literal(a)) {
                        value_path(name == "xml_get", &path).map_err(|m| format!("the path of {name}: {m}"))?;
                    }
                }
                let known = FUNCTIONS.iter().find(|(f, _)| *f == name);
                if let Some((_, flags)) = known.filter(|_| rest[call..].starts_with('(')) {
                    // The parser of the SQL says it better when a bracket is missing.
                    let args = parse_call_args(rest, call).map(|(a, _)| a).unwrap_or_default();
                    let text = |n: usize| args.get(n).and_then(|a| literal(a));
                    if let Some(p) = text(1) {
                        compiles(&name, &p, &text(*flags).unwrap_or_default())?;
                    }
                }
                len
            }
            c => c.len_utf8(),
        };
    }
    Ok(())
}

/// The length of the text in quotes at the start of `s`.
fn quoted_len(s: &str) -> usize {
    let quote = &s[..1];
    let mut end = 1;
    while let Some(n) = s[end..].find(quote) {
        end += n + 1;
        if !s[end..].starts_with(quote) {
            return end;
        }
        end += 1;
    }
    s.len()
}

/// The value of `arg` when it is one text in single quotes and nothing else.
fn literal(arg: &str) -> Option<String> {
    let whole = arg.len() > 1 && arg.starts_with('\'') && arg.ends_with('\'') && quoted_len(arg) == arg.len();
    whole.then(|| arg[1..arg.len() - 1].replace("''", "'"))
}

fn compiles(function: &str, pattern: &str, flags: &str) -> Result<(), String> {
    if flags.contains('g') && function != "regexp_replace" {
        return Err(format!("the flag 'g' (all matches) is for regexp_replace only, not for {function}; leave it out"));
    }
    let flags = flags.replace('g', "");
    if !flags.is_empty() && Regex::new(&format!("(?{flags})")).is_err() {
        return Err(format!("'{flags}' is not a flag of {function}; use 'i' to ignore upper and lower case"));
    }
    match advanced(pattern, &flags)? {
        Some(_) if ["regexp_count", "regexp_instr"].contains(&function) => {
            Err(format!("{function} cannot use \\1, (?=…), (?!…), (?<=…) or (?<!…) in '{pattern}'; use regexp_like, regexp_match or regexp_replace"))
        }
        _ => Ok(()),
    }
}

/// The pattern for an engine that goes back over the text, when it needs one: it has `\1` or looks
/// around, as in `(?!…)`. `None` for any other pattern; those are faster without.
pub fn advanced(pattern: &str, flags: &str) -> Result<Option<fancy_regex::Regex>, String> {
    let wrong = |why: &str| format!("the regular expression '{pattern}' cannot be used: {why}");
    let Err(e) = Regex::new(pattern) else { return Ok(None) };
    let e = e.to_string();
    let why = e.rsplit("error: ").next().unwrap_or(&e).trim();
    if !why.starts_with("look-around") && !why.starts_with("backreferences") {
        return Err(wrong(why));
    }
    let whole = if flags.is_empty() { pattern.to_string() } else { format!("(?{flags}){pattern}") };
    fancy_regex::Regex::new(&whole).map(Some).map_err(|e| wrong(&e.to_string()))
}

/// Whether [`advanced`] is worth asking: most patterns can be told apart at a glance.
pub fn may_be_advanced(pattern: &str) -> bool {
    let around = ["(?=", "(?!", "(?<=", "(?<!"].iter().any(|p| pattern.contains(p));
    around || pattern.as_bytes().windows(2).any(|w| w[0] == b'\\' && w[1].is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::check_sql;

    #[test]
    fn good_patterns_pass() {
        for sql in [
            r"regexp_like(s, '^(HK|KLN)\d+$', 'i')",
            r"regexp_replace(s, '(\p{Han}+)', '\1!', 'gi') = 'x'",
            r"regexp_like(s, '(\d)\1{3}') and regexp_like(s, '^(?!AB)', 'i') and s !~ '(?<=A)B(?=C)|(?<!A)C'",
            "s ~ '^a' or s !~* 'b' or s ~~ '[%'",
            // Not patterns, or not known yet.
            "concat('regexp_like(s, ''['')', \"~ '['\") -- s ~ '['\n /* regexp_like(s, '[') */",
            "regexp_like(s, '[' || p) and regexp_like(s, $p) and regexp_like('[', s) and regexp_like",
            "json_get(s, 'a/b') = xml_get(s, 'a/@b') or json_get(s, p) = 'json_get(s, ''$.a'')'",
            "陳 ~ '大' and regexp_like(s, 'it''s (a|b)')",
        ] {
            assert_eq!(check_sql(sql), Ok(()), "{sql}");
        }
    }

    #[test]
    fn mistakes_are_named() {
        for (sql, want) in [
            ("a = 1 and REGEXP_LIKE (s, '[A-Z')", "'[A-Z' cannot be used: unclosed character class"),
            ("coalesce(regexp_replace(upper(s), '(', ''), 'x')", "'(' cannot be used: unclosed group"),
            ("s !~* '[a'", "unclosed character class"),
            ("s ~ '[a'", "unclosed character class"),
            ("regexp_like(s, '^(?!AB')", "'^(?!AB' cannot be used"),
            (r"regexp_like(s, '(a)\2')", "Invalid back reference to group 2"),
            (r"regexp_count(s, '(a)\1') > 1", "regexp_count cannot use"),
            ("upper(JSON_GET (s, '$.a'))", "the path of json_get: '$.a': write the names"),
            ("json_get(s, 'a[0]')", "leave out [ ]"),
            ("xml_get(json_get(s, 'x'), '@id')", "the path of xml_get"),
            ("regexp_like(s, 'a', 'g')", "for regexp_replace only"),
            ("regexp_match(s, 'a', 'z')", "'z' is not a flag"),
            ("regexp_replace(regexp_replace(s, 'a', ''), 'b', '') = '' or regexp_count(s, '*') > 1", "'*' cannot be used"),
        ] {
            let e = check_sql(sql).expect_err(sql);
            assert!(e.contains(want), "{sql}: {e}");
        }
    }
}
