//! `run_if`: should a job run at all this time? Written in SQL, as in pipelines. The names are
//! `when` (which start this is), `param.<name>`, `schedule.<name>`, and `<job>.status` and
//! `<job>.rows` of a job it waits for.

use std::sync::LazyLock;

use anyhow::{bail, Result};
use regex::Regex;

use crate::def::{Job, Schedule, VARIABLES};

static NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"'(?:[^']|'')*'|"[^"]*"|\b([A-Za-z_]\w*)\.([A-Za-z_]\w*)\b"#).expect("valid"));

/// `when` on its own is the id of the start; in `CASE WHEN` it is not followed by a comparison.
static WHEN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"'(?:[^']|'')*'|"[^"]*"|(^|[^\w.])when(\s*(?:==?|<>|!=)|\s+(?i:not\s+in|in|not\s+like|like)\b)"#).expect("valid")
});
static COMPARED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|[^\w.])when\s*(?:(?:==?|<>|!=)\s*'([^']*)'|(?i:not\s+in|in)\s*\(([^)]*)\))").expect("valid")
});

/// `when` written like the other names.
fn long(text: &str) -> String {
    let out = WHEN.replace_all(text, |c: &regex::Captures| match (c.get(1), c.get(2)) {
        (Some(a), Some(b)) => format!("{}schedule.when{}", a.as_str(), b.as_str()),
        _ => c[0].to_string(),
    });
    out.into_owned()
}

/// Every `a.b` outside quotes, in order.
pub fn names(text: &str) -> Vec<(&str, &str)> {
    let found = NAME.captures_iter(text).filter_map(|c| Some((c.get(1)?.as_str(), c.get(2)?.as_str())));
    found.collect()
}

/// Can the names stand for something? Whether a parameter exists is only known with the project.
pub fn check(s: &Schedule, j: &Job, text: &str) -> Result<()> {
    let ids: Vec<&str> = s.whens.iter().map(|w| w.id.as_str()).chain([s.slot.when.as_str()]).filter(|i| !i.is_empty()).collect();
    for c in COMPARED.captures_iter(text) {
        let all = c.get(1).or(c.get(2)).map_or("", |m| m.as_str());
        for id in all.split(',').map(|x| x.trim().trim_matches('\'')) {
            if !ids.contains(&id) {
                let known = if ids.is_empty() { "this schedule has no when blocks".to_string() } else { format!("it can be {}", ids.join(", ")) };
                bail!("run_if uses the when “{id}”, which does not exist; {known}");
            }
        }
    }
    let text = &long(text);
    for (a, b) in names(text) {
        match a {
            "param" => {}
            "schedule" if b == "when" || VARIABLES.contains(&b) => {}
            "schedule" => bail!("run_if does not know schedule.{b}; it can be {}", VARIABLES.join(", ")),
            _ if s.job(a).is_none() => {
                bail!("run_if does not know “{a}.{b}”. It can use when, param.name, or status and rows of an earlier job")
            }
            _ if !j.after.iter().any(|x| x == a) => bail!("run_if uses the result of “{a}”; add \"{a}\" to after"),
            _ if j.after_any => {
                bail!("run_if cannot use “{a}.{b}” with after = {{ any = … }}: that job may still be running when this one starts")
            }
            _ if !["status", "rows"].contains(&b) => bail!("run_if does not know “{a}.{b}”; a job has only status and rows"),
            _ => {}
        }
    }
    Ok(())
}

/// Does the job want to know how `job` ended, even when it failed?
pub fn asks_status(text: &str, job: &str) -> bool {
    names(text).contains(&(job, "status"))
}

/// Put the values in and work it out. Also gives the values, for the record.
pub fn evaluate(text: &str, value: impl Fn(&str, &str) -> Option<String>) -> Result<(bool, String)> {
    let mut used: Vec<String> = Vec::new();
    let mut missing = None;
    let whole = long(text);
    let sql = NAME.replace_all(&whole, |c: &regex::Captures| {
        let (Some(a), Some(b)) = (c.get(1), c.get(2)) else { return c[0].to_string() };
        let Some(v) = value(a.as_str(), b.as_str()) else {
            missing = Some(c[0].to_string());
            return String::new();
        };
        let name = if &c[0] == "schedule.when" { "when" } else { &c[0] };
        let shown = format!("{name}={v}");
        if !used.contains(&shown) {
            used.push(shown);
        }
        // `01` is a code, `1` may be compared with numbers.
        let number = v.parse::<i64>().is_ok_and(|n| n.to_string() == v);
        if number { v } else { format!("'{}'", v.replace('\'', "''")) }
    });
    if let Some(m) = missing {
        bail!("run_if uses {m}, which has no value");
    }
    match engine::is_true(&sql) {
        Ok(yes) => Ok((yes, used.join(", "))),
        Err(e) => bail!("run_if “{text}” is wrong: {e:#}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conditions_are_plain_sql() {
        let value = |a: &str, b: &str| {
            Some(match (a, b) {
                ("param", "report") => "monthly".to_string(),
                ("param", "n") => "10".into(),
                ("param", "code") => "01".into(),
                ("load", "rows") => "0".into(),
                ("load", "status") => "failed".into(),
                ("schedule", "when") => "monthly".into(),
                ("schedule", "biz_date") => "2026-12-30".into(),
                _ => return None,
            })
        };
        let is = |t: &str| evaluate(t, value).unwrap().0;
        assert!(is("param.report = 'monthly'") && is("param.report == 'monthly'") && !is("param.report <> 'monthly'"));
        assert!(is("param.n > 9") && is("param.n = '10'") && is("param.code = '01'") && is("param.n IN ('10', '20')"));
        assert!(!is("load.rows > 0") && is("load.status IN ('failed', 'skipped')"));
        assert!(is("schedule.biz_date >= '2026-12-01' AND NOT (param.report = 'pre')"));
        assert!(is("when = 'monthly'") && is("(when == 'monthly')") && !is("when IN ('pre')") && is("when<>'pre'"));
        assert!(is("CASE WHEN param.n = 10 THEN true ELSE false END") && is("'when = 1' = 'when = 1'"));
        assert!(is("'param.x' = 'param.x'") && !is("NULL"));
        assert_eq!(evaluate("param.n > 9 OR param.n = 3", value).unwrap().1, "param.n=10");
        for bad in ["param.none = 1", "report = 'x'", "param.report =", "1 + 1", "param.report = 'a'; DROP TABLE x"] {
            assert!(evaluate(bad, value).is_err(), "{bad}");
        }
    }
}
