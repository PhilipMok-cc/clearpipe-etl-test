//! Names in databases that keep `customer` as `CUSTOMER`: Oracle and Db2. In a pipeline they are
//! lower case, so that nobody has to write `"CUSTOMER_ID"` in quotes everywhere.

use crate::db::creates_procedure;

/// `customer` as `"CUSTOMER"`; a name written in double quotes stays as it is.
pub(crate) fn quote(ident: &str) -> String {
    match ident.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        Some(exact) if !exact.is_empty() => quote_exact(exact),
        _ => quote_exact(&ident.to_uppercase()),
    }
}

pub(crate) fn quote_exact(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The name as the catalog has it.
pub(crate) fn stored(ident: &str) -> String {
    let q = quote(ident);
    q[1..q.len() - 1].replace("\"\"", "\"")
}

/// The reverse of [`stored`].
pub(crate) fn named(stored: &str) -> String {
    match stored.to_uppercase() == stored {
        true => stored.to_lowercase(),
        false => quote_exact(stored),
    }
}

/// The name a column gets in a pipeline.
pub(crate) fn shown(name: &str) -> String {
    match name.chars().any(char::is_lowercase) {
        true => name.to_string(),
        false => name.to_lowercase(),
    }
}

/// The reverse of [`shown`], in quotes. A column that is `abc` in small letters in the database has
/// the same name in a pipeline as `ABC`, which is much more common.
pub(crate) fn quote_shown(name: &str) -> String {
    match name.chars().any(char::is_lowercase) && name.chars().any(char::is_uppercase) {
        true => quote_exact(name),
        false => quote_exact(&name.to_uppercase()),
    }
}

pub(crate) fn same(a: &str, b: &str) -> bool {
    a == b || a.to_uppercase() == b.to_uppercase()
}

pub(crate) fn select_all(table: &str) -> String {
    let parts: Vec<String> = table.split('.').map(quote).collect();
    format!("SELECT * FROM {}", parts.join("."))
}

/// `schema.table` as the catalog has it.
pub(crate) fn split_table(table: &str) -> (Option<String>, String) {
    match table.split_once('.') {
        Some((s, t)) => (Some(stored(s)), stored(t)),
        None => (None, stored(table)),
    }
}

/// The statements in `sql` and the first words of each, in capitals. These servers take one at a
/// time. A block or the body of a procedure is one statement.
pub(crate) fn split(sql: &str) -> Vec<(&str, String)> {
    let mut out = Vec::new();
    let (mut from, mut at) = (0, 0);
    // The statement so far, without comments and quoted parts.
    let mut plain = String::new();
    while let Some(c) = sql[at..].chars().next() {
        let rest = &sql[at..];
        let until = |end: &str, skip: usize| rest[skip..].find(end).map_or(rest.len(), |i| skip + i + end.len());
        let step = match c {
            '\'' | '"' => until(&c.to_string(), 1),
            '-' if rest.starts_with("--") => until("\n", 2),
            '/' if rest.starts_with("/*") => until("*/", 2),
            _ => c.len_utf8(),
        };
        if c == ';' && !is_block(&plain) {
            out.push((&sql[from..at], head(&plain)));
            from = at + 1;
            plain.clear();
        } else if step == c.len_utf8() {
            plain.push(c);
        } else {
            plain.push_str(if c == '-' || c == '/' { " " } else { " ? " });
        }
        at += step;
    }
    out.push((&sql[from..], head(&plain)));
    out.retain(|(_, h)| !h.is_empty());
    out
}

fn head(plain: &str) -> String {
    plain.split_whitespace().take(5).collect::<Vec<_>>().join(" ").to_ascii_uppercase()
}

/// Whether the statement that starts with these words is a block, or creates a procedure.
pub(crate) fn is_block(start: &str) -> bool {
    let h = head(start);
    let first = h.split(' ').next().unwrap_or_default();
    first == "BEGIN" || (first == "DECLARE" && !h.starts_with("DECLARE GLOBAL")) || creates_procedure(&h)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statements_are_split_outside_quotes_and_blocks() {
        let parts = |sql| split(sql).into_iter().map(|(s, _)| s.trim()).collect::<Vec<_>>();
        assert_eq!(parts("INSERT INTO a VALUES ('x;''y'); -- it's; \n DELETE FROM \"b;\" ;"), ["INSERT INTO a VALUES ('x;''y')", "-- it's; \n DELETE FROM \"b;\""]);
        assert_eq!(parts("/* go; */ begin a; b; end;"), ["/* go; */ begin a; b; end;"]);
        assert_eq!(parts("create or replace procedure p as begin a; end;").len(), 1);
        assert_eq!(parts("declare global temporary table t (a int); insert into t values 1").len(), 2);
        assert_eq!(parts("DROP PROCEDURE p; DELETE FROM a").len(), 2);
    }

    #[test]
    fn names() {
        assert_eq!(quote("Customer"), "\"CUSTOMER\"");
        assert_eq!(quote("\"Mixed\""), "\"Mixed\"");
        assert_eq!((shown("ORDER_ID"), shown("orderId")), ("order_id".to_string(), "orderId".to_string()));
        assert_eq!(["order_id", "Order Id", "日期"].map(quote_shown), ["\"ORDER_ID\"", "\"Order Id\"", "\"日期\""]);
        assert_eq!(split_table("dw.\"Fact\""), (Some("DW".to_string()), "Fact".to_string()));
        assert_eq!(select_all("dw.fact"), "SELECT * FROM \"DW\".\"FACT\"");
    }
}
