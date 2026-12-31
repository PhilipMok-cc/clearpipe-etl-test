use std::cmp::Ordering;

use crate::fn_inline::{is_ident_continue, is_ident_start};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Lt,
    Le,
    Gt,
    Ge,
    Eq,
    Ne,
}

impl CmpOp {
    fn as_str(self) -> &'static str {
        match self {
            Self::Lt => "<",
            Self::Le => "<=",
            Self::Gt => ">",
            Self::Ge => ">=",
            Self::Eq => "=",
            Self::Ne => "!=",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldRef {
    Score,
    ColName(String),
    ColIdx(usize),
}

/// Exact decimal literal or cell: `mantissa * 10^-scale`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Num {
    pub mantissa: i128,
    pub scale: i8,
}

impl Num {
    pub fn cmp_exact(self, other: Num) -> Ordering {
        let up = |v: i128, by: i8| 10i128.checked_pow(by as u32).and_then(|m| v.checked_mul(m));
        // A side that overflows i128 while being scaled up is larger in magnitude than the other.
        if self.scale < other.scale {
            match up(self.mantissa, other.scale - self.scale) {
                Some(v) => v.cmp(&other.mantissa),
                None => self.mantissa.cmp(&0),
            }
        } else {
            match up(other.mantissa, self.scale - other.scale) {
                Some(v) => self.mantissa.cmp(&v),
                None => 0.cmp(&other.mantissa),
            }
        }
    }

    pub fn to_f64(self) -> f64 {
        self.mantissa as f64 / 10f64.powi(self.scale as i32)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pred {
    Always,
    And(Box<Pred>, Box<Pred>),
    Or(Box<Pred>, Box<Pred>),
    Not(Box<Pred>),
    IsNull(FieldRef),
    IsNotNull(FieldRef),
    CmpNum {
        field: FieldRef,
        op: CmpOp,
        rhs: Num,
    },
    CmpStr {
        field: FieldRef,
        eq: bool,
        rhs: String,
    },
    InStr {
        field: FieldRef,
        negated: bool,
        values: Vec<String>,
    },
}

impl Pred {
    /// Collect column names referenced by this predicate, excluding `$score`.
    pub fn referenced_columns<'a>(&'a self, out: &mut Vec<&'a str>) {
        match self {
            Self::Always => {}
            Self::And(a, b) | Self::Or(a, b) => {
                a.referenced_columns(out);
                b.referenced_columns(out);
            }
            Self::Not(a) => a.referenced_columns(out),
            Self::IsNull(f)
            | Self::IsNotNull(f)
            | Self::CmpNum { field: f, .. }
            | Self::CmpStr { field: f, .. }
            | Self::InStr { field: f, .. } => {
                if let FieldRef::ColName(name) = f {
                    out.push(name.as_str());
                }
            }
        }
    }
}

pub const WHEN_SYNTAX_HELP: &str = "allowed: col (=, !=, <>, <, <=, >, >=) number, \
    col (=, !=, <>) 'text' or true/false, col [NOT] IN ('a', 'b'), col IS [NOT] NULL, $score, \
    combined with AND, OR, NOT, (...), or OTHERWISE. \
    For calculations or comparing two columns, compute a column first with transform.map";

pub fn format_when_error(state: &str, when: &str, reason: &str) -> String {
    format!("FSM state '{state}' invalid when '{when}': {reason}. {WHEN_SYNTAX_HELP}")
}

/// Shared predicate parser used at both compile time (`ir`) and runtime (`operators`).
pub fn parse_pred(raw: &str) -> Result<Pred, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("OTHERWISE")
        || trimmed.eq_ignore_ascii_case("TRUE")
        || trimmed == "*"
    {
        return Ok(Pred::Always);
    }
    let mut p = Parser { src: trimmed, pos: 0 };
    let pred = p.parse_or()?;
    p.skip_ws();
    if !p.is_eof() {
        return Err(format!("unexpected '{}'", p.rest_snippet()));
    }
    Ok(pred)
}

struct Parser<'a> {
    src: &'a str,
    pos: usize,
}

impl<'a> Parser<'a> {
    fn rest(&self) -> &'a str {
        &self.src[self.pos..]
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.src.len()
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn skip_ws(&mut self) {
        while let Some(ch) = self.peek() {
            if ch.is_whitespace() {
                self.pos += ch.len_utf8();
            } else {
                break;
            }
        }
    }

    fn rest_snippet(&self) -> String {
        self.rest().chars().take(24).collect()
    }

    fn eat_keyword(&mut self, kw: &str) -> bool {
        self.skip_ws();
        let rest = self.rest();
        if rest.len() < kw.len() || !rest.is_char_boundary(kw.len()) {
            return false;
        }
        if !rest[..kw.len()].eq_ignore_ascii_case(kw) {
            return false;
        }
        // Require a word boundary so column names like `order_id` or `note` are not split.
        if let Some(next) = rest[kw.len()..].chars().next() {
            if is_ident_continue(next) {
                return false;
            }
        }
        self.pos += kw.len();
        true
    }

    fn parse_or(&mut self) -> Result<Pred, String> {
        let mut lhs = self.parse_and()?;
        while self.eat_keyword("OR") {
            let rhs = self.parse_and()?;
            lhs = Pred::Or(Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_and(&mut self) -> Result<Pred, String> {
        let mut lhs = self.parse_not()?;
        while self.eat_keyword("AND") {
            let rhs = self.parse_not()?;
            lhs = Pred::And(Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_not(&mut self) -> Result<Pred, String> {
        if self.eat_keyword("NOT") {
            return Ok(Pred::Not(Box::new(self.parse_not()?)));
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<Pred, String> {
        self.skip_ws();
        if self.peek() == Some('(') {
            self.pos += 1;
            let inner = self.parse_or()?;
            self.skip_ws();
            if self.peek() != Some(')') {
                return Err("unclosed '('".to_string());
            }
            self.pos += 1;
            return Ok(inner);
        }
        self.parse_comparison()
    }

    fn parse_comparison(&mut self) -> Result<Pred, String> {
        let field = self.parse_field()?;
        self.skip_ws();

        if self.eat_keyword("IS") {
            let negated = self.eat_keyword("NOT");
            if !self.eat_keyword("NULL") {
                return Err(format!(
                    "expected NULL after IS{} near '{}'",
                    if negated { " NOT" } else { "" },
                    self.rest_snippet()
                ));
            }
            return Ok(if negated {
                Pred::IsNotNull(field)
            } else {
                Pred::IsNull(field)
            });
        }

        if self.eat_keyword("NOT") {
            if self.eat_keyword("IN") {
                let values = self.parse_in_list()?;
                return Ok(Pred::InStr {
                    field,
                    negated: true,
                    values,
                });
            }
            return Err(format!("expected IN after NOT near '{}'", self.rest_snippet()));
        }

        if self.eat_keyword("IN") {
            let values = self.parse_in_list()?;
            return Ok(Pred::InStr {
                field,
                negated: false,
                values,
            });
        }

        let op = self.parse_cmp_op()?;
        self.skip_ws();

        if self.peek() == Some('\'') {
            let rhs = self.parse_quoted_str()?;
            if !matches!(op, CmpOp::Eq | CmpOp::Ne) {
                return Err(format!(
                    "string comparison only supports =, !=, <> (not '{}')",
                    op.as_str()
                ));
            }
            return Ok(Pred::CmpStr {
                field,
                eq: matches!(op, CmpOp::Eq),
                rhs,
            });
        }

        if let Some(b) = self.eat_bool() {
            if !matches!(op, CmpOp::Eq | CmpOp::Ne) {
                return Err(format!(
                    "boolean comparison only supports =, !=, <> (not '{}')",
                    op.as_str()
                ));
            }
            // Match existing 1/0 numeric semantics on boolean and integer columns.
            return Ok(Pred::CmpNum {
                field,
                op,
                rhs: Num {
                    mantissa: i128::from(b),
                    scale: 0,
                },
            });
        }

        let rhs = self.parse_num(op)?;
        Ok(Pred::CmpNum { field, op, rhs })
    }

    fn parse_field(&mut self) -> Result<FieldRef, String> {
        self.skip_ws();
        let start = self.pos;
        if self.peek() == Some('$') {
            self.pos += 1;
            while let Some(ch) = self.peek() {
                if is_ident_continue(ch) {
                    self.pos += ch.len_utf8();
                } else {
                    break;
                }
            }
            let ident = &self.src[start..self.pos];
            if ident.eq_ignore_ascii_case("$score") {
                return Ok(FieldRef::Score);
            }
            return Err(format!("unknown variable '{ident}' (only $score is supported)"));
        }
        match self.peek() {
            Some(ch) if is_ident_start(ch) => {
                self.pos += ch.len_utf8();
                while let Some(c) = self.peek() {
                    if is_ident_continue(c) {
                        self.pos += c.len_utf8();
                    } else {
                        break;
                    }
                }
                Ok(FieldRef::ColName(self.src[start..self.pos].to_string()))
            }
            Some(_) => Err(format!("expected a column name before '{}'", self.rest_snippet())),
            None => Err("expected a column name".to_string()),
        }
    }

    fn parse_cmp_op(&mut self) -> Result<CmpOp, String> {
        self.skip_ws();
        let rest = self.rest();
        for (sym, op) in [
            ("<=", CmpOp::Le),
            (">=", CmpOp::Ge),
            ("<>", CmpOp::Ne),
            ("!=", CmpOp::Ne),
            ("==", CmpOp::Eq),
            ("<", CmpOp::Lt),
            (">", CmpOp::Gt),
            ("=", CmpOp::Eq),
        ] {
            if rest.starts_with(sym) {
                self.pos += sym.len();
                return Ok(op);
            }
        }
        if self.is_eof() {
            return Err(
                "expected a comparison operator (=, !=, <>, <, <=, >, >=, IN, IS NULL)".to_string(),
            );
        }
        if let Some(ch) = self.peek() {
            if is_ident_start(ch) {
                let start = self.pos;
                let mut end = start + ch.len_utf8();
                while let Some(c) = self.src[end..].chars().next() {
                    if is_ident_continue(c) {
                        end += c.len_utf8();
                    } else {
                        break;
                    }
                }
                return Err(format!("unsupported operator '{}'", &self.src[start..end]));
            }
        }
        Err(format!(
            "unexpected '{}' (expected =, !=, <>, <, <=, >, >=, IN, or IS NULL)",
            self.rest_snippet()
        ))
    }

    fn parse_quoted_str(&mut self) -> Result<String, String> {
        debug_assert_eq!(self.peek(), Some('\''));
        self.pos += 1;
        let mut out = String::new();
        while let Some(ch) = self.peek() {
            self.pos += ch.len_utf8();
            if ch == '\'' {
                if self.peek() == Some('\'') {
                    // SQL-style escaped single quote `''` stays inside the literal.
                    self.pos += 1;
                    out.push('\'');
                } else {
                    return Ok(out);
                }
            } else {
                out.push(ch);
            }
        }
        Err("unclosed single-quoted string".to_string())
    }

    fn eat_bool(&mut self) -> Option<bool> {
        if self.eat_keyword("TRUE") {
            Some(true)
        } else if self.eat_keyword("FALSE") {
            Some(false)
        } else {
            None
        }
    }

    fn parse_num(&mut self, op: CmpOp) -> Result<Num, String> {
        self.skip_ws();
        let start = self.pos;
        if self.is_eof() {
            return Err(format!("expected a literal value after '{}'", op.as_str()));
        }
        let mut end = start;
        while let Some(ch) = self.src[end..].chars().next() {
            if ch.is_whitespace() || ch == ')' || ch == '(' {
                break;
            }
            end += ch.len_utf8();
        }
        let token = &self.src[start..end];
        if token.is_empty() {
            return Err(format!(
                "expected a literal value after '{}' near '{}'",
                op.as_str(),
                self.rest_snippet()
            ));
        }
        if token.eq_ignore_ascii_case("NULL") {
            return Err("use IS NULL or IS NOT NULL instead of comparing with NULL".to_string());
        }
        let num = parse_decimal_literal(token).ok_or_else(|| {
            format!(
                "expected a number, 'text', or true/false after '{}', got '{token}'",
                op.as_str()
            )
        })?;
        self.pos = end;
        Ok(num)
    }

    fn parse_in_list(&mut self) -> Result<Vec<String>, String> {
        self.skip_ws();
        if self.peek() != Some('(') {
            return Err("IN list must start with '('".to_string());
        }
        self.pos += 1;
        let mut values = Vec::new();
        loop {
            self.skip_ws();
            match self.peek() {
                None => return Err("unclosed '(' in IN list".to_string()),
                Some(')') if values.is_empty() => return Err("IN list cannot be empty".to_string()),
                Some(')') => return Err("trailing ',' in IN list".to_string()),
                Some(',') => return Err("empty item in IN list".to_string()),
                Some('\'') => {
                    values.push(self.parse_quoted_str()?);
                }
                Some(_) => {
                    // Keep supporting unquoted items (e.g. `code IN (A, B)` or `tier IN (1, 2)`).
                    let start = self.pos;
                    while let Some(ch) = self.peek() {
                        if ch == ',' || ch == ')' {
                            break;
                        }
                        if ch == '\'' || ch == '(' {
                            return Err(format!("unexpected '{ch}' in unquoted IN list item"));
                        }
                        self.pos += ch.len_utf8();
                    }
                    let item = self.src[start..self.pos].trim();
                    if item.is_empty() {
                        return Err("empty item in IN list".to_string());
                    }
                    values.push(item.to_string());
                }
            }
            self.skip_ws();
            match self.peek() {
                Some(',') => {
                    self.pos += 1;
                }
                Some(')') => {
                    self.pos += 1;
                    return Ok(values);
                }
                Some(_) => {
                    return Err(format!(
                        "expected ',' or ')' in IN list before '{}'",
                        self.rest_snippet()
                    ));
                }
                None => return Err("unclosed '(' in IN list".to_string()),
            }
        }
    }
}

fn parse_decimal_literal(raw: &str) -> Option<Num> {
    let (neg, unsigned) = match raw.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, raw.strip_prefix('+').unwrap_or(raw)),
    };
    let (int_p, frac_p) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if !int_p.bytes().all(|b| b.is_ascii_digit()) || !frac_p.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if (int_p.is_empty() && frac_p.is_empty()) || frac_p.len() > 37 {
        return None;
    }
    let digits = format!("{int_p}{frac_p}");
    let val: i128 = digits.parse().ok()?;
    let mantissa = if neg { val.checked_neg()? } else { val };
    Some(Num {
        mantissa,
        scale: frac_p.len() as i8,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_fallbacks_booleans_and_quoted_text() {
        for raw in ["", "OTHERWISE", "otherwise", "TRUE", "true", "True", "*"] {
            assert_eq!(parse_pred(raw).unwrap(), Pred::Always, "{raw}");
        }

        assert_eq!(
            parse_pred("x = true").unwrap(),
            Pred::CmpNum {
                field: FieldRef::ColName("x".into()),
                op: CmpOp::Eq,
                rhs: Num { mantissa: 1, scale: 0 },
            }
        );
        assert_eq!(
            parse_pred("x = FALSE").unwrap(),
            Pred::CmpNum {
                field: FieldRef::ColName("x".into()),
                op: CmpOp::Eq,
                rhs: Num { mantissa: 0, scale: 0 },
            }
        );
        assert_eq!(
            parse_pred("x != True").unwrap(),
            Pred::CmpNum {
                field: FieldRef::ColName("x".into()),
                op: CmpOp::Ne,
                rhs: Num { mantissa: 1, scale: 0 },
            }
        );
        assert_eq!(
            parse_pred("x <> false").unwrap(),
            Pred::CmpNum {
                field: FieldRef::ColName("x".into()),
                op: CmpOp::Ne,
                rhs: Num { mantissa: 0, scale: 0 },
            }
        );

        for (raw, want) in [
            ("t = 'a<=b'", "a<=b"),
            ("t = 'O''K'", "O'K"),
            ("t = ''", ""),
            ("t = ''''", "'"),
            ("t = 'a AND b OR c'", "a AND b OR c"),
            ("t = 'x IS NULL'", "x IS NULL"),
            ("t = 'x IN (1, 2)'", "x IN (1, 2)"),
            ("t = '(foo)'", "(foo)"),
        ] {
            assert_eq!(
                parse_pred(raw).unwrap(),
                Pred::CmpStr {
                    field: FieldRef::ColName("t".into()),
                    eq: true,
                    rhs: want.into(),
                },
                "{raw}"
            );
        }

        assert_eq!(
            parse_pred("t IN ('x, y', 'O''K', 'a)b', 'x IS NULL')").unwrap(),
            Pred::InStr {
                field: FieldRef::ColName("t".into()),
                negated: false,
                values: vec!["x, y".into(), "O'K".into(), "a)b".into(), "x IS NULL".into()],
            }
        );
        assert_eq!(
            parse_pred("t IN (A, B, 1)").unwrap(),
            Pred::InStr {
                field: FieldRef::ColName("t".into()),
                negated: false,
                values: vec!["A".into(), "B".into(), "1".into()],
            }
        );
        assert_eq!(
            parse_pred("(t = 'a)b' AND note != 'NOT IN (1)') OR order_id = 1").unwrap(),
            Pred::Or(
                Box::new(Pred::And(
                    Box::new(Pred::CmpStr {
                        field: FieldRef::ColName("t".into()),
                        eq: true,
                        rhs: "a)b".into(),
                    }),
                    Box::new(Pred::CmpStr {
                        field: FieldRef::ColName("note".into()),
                        eq: false,
                        rhs: "NOT IN (1)".into(),
                    }),
                )),
                Box::new(Pred::CmpNum {
                    field: FieldRef::ColName("order_id".into()),
                    op: CmpOp::Eq,
                    rhs: Num { mantissa: 1, scale: 0 },
                }),
            )
        );
    }

    #[test]
    fn rejects_unsupported_and_malformed_predicates() {
        for (raw, snippet) in [
            ("over3 = over6", "over6"),
            ("a + b > 1", "+ b > 1"),
            ("a - b = 0", "- b = 0"),
            ("t LIKE 'A%'", "LIKE"),
            ("t < 'B'", "string comparison"),
            ("t >= 'A'", "string comparison"),
            ("x < true", "boolean comparison"),
            ("x > false", "boolean comparison"),
            ("x <= true", "boolean comparison"),
            ("x >= false", "boolean comparison"),
            ("x = NULL", "IS NULL"),
            ("t = 'unclosed", "unclosed"),
            ("t IN ()", "empty"),
            ("t IN ('a',)", "trailing"),
            ("t IN ('a' 'b')", "expected ',' or ')'"),
            ("t IN ('a'", "unclosed"),
            ("(a = 1", "unclosed"),
            ("a = 1)", "unexpected ')'"),
            ("a = 1 AND TRUE", "expected a comparison operator"),
            ("$biz_date = 1", "only $score"),
        ] {
            let err = parse_pred(raw).expect_err(raw);
            assert!(err.contains(snippet), "{raw}: {err}");
        }
    }
}
