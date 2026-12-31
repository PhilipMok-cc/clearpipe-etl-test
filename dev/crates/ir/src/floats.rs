//! Finds a number like `0.6` that turns an amount into a floating-point number before it is rounded.

use std::collections::HashSet;
use std::ops::ControlFlow;

use sqlparser::ast::{BinaryOperator, DataType, Expr, Function, Value, Visit, Visitor};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

const ROUNDS: [&str; 3] = ["round_half_up", "round_half_even", "trunc_dec"];
/// With one of these, the floating-point number is what the writer wants.
const MEANT: [&str; 8] = ["to_float", "exp", "ln", "log10", "sqrt", "power", "norm_cdf", "norm_inv"];

/// The first such number, or the name of a value in between that holds one. `names` are those.
pub fn in_rounding(sql: &str, names: &HashSet<&str>) -> Option<String> {
    let mut f = Finder::new(names);
    f.look(sql);
    f.found
}

/// Whether a value in between is a floating-point number because of a number in it.
pub fn makes_float(sql: &str, names: &HashSet<&str>) -> bool {
    let mut f = Finder { rounds: vec![Round::default()], ..Finder::new(names) };
    f.look(sql);
    f.rounds.pop().is_some_and(|r| r.number.is_some() && !r.meant)
}

#[derive(Default)]
struct Round {
    number: Option<String>,
    meant: bool,
}

struct Finder<'a> {
    names: &'a HashSet<&'a str>,
    rounds: Vec<Round>,
    /// Depth below something whose numbers do not get into the result as they are.
    apart: usize,
    found: Option<String>,
}

impl<'a> Finder<'a> {
    fn new(names: &'a HashSet<&'a str>) -> Self {
        Self { names, rounds: Vec::new(), apart: 0, found: None }
    }

    /// One value, or a whole SELECT.
    fn look(&mut self, sql: &str) {
        let dialect = GenericDialect {};
        if let Ok(s) = Parser::parse_sql(&dialect, sql) {
            let _ = s.visit(self);
        } else if let Ok(e) = Parser::new(&dialect).try_with_sql(sql).and_then(|mut p| p.parse_expr()) {
            let _ = e.visit(self);
        }
    }
}

fn name(f: &Function) -> String {
    f.name.0.last().map(|p| p.to_string().to_ascii_lowercase()).unwrap_or_default()
}

fn is_apart(e: &Expr) -> bool {
    use BinaryOperator::{Eq, Gt, GtEq, Lt, LtEq, NotEq};
    match e {
        Expr::Cast { data_type, .. } => matches!(data_type, DataType::Decimal(_) | DataType::Numeric(_) | DataType::Dec(_)),
        Expr::BinaryOp { op, .. } => matches!(op, Eq | Gt | GtEq | Lt | LtEq | NotEq),
        Expr::Between { .. } | Expr::InList { .. } => true,
        _ => false,
    }
}

impl Visitor for Finder<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        if is_apart(e) {
            self.apart += 1;
        }
        let number = match e {
            Expr::Function(f) if ROUNDS.contains(&name(f).as_str()) => {
                self.rounds.push(Round::default());
                None
            }
            Expr::Function(f) => {
                if MEANT.contains(&name(f).as_str()) {
                    self.rounds.iter_mut().for_each(|r| r.meant = true);
                }
                None
            }
            Expr::Value(v) => match &v.value {
                Value::Number(n, _) if n.to_string().contains('.') => Some(n.to_string()),
                _ => None,
            },
            Expr::Identifier(i) if self.names.contains(i.value.as_str()) => Some(i.value.clone()),
            _ => None,
        };
        if let (Some(n), 0, Some(r)) = (number, self.apart, self.rounds.last_mut()) {
            r.number.get_or_insert(n);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        if is_apart(e) {
            self.apart -= 1;
        }
        if matches!(e, Expr::Function(f) if ROUNDS.contains(&name(f).as_str())) {
            let r = self.rounds.pop().unwrap_or_default();
            if !r.meant {
                self.found = self.found.take().or(r.number);
            }
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_numbers_that_get_into_an_amount_count() {
        let names = HashSet::from(["ccf"]);
        let found = |sql: &str| in_rounding(sql, &names);
        assert_eq!(found("ROUND_HALF_UP(amt * 0.6, 2)").as_deref(), Some("0.6"));
        assert_eq!(found("a + round_half_up(amt * CASE WHEN t = 'X' THEN 0.1 ELSE 1 END, 2)").as_deref(), Some("0.1"));
        assert_eq!(found("ROUND_HALF_UP(amt * ccf, 2)").as_deref(), Some("ccf"));
        assert_eq!(found("SELECT id, ROUND_HALF_EVEN(amt * 1.5, 2) AS x FROM t WHERE p > $n").as_deref(), Some("1.5"));
        for fine in [
            "ROUND_HALF_UP(amt * CAST(0.6 AS decimal(2, 1)), 2)",
            "ROUND_HALF_UP(amt * rate, 2) * 0.5",
            "ROUND_HALF_UP(CASE WHEN rate > 0.5 THEN amt ELSE 0 END, 2)",
            "ROUND_HALF_UP(TO_FLOAT(pd) * lgd * 1.06, 2)",
            "ROUND_HALF_UP(CAST(k * 12.5 * ead AS decimal(38, 8)), 2)",
            "not SQL (",
        ] {
            assert_eq!(found(fine), None, "{fine}");
        }
        assert!(makes_float("CASE t WHEN 'A' THEN 0.1 ELSE 1 END", &names));
        assert!(!makes_float("CASE WHEN x > 0.1 THEN a ELSE b END", &names));
    }
}
