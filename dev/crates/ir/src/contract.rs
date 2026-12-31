//! The assertion of a contract, read the same way by `validate` and by a run.

use std::sync::OnceLock;

use regex::Regex;

/// One `stage.COUNT()` / `stage.GROUP_BY(..).SUM(..)` operand of a contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractTerm {
    pub stage: String,
    pub metric: ContractMetric,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContractMetric {
    /// Rows read by a source, including rejected ones.
    RawCount,
    Count,
    Sum { group_by: Vec<String>, amount: String },
}

/// How the two sides are compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContractOp {
    Equal,
    AtMost,
    AtLeast,
}

impl ContractOp {
    pub fn sign(self) -> &'static str {
        match self {
            Self::Equal => "==",
            Self::AtMost => "<=",
            Self::AtLeast => ">=",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ContractSide {
    pub terms: Vec<ContractTerm>,
    /// A plain number that is added; with amounts, to every group.
    pub number: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Contract {
    pub left: ContractSide,
    pub op: ContractOp,
    pub right: ContractSide,
}

impl Contract {
    pub fn terms(&self) -> impl Iterator<Item = &ContractTerm> {
        self.left.terms.iter().chain(&self.right.terms)
    }

    /// Does it compare amounts and not row counts?
    pub fn sums(&self) -> bool {
        self.terms().any(|t| matches!(t.metric, ContractMetric::Sum { .. }))
    }
}

const SYNTAX: &str = "write node.COUNT(), node.RAW_COUNT(), node.GROUP_BY(column).SUM(amount) or a number, \
    joined by '+', with one '==', '<=' or '>=' between the two sides";

/// Parse `<terms> == <terms>`, where each side is a `+` separated list of terms or numbers. Anything the
/// evaluator does not understand is an error, so a typo can never turn into a passing contract.
pub fn parse_contract(assertion: &str) -> Result<Contract, String> {
    let ops = [ContractOp::Equal, ContractOp::AtMost, ContractOp::AtLeast];
    let Some((op, (l, r))) = ops.iter().find_map(|o| Some((*o, assertion.split_once(o.sign())?))) else {
        return Err(format!("the assertion must contain '==', '<=' or '>=': {assertion}; {SYNTAX}"));
    };
    let left = parse_side(l).map_err(|e| format!("left side: {e}"))?;
    let right = parse_side(r).map_err(|e| format!("right side: {e}"))?;
    let c = Contract { left, op, right };
    if c.terms().next().is_none() {
        return Err(format!("it names no node: {assertion}; {SYNTAX}"));
    }
    if c.sums() {
        if !c.terms().all(|t| matches!(t.metric, ContractMetric::Sum { .. })) {
            return Err("it mixes row counts and amounts; write two contracts".to_string());
        }
    } else if let Some(n) = [&c.left, &c.right].into_iter().filter_map(|s| s.number.as_ref()).find(|n| n.parse::<u64>().is_err()) {
        return Err(format!("'{n}' cannot be a number of rows; write a whole number such as 0"));
    }
    Ok(c)
}

fn parse_side(side: &str) -> Result<ContractSide, String> {
    static NUMBER: OnceLock<Regex> = OnceLock::new();
    static TERM_RE: OnceLock<Regex> = OnceLock::new();
    static BARE_SUM: OnceLock<Regex> = OnceLock::new();
    let re = TERM_RE.get_or_init(|| {
        let name = r"([A-Za-z_][A-Za-z0-9_]*(?:\.[a-z_][A-Za-z0-9_]*)?)";
        let sum = r"(?:PARSED\.)?GROUP_BY\(([^()]+)\)\.SUM\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)";
        let term = format!(r"{name}\.(?:(RAW_COUNT)\(\)|(?:PARSED\.)?(COUNT)\(\)|{sum})");
        Regex::new(&format!(r"^\s*(?:COALESCE\(\s*{term}\s*,\s*0\s*\)|{term})\s*$"))
            .expect("valid contract term regex")
    });
    let bare_sum = BARE_SUM.get_or_init(|| {
        Regex::new(r"^\s*([A-Za-z_][A-Za-z0-9_.]*)\.SUM\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)\s*$").expect("valid regex")
    });
    let number = NUMBER.get_or_init(|| Regex::new(r"^-?[0-9]{1,30}(\.[0-9]{1,18})?$").expect("valid regex"));
    let mut out = ContractSide::default();
    for raw in side.split('+') {
        if number.is_match(raw.trim()) {
            if out.number.replace(raw.trim().to_string()).is_some() {
                return Err("it has two numbers; add them up".to_string());
            }
            continue;
        }
        let caps = re.captures(raw).ok_or_else(|| match bare_sum.captures(raw) {
            Some(c) => format!(
                "cannot understand '{}': a sum needs a column to group by; write {}.GROUP_BY(column).SUM({})",
                raw.trim(),
                &c[1],
                &c[2]
            ),
            None => format!("cannot understand '{}'; {SYNTAX}", raw.trim()),
        })?;
        // Two alternatives (with and without COALESCE), five groups each.
        let at = |i: usize| caps.get(i).or_else(|| caps.get(i + 5)).map(|m| m.as_str());
        let metric = if at(2).is_some() {
            ContractMetric::RawCount
        } else if at(3).is_some() {
            ContractMetric::Count
        } else {
            ContractMetric::Sum {
                group_by: at(4).unwrap_or_default().split(',').map(|c| c.trim().to_string()).collect(),
                amount: at(5).unwrap_or_default().to_string(),
            }
        };
        out.terms.push(ContractTerm { stage: at(1).unwrap_or_default().to_string(), metric });
    }
    Ok(out)
}
