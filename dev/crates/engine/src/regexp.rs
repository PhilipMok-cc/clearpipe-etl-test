//! `regexp_like`, `regexp_match`, `regexp_replace` and `~` for patterns with `\1` or that look
//! around, such as `(?!…)`. DataFusion's engine reads the text once and cannot do these. It still
//! gets every other pattern, unchanged; only the ones it refuses go to an engine that can go back.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanBuilder, ListBuilder, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{exec_datafusion_err, exec_err, DFSchema, ScalarValue};
use datafusion::error::Result;
use datafusion::functions::regex;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    not, ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
};
use datafusion::execution::FunctionRegistry;
use datafusion::prelude::{lit, SessionContext};
use datafusion::sql::sqlparser::ast::BinaryOperator;
use fancy_regex::Regex;
use ir::patterns::{advanced, may_be_advanced};

/// Starts the message about a value on which a pattern was stopped.
pub(crate) const TOO_SLOW: &str = "REGEXP_TOO_SLOW";

pub(crate) fn register(ctx: &SessionContext) {
    for (job, inner) in [(Job::Like, regex::regexp_like()), (Job::Match, regex::regexp_match()), (Job::Replace, regex::regexp_replace())] {
        ctx.register_udf(ScalarUDF::from(Regexp { job, inner }));
    }
    // A context always takes planners; only read-only registries refuse them.
    let _ = ctx.state_ref().write().register_expr_planner(Arc::new(Operators));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Job {
    Like,
    Match,
    Replace,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Regexp {
    job: Job,
    inner: Arc<ScalarUDF>,
}

impl ScalarUDFImpl for Regexp {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.inner().coerce_types(arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }

    /// DataFusion turns `regexp_like` into `~`, which has no way back to here, so that is only
    /// for a pattern that is known not to need this.
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        match args.get(1) {
            Some(Expr::Literal(v, _)) if !v.try_as_str().flatten().is_some_and(may_be_advanced) => self.inner.simplify(args, info),
            _ => Ok(ExprSimplifyResult::Original(args)),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let needed = match args.args.get(1) {
            Some(ColumnarValue::Scalar(p)) => p.try_as_str().flatten().is_some_and(may_be_advanced),
            Some(ColumnarValue::Array(p)) => texts(p)?.iter().flatten().any(may_be_advanced),
            None => false,
        };
        if !needed {
            return self.inner.invoke_with_args(args);
        }
        let single = args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if single { 1 } else { args.number_rows };
        let cols = args.args.iter().map(|a| texts(&a.to_array(rows)?)).collect::<Result<Vec<_>>>()?;
        // A pattern such as `\\1`, a backslash and a digit, looks advanced but is not.
        let Some(found) = self.compute(&cols, rows)? else {
            return self.inner.invoke_with_args(args);
        };
        let found = cast(&found, args.return_field.data_type())?;
        Ok(if single { ColumnarValue::Scalar(ScalarValue::try_from_array(&found, 0)?) } else { ColumnarValue::Array(found) })
    }
}

fn texts(a: &ArrayRef) -> Result<StringArray> {
    Ok(cast(a, &DataType::Utf8)?.as_string::<i32>().clone())
}

impl Regexp {
    /// The result for each row, or `None` when no pattern is an advanced one.
    fn compute(&self, cols: &[StringArray], rows: usize) -> Result<Option<ArrayRef>> {
        let flags_at = if self.job == Job::Replace { 3 } else { 2 };
        let value = |col: usize, row: usize| cols.get(col).filter(|c| c.is_valid(row)).map(|c| c.value(row));
        // Flags that are empty count as none, as in DataFusion.
        let key = |row: usize| value(1, row).map(|p| (p, value(flags_at, row).unwrap_or_default()));
        let mut patterns: HashMap<(&str, &str), Regex> = HashMap::new();
        let mut any = false;
        for (pattern, flags) in (0..rows).filter_map(key) {
            if patterns.contains_key(&(pattern, flags)) {
                continue;
            }
            if flags.contains('g') && self.job != Job::Replace {
                return exec_err!("the flag 'g' (all matches) is for regexp_replace only, not for {}", self.name());
            }
            let letters = flags.replace('g', "");
            let re = match advanced(pattern, &letters).map_err(|e| exec_datafusion_err!("{e}"))? {
                Some(re) => {
                    any = true;
                    re
                }
                None if letters.is_empty() => Regex::new(pattern).map_err(|e| exec_datafusion_err!("{e}"))?,
                None => Regex::new(&format!("(?{letters}){pattern}")).map_err(|e| exec_datafusion_err!("{e}"))?,
            };
            patterns.insert((pattern, flags), re);
        }
        if !any {
            return Ok(None);
        }
        let row = |row: usize| Some((value(0, row)?, key(row)?));
        Ok(Some(match self.job {
            Job::Like => {
                let mut out = BooleanBuilder::with_capacity(rows);
                for r in 0..rows {
                    out.append_option(row(r).map(|(text, k)| patterns[&k].is_match(text).map_err(|e| failed(k.0, text, &e))).transpose()?);
                }
                Arc::new(out.finish()) as ArrayRef
            }
            Job::Match => {
                let mut out = ListBuilder::new(StringBuilder::new());
                for r in 0..rows {
                    let found = row(r).map(|(text, k)| patterns[&k].captures(text).map_err(|e| failed(k.0, text, &e))).transpose()?.flatten();
                    if let Some(c) = &found {
                        // Without groups, the whole match.
                        for m in c.iter().skip(usize::from(c.len() > 1)).flatten() {
                            out.values().append_value(m.as_str());
                        }
                    }
                    out.append(found.is_some());
                }
                Arc::new(out.finish())
            }
            Job::Replace => {
                let mut out = StringBuilder::new();
                let mut new_texts: HashMap<&str, String> = HashMap::new();
                for r in 0..rows {
                    let (Some((text, k)), Some(new)) = (row(r), value(2, r)) else {
                        out.append_null();
                        continue;
                    };
                    let new = new_texts.entry(new).or_insert_with(|| group_names(new));
                    let limit = usize::from(!k.1.contains('g'));
                    out.append_value(patterns[&k].try_replacen(text, limit, new.as_str()).map_err(|e| failed(k.0, text, &e))?);
                }
                Arc::new(out.finish())
            }
        }))
    }
}

/// `\1` in the new text, as `${1}`; the same rule as DataFusion's.
fn group_names(new: &str) -> String {
    static GROUP: LazyLock<::regex::Regex> = LazyLock::new(|| ::regex::Regex::new(r"\\{1,2}(\d+)").expect("valid regex"));
    GROUP.replace_all(new, "$${$1}").into_owned()
}

/// The value is left out, because it may be personal data.
fn failed(pattern: &str, text: &str, e: &fancy_regex::Error) -> datafusion::error::DataFusionError {
    use fancy_regex::{Error, RuntimeError};
    let why = match e {
        Error::RuntimeError(RuntimeError::BacktrackLimitExceeded | RuntimeError::StackOverflow) => {
            "there are too many ways to try; avoid repeats inside repeats such as (a+)+, or say how many characters there are".to_string()
        }
        e => e.to_string(),
    };
    exec_datafusion_err!("{TOO_SLOW}: the regular expression '{pattern}' was stopped on a value of {} characters: {why}", text.chars().count())
}

/// `s ~ 'pattern'` with an advanced pattern becomes `regexp_like`.
#[derive(Debug)]
struct Operators;

impl ExprPlanner for Operators {
    fn plan_binary_op(&self, e: RawBinaryExpr, _: &DFSchema) -> Result<PlannerResult<RawBinaryExpr>> {
        let (same, flags) = match e.op {
            BinaryOperator::PGRegexMatch => (true, ""),
            BinaryOperator::PGRegexIMatch => (true, "i"),
            BinaryOperator::PGRegexNotMatch => (false, ""),
            BinaryOperator::PGRegexNotIMatch => (false, "i"),
            _ => return Ok(PlannerResult::Original(e)),
        };
        if !matches!(&e.right, Expr::Literal(v, _) if v.try_as_str().flatten().is_some_and(may_be_advanced)) {
            return Ok(PlannerResult::Original(e));
        }
        let like = ScalarUDF::from(Regexp { job: Job::Like, inner: regex::regexp_like() }).call(vec![e.left, e.right, lit(flags)]);
        Ok(PlannerResult::Planned(if same { like } else { not(like) }))
    }
}
