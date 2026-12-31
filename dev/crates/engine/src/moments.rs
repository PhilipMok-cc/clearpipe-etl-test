//! `TIMESTAMP` in SQL counts microseconds, which reach beyond the year 9999. DataFusion counts
//! nanoseconds, which end in 2262, and data warehouses write 9999-12-31 for "no end yet" (ADR-092).

use chrono::format::{parse, Parsed, StrftimeItems};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::TimeUnit::{Microsecond, Millisecond, Nanosecond, Second};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{exec_err, DFSchema, Result, ScalarValue};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::planner::TypePlanner;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::{
    cast, ColumnarValue, Documentation, Expr, ExprSchemable, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, Volatility,
};
use datafusion::prelude::{ident, DataFrame, SessionContext};
use datafusion::sql::sqlparser::ast;
use std::sync::Arc;

const MICROS: DataType = DataType::Timestamp(Microsecond, None);

pub(crate) fn register(ctx: &SessionContext) {
    {
        let state = ctx.state_ref();
        let mut state = state.write();
        *state = SessionStateBuilder::new_from_existing(state.clone()).with_type_planner(Arc::new(Types)).build();
        state.register_function_rewrite(Arc::new(DatesAndTimes)).expect("a session takes rules");
    }
    ctx.register_udf(ScalarUDF::from(Now { signature: Signature::nullary(Volatility::Stable), aliases: vec!["current_timestamp".into()] }));
    for (name, unit) in [("to_timestamp", Microsecond), ("to_timestamp_micros", Microsecond), ("to_timestamp_millis", Millisecond), ("to_timestamp_seconds", Second)] {
        let inner = ctx.udf(name).expect("DataFusion has this function");
        ctx.register_udf(ScalarUDF::from(ToTimestamp { inner, unit }));
    }
    let inner = ctx.udf("date_trunc").expect("DataFusion has this function");
    ctx.register_udf(ScalarUDF::from(DateTrunc { inner }));
}

/// Files of other programs, and our own from before 0.2.0, count nanoseconds. Next to those, a
/// timestamp of the year 9999 would have to become one too.
pub(crate) fn in_micros(df: DataFrame) -> Result<DataFrame> {
    let nanos = |f: &Field| *f.data_type() == DataType::Timestamp(Nanosecond, None);
    if !df.schema().fields().iter().any(|f| nanos(f)) {
        return Ok(df);
    }
    let column = |f: &Arc<Field>| {
        let c = ident(f.name());
        if nanos(f) { cast(c, MICROS).alias(f.name()) } else { c }
    };
    let columns: Vec<_> = df.schema().fields().iter().map(column).collect();
    df.select(columns)
}

/// `TIMESTAMP` without a number of digits.
#[derive(Debug)]
struct Types;

impl TypePlanner for Types {
    fn plan_type_field(&self, t: &ast::DataType) -> Result<Option<FieldRef>> {
        Ok(matches!(t, ast::DataType::Timestamp(None, _)).then(|| Arc::new(Field::new("", MICROS, true))))
    }
}

/// A date next to a timestamp becomes one of microseconds; DataFusion would make both nanoseconds.
#[derive(Debug)]
struct DatesAndTimes;

impl FunctionRewrite for DatesAndTimes {
    fn name(&self) -> &str {
        "dates_and_times"
    }

    fn rewrite(&self, e: Expr, schema: &DFSchema, _: &ConfigOptions) -> Result<Transformed<Expr>> {
        Ok(side_by_side(e, schema))
    }
}

/// For an expression that is not part of a query.
pub(crate) fn dates_and_times(e: Expr, schema: &DFSchema) -> Result<Expr> {
    Ok(e.transform_up(|e| Ok(side_by_side(e, schema)))?.data)
}

fn compares(op: Operator) -> bool {
    use Operator::{Eq, Gt, GtEq, IsDistinctFrom, IsNotDistinctFrom, Lt, LtEq, NotEq};
    matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom)
}

fn side_by_side(mut e: Expr, schema: &DFSchema) -> Transformed<Expr> {
    // These take timestamps only, so a date becomes one in any case.
    let takes_times = matches!(&e, Expr::ScalarFunction(f) if ["date_trunc", "date_bin"].contains(&f.func.name()));
    let mut parts: Vec<&mut Expr> = match &mut e {
        Expr::BinaryExpr(b) if compares(b.op) || b.op == Operator::Minus => vec![&mut b.left, &mut b.right],
        Expr::Between(b) => vec![&mut b.expr, &mut b.low, &mut b.high],
        Expr::InList(l) => std::iter::once(&mut *l.expr).chain(&mut l.list).collect(),
        Expr::ScalarFunction(ScalarFunction { func, args })
            if takes_times || ["coalesce", "nvl", "ifnull", "nullif", "greatest", "least"].contains(&func.name()) =>
        {
            args.iter_mut().collect()
        }
        Expr::Case(c) => match &mut c.expr {
            // `CASE day WHEN moment THEN …`; what comes out of such a CASE stays as it is.
            Some(of) => std::iter::once(&mut **of).chain(c.when_then_expr.iter_mut().map(|(w, _)| &mut **w)).collect(),
            None => c.when_then_expr.iter_mut().map(|(_, t)| &mut **t).chain(c.else_expr.as_deref_mut()).collect(),
        },
        _ => return Transformed::no(e),
    };
    let types: Vec<_> = parts.iter().map(|p| p.get_type(schema).ok()).collect();
    let a_time = |t: &Option<DataType>| matches!(t, Some(DataType::Timestamp(Second | Millisecond | Microsecond, None)));
    let nanos = |t: &Option<DataType>| matches!(t, Some(DataType::Timestamp(Nanosecond, _)));
    // Nanoseconds from a file keep all their digits.
    if !(takes_times || types.iter().any(a_time)) || types.iter().any(nanos) {
        return Transformed::no(e);
    }
    let mut changed = false;
    for (p, t) in parts.iter_mut().zip(&types) {
        if *t == Some(DataType::Date32) {
            **p = cast(std::mem::take(*p), MICROS);
            changed = true;
        }
    }
    drop(parts);
    if changed { Transformed::yes(e) } else { Transformed::no(e) }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Now {
    signature: Signature,
    aliases: Vec<String>,
}

impl ScalarUDFImpl for Now {
    fn name(&self) -> &str {
        "now"
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(MICROS)
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new("now", MICROS, false)))
    }

    /// The same moment for the whole query.
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        Ok(match info.query_execution_start_time() {
            Some(t) => ExprSimplifyResult::Simplified(Expr::Literal(ScalarValue::TimestampMicrosecond(Some(t.timestamp_micros()), None), None)),
            None => ExprSimplifyResult::Original(args),
        })
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("now() is only known when a query starts")
    }
}

/// `to_timestamp` and its relatives. What DataFusion reads through nanoseconds is read here.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToTimestamp {
    inner: Arc<ScalarUDF>,
    unit: TimeUnit,
}

impl ToTimestamp {
    fn to(&self) -> DataType {
        DataType::Timestamp(self.unit, None)
    }
}

impl ScalarUDFImpl for ToTimestamp {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.inner().coerce_types(types)
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.to())
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let exact = CastOptions { safe: false, ..Default::default() };
        let to = self.to();
        let Some(first) = args.args.first() else { return self.inner.invoke_with_args(args) };
        let from = first.data_type();
        let text = matches!(from, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8);
        if from == DataType::Date32 || matches!(from, DataType::Timestamp(..)) || (text && args.args.len() == 1) {
            return first.cast_to(&to, Some(&exact));
        }
        // A whole number is one of seconds for to_timestamp, and one of its own unit for the others.
        if from.is_integer() {
            let counts = if self.name() == "to_timestamp" { Second } else { self.unit };
            return first.cast_to(&DataType::Timestamp(counts, None), Some(&exact))?.cast_to(&to, Some(&exact));
        }
        let again = text.then(|| args.clone());
        args.return_field = Arc::new(Field::new(self.name(), self.inner.return_type(&[from])?, true));
        match (self.inner.invoke_with_args(args), again) {
            (Ok(v), _) => v.cast_to(&to, Some(&exact)),
            (Err(e), Some(args)) => match in_a_pattern(&args)? {
                Some(t) => ColumnarValue::Array(t).cast_to(&to, Some(&exact)),
                None => Err(e),
            },
            (Err(e), None) => Err(e),
        }
    }
}

/// Text read in the first pattern that fits, or nothing when a row fits none.
fn in_a_pattern(args: &ScalarFunctionArgs) -> Result<Option<ArrayRef>> {
    let texts = args.args.iter().map(|a| {
        let a = a.cast_to(&DataType::Utf8, None)?.into_array(args.number_rows)?;
        Ok(a.as_string::<i32>().clone())
    });
    let texts: Vec<StringArray> = texts.collect::<Result<_>>()?;
    let mut out = Vec::with_capacity(args.number_rows);
    for r in 0..args.number_rows {
        if texts[0].is_null(r) {
            out.push(None);
            continue;
        }
        let fits = texts[1..].iter().filter(|p| p.is_valid(r)).find_map(|p| moment(texts[0].value(r), p.value(r)));
        let Some(t) = fits else { return Ok(None) };
        out.push(Some(t));
    }
    Ok(Some(Arc::new(TimestampMicrosecondArray::from(out))))
}

fn moment(text: &str, pattern: &str) -> Option<i64> {
    let mut p = Parsed::new();
    parse(&mut p, text, StrftimeItems::new(pattern)).ok()?;
    if let Ok(t) = p.to_datetime() {
        return Some(t.timestamp_micros());
    }
    let t = p.to_naive_datetime_with_offset(0).or_else(|_| p.to_naive_date().map(Into::into)).ok()?;
    Some(t.and_utc().timestamp_micros())
}

/// The calendar repeats itself after 400 years, days of the week included. So a moment that does
/// not fit into nanoseconds is moved to a year between 1800 and 2200, and back afterwards.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DateTrunc {
    inner: Arc<ScalarUDF>,
}

impl ScalarUDFImpl for DateTrunc {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        self.inner.output_ordering(inputs)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        const DAY: i64 = 86_400;
        let second = match args.args.get(1).map(ColumnarValue::data_type) {
            Some(DataType::Timestamp(Second, None)) => 1,
            Some(DataType::Timestamp(Millisecond, None)) => 1_000,
            Some(DataType::Timestamp(Microsecond, None)) => 1_000_000,
            _ => return self.inner.invoke_with_args(args),
        };
        let kind = args.args[1].data_type();
        let one = matches!(args.args[1], ColumnarValue::Scalar(_));
        let given = args.args[1].to_array(if one { 1 } else { args.number_rows })?;
        let whole = CastOptions { safe: false, ..Default::default() };
        let numbers = cast_with_options(&given, &DataType::Int64, &whole)?;
        let numbers = numbers.as_primitive::<Int64Type>();
        // 1800-01-01 and 146,097 days.
        let (first, cycle) = (-62_091 * DAY * second, 146_097 * DAY * second);
        let moved = |v: i64| v.saturating_sub(first).div_euclid(cycle) * cycle;
        if numbers.iter().flatten().all(|v| moved(v) == 0) {
            return self.inner.invoke_with_args(args);
        }
        let near = numbers.unary::<_, Int64Type>(|v| v - moved(v));
        let near = cast_with_options(&near, &kind, &whole)?;
        args.args[1] = match one {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&near, 0)?),
            false => ColumnarValue::Array(near),
        };
        let cut = self.inner.invoke_with_args(args)?.to_array(numbers.len())?;
        let cut = cast_with_options(&cut, &DataType::Int64, &whole)?;
        let cut = cut.as_primitive::<Int64Type>().iter().zip(numbers).map(|(c, v)| Some(c? + moved(v?)));
        let back = cast_with_options(&cut.collect::<datafusion::arrow::array::Int64Array>(), &kind, &whole)?;
        Ok(match one {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&back, 0)?),
            false => ColumnarValue::Array(back),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::array_value_to_string;

    fn session() -> SessionContext {
        let ctx = SessionContext::new();
        crate::udf::register_builtin_udfs(&ctx);
        ctx
    }

    async fn value(ctx: &SessionContext, sql: &str) -> String {
        let rows = async { ctx.sql(sql).await?.collect().await }.await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let all: Vec<String> = rows.iter().flat_map(|b| (0..b.num_rows()).map(|r| array_value_to_string(b.column(0), r).unwrap())).collect();
        all.join("|")
    }

    /// As a constant, which is worked out while planning, and as a column.
    async fn both(ctx: &SessionContext, sql: &str, right: &str) {
        let end = "TIMESTAMP '9999-12-31 10:20:30.123456'";
        assert_eq!(value(ctx, &format!("SELECT {}", sql.replace("{end}", end).replace("{day}", "DATE '9999-12-31'"))).await, right, "{sql}");
        let rows = format!("(SELECT {end} AS e, DATE '9999-12-31' AS d UNION ALL SELECT {end}, DATE '9999-12-31') t");
        let sql = format!("SELECT {} FROM {rows}", sql.replace("{end}", "e").replace("{day}", "d"));
        assert_eq!(value(ctx, &sql).await, format!("{right}|{right}"), "{sql}");
    }

    #[tokio::test]
    async fn the_year_9999_works_everywhere() {
        let ctx = session();
        for (sql, right) in [
            ("{end}", "9999-12-31T10:20:30.123456"),
            ("arrow_typeof({end})", "Timestamp(µs)"),
            ("{end} > now()", "true"),
            ("{end} > current_timestamp", "true"),
            ("{day} > now()", "true"),
            ("now() < {day}", "true"),
            ("{day} = {end}", "false"),
            ("{day} = date_trunc('day', {end})", "true"),
            ("now() BETWEEN DATE '2020-01-01' AND {day}", "true"),
            ("{end} BETWEEN {day} AND {end}", "true"),
            ("{end} IN ({day}, {end})", "true"),
            ("{day} IS NOT DISTINCT FROM {end}", "false"),
            ("COALESCE({end}, now())", "9999-12-31T10:20:30.123456"),
            ("COALESCE({day}, now())", "9999-12-31T00:00:00"),
            ("NVL({end}, {day})", "9999-12-31T10:20:30.123456"),
            ("CASE WHEN now() IS NULL THEN now() ELSE {day} END", "9999-12-31T00:00:00"),
            ("CASE {day} WHEN {end} THEN 1 ELSE 2 END", "2"),
            ("CAST({day} AS TIMESTAMP)", "9999-12-31T00:00:00"),
            ("CAST({end} AS DATE)", "9999-12-31"),
            ("{end} - INTERVAL '1' DAY", "9999-12-30T10:20:30.123456"),
            ("({day} - CAST(now() AS DATE)) > 1000", "true"),
            ("date_part('year', {end})", "9999"),
            ("to_char({end}, '%Y%m%d %H')", "99991231 10"),
            ("date_trunc('month', {end})", "9999-12-01T00:00:00"),
            ("date_trunc('quarter', {end})", "9999-10-01T00:00:00"),
            ("date_trunc('week', {end})", "9999-12-27T00:00:00"),
            ("date_trunc('hour', {end})", "9999-12-31T10:00:00"),
            ("date_trunc('month', {day})", "9999-12-01T00:00:00"),
            ("date_bin(INTERVAL '1' DAY, {day})", "9999-12-31T00:00:00"),
            ("arrow_typeof(date_trunc('month', {day}))", "Timestamp(µs)"),
            ("date_bin(INTERVAL '1' DAY, {end})", "9999-12-31T00:00:00"),
            ("to_timestamp('9999-12-31')", "9999-12-31T00:00:00"),
            ("to_timestamp('9999-12-31 01:02:03')", "9999-12-31T01:02:03"),
            ("to_timestamp('12/31/9999', '%m/%d/%Y')", "9999-12-31T00:00:00"),
            ("to_timestamp_micros('12/31/9999 05:00', '%Y', '%m/%d/%Y %H:%M')", "9999-12-31T05:00:00"),
            ("to_timestamp_millis('9999-12-31 01:02:03')", "9999-12-31T01:02:03"),
            ("to_timestamp_seconds('9999-12-31 01:02:03')", "9999-12-31T01:02:03"),
            ("to_timestamp(253402214400)", "9999-12-31T00:00:00"),
            ("to_timestamp({day})", "9999-12-31T00:00:00"),
            ("to_timestamp({end})", "9999-12-31T10:20:30.123456"),
        ] {
            both(&ctx, sql, right).await;
        }
        let days = "(VALUES (1, DATE '9999-12-31'), (2, DATE '2020-01-01')) a(i, d)";
        let times = "(SELECT TIMESTAMP '9999-12-31 00:00:00' AS t) b";
        assert_eq!(value(&ctx, &format!("SELECT i FROM {days} JOIN {times} ON a.d = b.t")).await, "1");
        assert_eq!(value(&ctx, &format!("SELECT i FROM {days} WHERE d > now()")).await, "1");
        assert_eq!(value(&ctx, &format!("SELECT i FROM {days} WHERE EXISTS (SELECT 1 FROM {times} WHERE a.d < b.t)")).await, "2");
    }

    /// The same results as DataFusion's own functions where those work.
    #[tokio::test]
    async fn other_years_are_as_before() {
        let (ours, theirs) = (session(), SessionContext::new());
        let seconds = "(SELECT CAST(value * 7654321 - 5000000000 AS BIGINT) AS s FROM generate_series(0, 1800))";
        for by in ["second", "minute", "hour", "day", "week", "month", "quarter", "year"] {
            let sql = format!("SELECT date_trunc('{by}', CAST(to_timestamp(s) AS TIMESTAMP(6))) FROM {seconds} ORDER BY s");
            assert_eq!(value(&ours, &sql).await, value(&theirs, &sql).await, "{by}");
            // 8,000 years later the calendar is the same.
            let later = format!("SELECT date_trunc('{by}', CAST(to_timestamp(s) AS TIMESTAMP(6)) + INTERVAL '2921940' DAY) - INTERVAL '2921940' DAY FROM {seconds} ORDER BY s");
            assert_eq!(value(&ours, &later).await, value(&theirs, &sql).await, "{by}");
        }
        for sql in [
            "to_timestamp(1.5)", "to_timestamp(NULL)", "to_timestamp('2020-01-02T03:04:05Z')", "to_timestamp('2020-01-02T03:04:05+08:00')",
            "to_timestamp('02 Jan 2020 03:04:05 Asia/Hong_Kong', '%d %b %Y %H:%M:%S %Z')", "to_timestamp_millis(1500)", "to_timestamp_micros(1500)",
            "to_timestamp_seconds(1500)", "date_trunc('month', NULL)", "TIMESTAMP '2020-01-02 03:04:05' - DATE '2020-01-01'",
        ] {
            let sql = format!("SELECT {sql}");
            assert_eq!(value(&ours, &sql).await, value(&theirs, &sql).await, "{sql}");
        }
        for wrong in ["to_timestamp('31/12/9999', '%m/%d/%Y')", "to_timestamp('soon')", "TIMESTAMP '9999-13-31 00:00:00'"] {
            assert!(async { ours.sql(&format!("SELECT {wrong}")).await?.collect().await }.await.is_err(), "{wrong}");
        }
    }

    #[test]
    fn conditions_without_a_table() {
        for yes in ["DATE '9999-12-31' > TIMESTAMP '2026-01-01 00:00:00'", "TIMESTAMP '9999-12-31 00:00:00' = DATE '9999-12-31'"] {
            assert!(crate::udf::is_true(yes).unwrap(), "{yes}");
        }
    }
}
