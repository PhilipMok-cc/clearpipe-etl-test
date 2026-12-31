//! `fail('message')` in SQL stops the run at the first row for which it is calculated (ADR-102).

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{exec_err, plan_err, ScalarValue};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;

/// Stands before the message of the user.
pub const STOPPED: &str = "STOPPED_BY_RULE";

pub(crate) fn register(ctx: &SessionContext) {
    // Volatile, so that it is neither calculated while planning nor before its turn in a CASE.
    ctx.register_udf(ScalarUDF::from(Fail { signature: Signature::any(1, Volatility::Volatile) }));
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Fail {
    signature: Signature,
}

impl ScalarUDFImpl for Fail {
    fn name(&self) -> &str {
        "fail"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// It has no value, and so fits a column of any type.
    fn return_type(&self, given: &[DataType]) -> Result<DataType> {
        match given {
            [t] if t.is_string() || t.is_null() => Ok(DataType::Null),
            _ => plan_err!("fail() takes one text, such as fail(concat('no rate for ', currency))"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.number_rows == 0 {
            return Ok(ColumnarValue::Scalar(ScalarValue::Null));
        }
        let texts = cast(&args.args[0].to_array(1)?, &DataType::Utf8)?;
        let texts = texts.as_string::<i32>();
        let message = if texts.is_valid(0) { texts.value(0) } else { "fail() without a message, because the text is NULL" };
        exec_err!("{STOPPED}: {message}")
    }
}

pub(crate) fn is_fail(e: &Expr) -> bool {
    matches!(e, Expr::ScalarFunction(f) if f.name() == "fail")
}

/// The message that a rule gave to `fail`, out of the text of an error.
pub fn message(text: &str) -> Option<&str> {
    text.split_once(STOPPED)?.1.strip_prefix(": ")
}

/// When `fail` stopped the run, only its message; the way there through the engine helps nobody.
pub(crate) fn plain(e: anyhow::Error) -> anyhow::Error {
    let root = e.chain().find_map(|c| c.downcast_ref::<DataFusionError>()).map(|d| d.find_root());
    match root {
        Some(DataFusionError::Execution(m)) if m.starts_with(STOPPED) => anyhow::anyhow!("{m}"),
        _ => e,
    }
}
