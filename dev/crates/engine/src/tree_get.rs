//! `json_get(payload, 'customer/name')` and `xml_get(message, 'order/@id')`: one value out of a
//! column that holds JSON or XML. Paths and values follow the rules for files, in `connectors::tree`.

use std::collections::HashMap;
use std::sync::Arc;

use connectors::tree::{value_at, NoValue, NOT_A_SINGLE_VALUE, SEVERAL_VALUES};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{exec_datafusion_err, ScalarValue};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use ir::tree::value_path;

/// What the messages of these functions begin with.
pub(crate) const CODES: [&str; 4] = ["JSON_PARSE_ERROR", "XML_PARSE_ERROR", SEVERAL_VALUES, NOT_A_SINGLE_VALUE];

pub(crate) fn register(ctx: &SessionContext) {
    for xml in [false, true] {
        ctx.register_udf(ScalarUDF::from(TreeGet { xml, signature: Signature::string(2, Volatility::Immutable) }));
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TreeGet {
    xml: bool,
    signature: Signature,
}

impl ScalarUDFImpl for TreeGet {
    fn name(&self) -> &str {
        if self.xml { "xml_get" } else { "json_get" }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let single = args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if single { 1 } else { args.number_rows };
        let columns = args.args.iter().map(|a| Ok(cast(&a.to_array(rows)?, &DataType::Utf8)?)).collect::<Result<Vec<_>>>()?;
        let (texts, paths) = (columns[0].as_string::<i32>(), columns[1].as_string::<i32>());
        // Nearly always one path for all rows.
        let mut known: HashMap<&str, Vec<String>> = HashMap::new();
        let mut out = StringBuilder::new();
        for i in 0..rows {
            if texts.is_null(i) || paths.is_null(i) {
                out.append_null();
                continue;
            }
            let (text, path) = (texts.value(i), paths.value(i));
            if !known.contains_key(path) {
                let names = value_path(self.xml, path).map_err(|m| exec_datafusion_err!("the path of {}: {m}", self.name()))?;
                known.insert(path, names);
            }
            out.append_option(value_at(self.xml, text, &known[path]).map_err(|e| self.failed(text, path, e))?);
        }
        let out: ArrayRef = Arc::new(out.finish());
        Ok(if single { ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?) } else { ColumnarValue::Array(out) })
    }
}

impl TreeGet {
    /// The text is left out, because it may hold personal data.
    fn failed(&self, text: &str, path: &str, why: NoValue) -> DataFusionError {
        let name = self.name();
        match why {
            NoValue::Unreadable(why) => exec_datafusion_err!("{why} ({name} on a text of {} characters)", text.chars().count()),
            NoValue::Unclear(SEVERAL_VALUES) => {
                exec_datafusion_err!("{SEVERAL_VALUES}: {name} finds more than one value at '{path}'")
            }
            NoValue::Unclear(code) => {
                exec_datafusion_err!("{code}: {name} finds a group of values at '{path}'; write the path to one of them")
            }
        }
    }
}
