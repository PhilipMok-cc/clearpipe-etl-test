//! `code('branch', x)` in a format file: old codes to new ones, by the table `codes/branch.csv`.

use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{Array, AsArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{exec_datafusion_err, plan_datafusion_err, plan_err, Result};
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::prelude::SessionContext;
use ir::format::code_table_path;

use crate::udf::register_builtin_udfs;

/// Starts the error of a code that is not in its table; the path of the table follows.
pub(crate) const NOT_FOUND: &str = "CODE_NOT_FOUND ";

const NAME_IS_TEXT: &str = "write the name of the table as a text: code('branch', branch)";

type Table = HashMap<String, String>;

/// What the expressions of a format file can use: the functions of all expressions, and `code`.
pub(crate) fn cleaning_context(root: &Path) -> SessionContext {
    let ctx = SessionContext::new();
    register_builtin_udfs(&ctx);
    let signature = Signature::one_of(vec![TypeSignature::Any(2), TypeSignature::Any(3)], Volatility::Immutable);
    ctx.register_udf(ScalarUDF::from(CodeUdf { root: root.to_path_buf(), signature, tables: Mutex::default() }));
    ctx
}

struct CodeUdf {
    root: PathBuf,
    signature: Signature,
    /// Each is read once.
    tables: Mutex<HashMap<String, Arc<Table>>>,
}

impl fmt::Debug for CodeUdf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodeUdf").field("root", &self.root).finish_non_exhaustive()
    }
}

impl PartialEq for CodeUdf {
    fn eq(&self, other: &Self) -> bool {
        self.root == other.root
    }
}

impl Eq for CodeUdf {}

impl Hash for CodeUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.root.hash(state);
    }
}

impl CodeUdf {
    fn table(&self, name: &str) -> Result<Arc<Table>> {
        let mut tables = self.tables.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(t) = tables.get(name) {
            return Ok(t.clone());
        }
        let t = Arc::new(read_table(&self.root, name).map_err(|m| plan_datafusion_err!("{m}"))?);
        tables.insert(name.to_string(), t.clone());
        Ok(t)
    }
}

fn read_table(root: &Path, name: &str) -> std::result::Result<Table, String> {
    let file = code_table_path(name)?;
    let text = fs::read_to_string(root.join(&file)).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => format!("there is no '{file}' for code('{name}', …); its first column is the old code, the second the new one"),
        std::io::ErrorKind::InvalidData => format!("'{file}' is not in UTF-8"),
        _ => format!("cannot read '{file}': {e}"),
    })?;
    let mut reader = csv::ReaderBuilder::new().flexible(true).trim(csv::Trim::All).from_reader(text.trim_start_matches('\u{feff}').as_bytes());
    let mut table = Table::new();
    for r in reader.records() {
        let r = r.map_err(|e| format!("'{file}': {e}"))?;
        let line = r.position().map_or(0, |p| p.line());
        let (old, new) = (r.get(0).unwrap_or(""), r.get(1).unwrap_or(""));
        if old.is_empty() || new.is_empty() {
            return Err(format!("'{file}', line {line}: it needs an old code and a new one"));
        }
        if table.insert(old.to_string(), new.to_string()).is_some_and(|before| before != new) {
            return Err(format!("'{file}', line {line}: '{old}' is there twice with different new codes"));
        }
    }
    if table.is_empty() {
        return Err(format!("'{file}' has no codes below its header"));
    }
    Ok(table)
}

impl ScalarUDFImpl for CodeUdf {
    fn name(&self) -> &str {
        "code"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    /// Reads the table already here, so that a wrong one is found before a file arrives.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let name = args.scalar_arguments.first().and_then(|n| n.and_then(|n| n.try_as_str().flatten()));
        let Some(name) = name else { return plan_err!("{NAME_IS_TEXT}") };
        self.table(name)?;
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let name = match args.args.first() {
            Some(ColumnarValue::Scalar(n)) => n.try_as_str().flatten(),
            _ => None,
        };
        let Some(name) = name else { return plan_err!("{NAME_IS_TEXT}") };
        let table = self.table(name)?;
        let file = code_table_path(name).map_err(|m| plan_datafusion_err!("{m}"))?;
        let arrays = ColumnarValue::values_to_arrays(&args.args[1..])?;
        let texts = arrays.iter().map(|a| cast(a, &DataType::Utf8)).collect::<std::result::Result<Vec<_>, _>>()?;
        let old = texts[0].as_string::<i32>();
        let otherwise = texts.get(1).map(|t| t.as_string::<i32>());
        let new = (0..old.len()).map(|i| {
            if old.is_null(i) {
                return Ok(None);
            }
            match (table.get(old.value(i).trim()), otherwise) {
                (Some(new), _) => Ok(Some(new.as_str())),
                (None, Some(o)) => Ok(o.is_valid(i).then(|| o.value(i))),
                (None, None) => Err(exec_datafusion_err!("{NOT_FOUND}{file}")),
            }
        });
        Ok(ColumnarValue::Array(Arc::new(new.collect::<Result<StringArray>>()?)))
    }
}
