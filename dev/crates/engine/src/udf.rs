use std::sync::Arc;

use chrono::NaiveDate;
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int64Array, LargeStringArray,
    StringArray, StringViewArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{plan_err, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;

/// Rounding mode applied by ClearPipe exact integer `Decimal128` rounding UDFs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum RoundingMode {
    HalfUp,
    HalfEven,
    Trunc,
}

impl RoundingMode {
    fn sql_name(self) -> &'static str {
        match self {
            Self::HalfUp => "round_half_up",
            Self::HalfEven => "round_half_even",
            Self::Trunc => "trunc_dec",
        }
    }

    fn apply_decimal(self, val: i128, cur_scale: i8, target_scale: i8) -> i128 {
        match self {
            Self::HalfUp => round_decimal_half_up(val, cur_scale, target_scale),
            Self::HalfEven => round_decimal_half_even(val, cur_scale, target_scale),
            Self::Trunc => trunc_decimal(val, cur_scale, target_scale),
        }
    }

    fn apply_f64(self, v: f64, target_scale: i8) -> f64 {
        let factor = 10f64.powi(target_scale as i32);
        match self {
            Self::HalfUp => (v * factor).round() / factor,
            Self::HalfEven => (v * factor).round_ties_even() / factor,
            Self::Trunc => (v * factor).trunc() / factor,
        }
    }
}

/// Register ClearPipe built-in SQL UDFs and DataStage compatibility functions.
pub fn register_builtin_udfs(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(DecimalRoundUdf::new(RoundingMode::HalfUp)));
    ctx.register_udf(ScalarUDF::from(DecimalRoundUdf::new(RoundingMode::HalfEven)));
    ctx.register_udf(ScalarUDF::from(DecimalRoundUdf::new(RoundingMode::Trunc)));
    ctx.register_udf(ScalarUDF::from(NullToEmptyUdf::new()));
    ctx.register_udf(ScalarUDF::from(NullToZeroUdf::new()));
    ctx.register_udf(ScalarUDF::from(DsFieldUdf::new()));
    ctx.register_udf(ScalarUDF::from(IsValidUdf::new()));
    ctx.register_udf(ScalarUDF::from(MaskPiiUdf::new()));
    ctx.register_udf(ScalarUDF::from(TokenizePiiUdf::new(&machine_env())));
    ctx.register_udf(ScalarUDF::from(DsSliceUdf::new("ds_left", true)));
    ctx.register_udf(ScalarUDF::from(DsSliceUdf::new("ds_right", false)));
    ctx.register_udf(ScalarUDF::from(PadStringUdf::new()));
    ctx.register_udf(ScalarUDF::from(CheckHkidUdf::new()));
    ctx.register_udf(ScalarUDF::from(NormCdfUdf::new()));
    ctx.register_udf(ScalarUDF::from(NormInvUdf::new()));
    ctx.register_udf(ScalarUDF::from(ToFloatUdf::new()));
    crate::stop::register(ctx);
    crate::regexp::register(ctx);
    crate::moments::register(ctx);
    crate::tree_get::register(ctx);
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DecimalRoundUdf {
    mode: RoundingMode,
    signature: Signature,
}

impl DecimalRoundUdf {
    fn new(mode: RoundingMode) -> Self {
        Self {
            mode,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for DecimalRoundUdf {
    fn name(&self) -> &str {
        self.mode.sql_name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if arg_types.len() != 2 {
            return plan_err!("{} expects exactly 2 arguments (value, scale)", self.name());
        }
        match &arg_types[0] {
            DataType::Decimal128(p, s) => Ok(DataType::Decimal128(*p, *s)),
            DataType::Float64 | DataType::Float32 => Ok(DataType::Float64),
            DataType::Int64 => Ok(DataType::Int64),
            other => plan_err!("{} does not support input type {other}", self.name()),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let val_arr = &arrays[0];
        let scale_arr = &arrays[1];

        match val_arr.data_type() {
            DataType::Decimal128(p, s) => {
                let dec_arr = val_arr
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .expect("Decimal128Array");
                let sc_arr = scale_arr
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| {
                        datafusion::error::DataFusionError::Plan(format!(
                            "{} second argument (scale) must be Int64",
                            self.name()
                        ))
                    })?;

                let mode = self.mode;
                let out: Decimal128Array = dec_arr
                    .iter()
                    .zip(sc_arr.iter())
                    .map(|(v_opt, sc_opt)| match (v_opt, sc_opt) {
                        (Some(v), Some(target_scale)) => {
                            Some(mode.apply_decimal(v, *s, target_scale as i8))
                        }
                        _ => None,
                    })
                    .collect::<Decimal128Array>()
                    .with_precision_and_scale(*p, *s)?;

                Ok(ColumnarValue::Array(Arc::new(out) as ArrayRef))
            }
            DataType::Float64 => {
                let flt_arr = val_arr
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .expect("Float64Array");
                let sc_arr = scale_arr
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| {
                        datafusion::error::DataFusionError::Plan(format!(
                            "{} second argument (scale) must be Int64",
                            self.name()
                        ))
                    })?;
                let mode = self.mode;
                let out: Float64Array = flt_arr
                    .iter()
                    .zip(sc_arr.iter())
                    .map(|(v_opt, sc_opt)| match (v_opt, sc_opt) {
                        (Some(v), Some(target_scale)) => {
                            Some(mode.apply_f64(v, target_scale as i8))
                        }
                        _ => None,
                    })
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(out) as ArrayRef))
            }
            DataType::Int64 => Ok(ColumnarValue::Array(Arc::clone(val_arr))),
            other => plan_err!("{} unsupported runtime type {other}", self.name()),
        }
    }
}

/// DataStage `NullToEmpty(s)` compatibility UDF.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NullToEmptyUdf {
    signature: Signature,
}

impl NullToEmptyUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NullToEmptyUdf {
    fn name(&self) -> &str {
        "nulltoempty"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let arr = &arrays[0];
        let mut out = Vec::with_capacity(arr.len());
        for i in 0..arr.len() {
            if arr.is_null(i) {
                out.push(Some(String::new()));
            } else {
                out.push(Some(read_str_cell(arr, i)?));
            }
        }
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(out))))
    }
}

/// DataStage `NullToZero(x)` compatibility UDF for `Decimal128` / `Int64` / `Float64`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NullToZeroUdf {
    signature: Signature,
}

impl NullToZeroUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NullToZeroUdf {
    fn name(&self) -> &str {
        "nulltozero"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match &arg_types[0] {
            DataType::Decimal128(p, s) => Ok(DataType::Decimal128(*p, *s)),
            DataType::Int64 => Ok(DataType::Int64),
            DataType::Float64 => Ok(DataType::Float64),
            other => plan_err!("nulltozero does not support type {other}"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let arr = &arrays[0];
        match arr.data_type() {
            DataType::Decimal128(p, s) => {
                let d = arr.as_any().downcast_ref::<Decimal128Array>().unwrap();
                let out: Decimal128Array = d
                    .iter()
                    .map(|v| Some(v.unwrap_or(0)))
                    .collect::<Decimal128Array>()
                    .with_precision_and_scale(*p, *s)?;
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            DataType::Int64 => {
                let n = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                let out: Int64Array = n.iter().map(|v| Some(v.unwrap_or(0))).collect();
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            DataType::Float64 => {
                let f = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                let out: Float64Array = f.iter().map(|v| Some(v.unwrap_or(0.0))).collect();
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            other => plan_err!("nulltozero unsupported type {other}"),
        }
    }
}

/// DataStage `DS_FIELD(str, delim, n)` (1-based token extraction by delimiter).
#[derive(Debug, PartialEq, Eq, Hash)]
struct DsFieldUdf {
    signature: Signature,
}

impl DsFieldUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(3, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for DsFieldUdf {
    fn name(&self) -> &str {
        "ds_field"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let str_arr = &arrays[0];
        let delim_arr = &arrays[1];
        let idx_arr = arrays[2]
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Plan(
                    "ds_field 3rd argument (occurrence) must be Int64".to_string(),
                )
            })?;

        let mut out = Vec::with_capacity(str_arr.len());
        for i in 0..str_arr.len() {
            if str_arr.is_null(i) || delim_arr.is_null(i) || idx_arr.is_null(i) {
                out.push(None);
                continue;
            }
            let s = read_str_cell(str_arr, i)?;
            let delim = read_str_cell(delim_arr, i)?;
            let occ = idx_arr.value(i);
            if occ <= 0 {
                out.push(Some(String::new()));
            } else {
                let piece = s
                    .split(&delim)
                    .nth((occ - 1) as usize)
                    .unwrap_or("")
                    .to_string();
                out.push(Some(piece));
            }
        }
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(out))))
    }
}

/// DataStage `IsValid(kind, str)` compatibility UDF supporting `'date'`, `'int'`, `'decimal'`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct IsValidUdf {
    signature: Signature,
}

impl IsValidUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for IsValidUdf {
    fn name(&self) -> &str {
        "isvalid"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let kind_arr = &arrays[0];
        let val_arr = &arrays[1];

        let mut out = Vec::with_capacity(val_arr.len());
        for i in 0..val_arr.len() {
            if kind_arr.is_null(i) || val_arr.is_null(i) {
                out.push(Some(false));
                continue;
            }
            let kind = read_str_cell(kind_arr, i)?.to_ascii_lowercase();
            let v = read_str_cell(val_arr, i)?;
            let ok = match kind.as_str() {
                "date" => NaiveDate::parse_from_str(v.trim(), "%Y-%m-%d").is_ok(),
                "int" | "int64" | "bigint" => v.trim().parse::<i64>().is_ok(),
                "decimal" => is_valid_decimal(v.trim()),
                _ => false,
            };
            out.push(Some(ok));
        }
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))))
    }
}

/// DataStage `mask_pii(str)` irreversible PII masking UDF.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MaskPiiUdf {
    signature: Signature,
}

impl MaskPiiUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MaskPiiUdf {
    fn name(&self) -> &str {
        "mask_pii"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let arr = &arrays[0];
        let mut out = Vec::with_capacity(arr.len());
        for i in 0..arr.len() {
            if arr.is_null(i) {
                out.push(None);
            } else {
                out.push(Some(operators::mask_pii_value(&read_str_cell(arr, i)?)));
            }
        }
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(out))))
    }
}

/// Deterministic keyed `tokenize_pii(str)` UDF for Reject / UAT reconciliation.
/// The environment variable with the key that tokens of personal data are made with.
pub const TOKEN_KEY: &str = "CLEARPIPE_PII_KEY";
/// Everybody who has the program knows this key, so its tokens hide nothing from them.
pub(crate) const DEV_TOKEN_KEY: &str = "clearpipe_dev_pii_key";

/// Whether tokens would be made with the key that is written in the program.
pub fn token_key_is_built_in() -> bool {
    std::env::var(TOKEN_KEY).map_or(true, |k| k.trim().is_empty())
}

/// The key for work in this environment. Only `dev` may do without one of its own: with the key in
/// the program, a token of a value with few possibilities, such as an identity card number, is
/// turned back into the value in seconds.
pub fn token_key(env: &str) -> std::result::Result<String, String> {
    match std::env::var(TOKEN_KEY).ok().filter(|k| !k.trim().is_empty()) {
        Some(key) => Ok(key),
        None if env == "dev" => Ok(DEV_TOKEN_KEY.to_string()),
        None => Err(format!(
            "NO_TOKEN_KEY: tokens of personal data need a key of their own in the environment '{env}'. Set the environment variable {TOKEN_KEY} to a long random text, the same on every machine of this environment (for example the output of: openssl rand -hex 32), and start again. Only the environment 'dev' works without it"
        )),
    }
}

/// The environment of this machine, for work that names none.
fn machine_env() -> String {
    std::env::var(ir::defaults::ENVIRONMENT).ok().map(|e| e.trim().to_string()).filter(|e| !e.is_empty()).unwrap_or_else(|| "dev".to_string())
}

/// Let `TOKENIZE_PII` of this context make tokens for work in this environment.
pub fn tokens_for(ctx: &SessionContext, env: &str) {
    ctx.register_udf(ScalarUDF::from(TokenizePiiUdf::new(env)));
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TokenizePiiUdf {
    signature: Signature,
    env: String,
}

impl TokenizePiiUdf {
    fn new(env: &str) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            env: env.to_string(),
        }
    }
}

impl ScalarUDFImpl for TokenizePiiUdf {
    fn name(&self) -> &str {
        "tokenize_pii"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let arr = &arrays[0];
        // Asked here, so that work that makes no token needs no key.
        let key = token_key(&self.env).map_err(datafusion::error::DataFusionError::Execution)?;
        let mut out = Vec::with_capacity(arr.len());
        for i in 0..arr.len() {
            if arr.is_null(i) {
                out.push(None);
            } else {
                out.push(Some(operators::tokenize_pii_value(
                    &read_str_cell(arr, i)?,
                    &key,
                )));
            }
        }
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(out))))
    }
}

/// The shape of a value and a mark that is the same for equal values: `陳**~3f9a1c0b`, so that joins and
/// counts stay right. Not one of the functions that SQL can call: with it, a value could be guessed.
#[derive(PartialEq, Eq, Hash)]
struct ShapeUdf {
    signature: Signature,
    key: String,
}

/// Its key must not get into a plan or a message.
impl std::fmt::Debug for ShapeUdf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ShapeUdf")
    }
}

pub(crate) fn shape_and_mark(raw: &str, key: &str) -> String {
    format!("{}~{}", operators::shape_of(raw), &operators::tokenize_pii_value(raw, key)[4..])
}

pub(crate) fn shape_udf(key: &str) -> ScalarUDF {
    ScalarUDF::from(ShapeUdf { signature: Signature::any(1, Volatility::Immutable), key: key.to_string() })
}

impl ScalarUDFImpl for ShapeUdf {
    fn name(&self) -> &str {
        "covered"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let arr = &arrays[0];
        let cover = |i: usize| -> Result<Option<String>> {
            if arr.is_null(i) {
                return Ok(None);
            }
            let raw = read_str_cell(arr, i)?;
            Ok(Some(shape_and_mark(&raw, &self.key)))
        };
        let out: Vec<Option<String>> = (0..arr.len()).map(cover).collect::<Result<_>>()?;
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(out))))
    }
}

/// DataStage `ds_left(str, n)` / `ds_right(str, n)` UTF-8 character slicing UDF.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DsSliceUdf {
    sql_name: &'static str,
    from_left: bool,
    signature: Signature,
}

impl DsSliceUdf {
    fn new(sql_name: &'static str, from_left: bool) -> Self {
        Self {
            sql_name,
            from_left,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for DsSliceUdf {
    fn name(&self) -> &str {
        self.sql_name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let s_arr = &arrays[0];
        let n_arr = arrays[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Plan(format!(
                    "{} 2nd argument must be Int64",
                    self.sql_name
                ))
            })?;
        let mut out = Vec::with_capacity(s_arr.len());
        for i in 0..s_arr.len() {
            if s_arr.is_null(i) || n_arr.is_null(i) {
                out.push(None);
                continue;
            }
            let s = read_str_cell(s_arr, i)?;
            let n = n_arr.value(i).max(0) as usize;
            let chars: Vec<char> = s.chars().collect();
            let sliced: String = if self.from_left {
                chars.into_iter().take(n).collect()
            } else {
                let skip = chars.len().saturating_sub(n);
                chars.into_iter().skip(skip).collect()
            };
            out.push(Some(sliced));
        }
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(out))))
    }
}

/// DataStage `padstring(str, len, pad_char)` right-padding UDF.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PadStringUdf {
    signature: Signature,
}

impl PadStringUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(3, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for PadStringUdf {
    fn name(&self) -> &str {
        "padstring"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let s_arr = &arrays[0];
        let len_arr = arrays[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Plan(
                    "padstring 2nd argument must be Int64".to_string(),
                )
            })?;
        let pad_arr = &arrays[2];
        let mut out = Vec::with_capacity(s_arr.len());
        for i in 0..s_arr.len() {
            if s_arr.is_null(i) || len_arr.is_null(i) || pad_arr.is_null(i) {
                out.push(None);
                continue;
            }
            let mut s = read_str_cell(s_arr, i)?;
            let target_len = len_arr.value(i).max(0) as usize;
            let pad_ch = read_str_cell(pad_arr, i)?.chars().next().unwrap_or(' ');
            while s.chars().count() < target_len {
                s.push(pad_ch);
            }
            out.push(Some(s));
        }
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(out))))
    }
}

/// Hong Kong Identity Card validator (`check_hkid(str)`) using official weighted mod-11 formula.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CheckHkidUdf {
    signature: Signature,
}

impl CheckHkidUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CheckHkidUdf {
    fn name(&self) -> &str {
        "check_hkid"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let arr = &arrays[0];
        let mut out = Vec::with_capacity(arr.len());
        for i in 0..arr.len() {
            if arr.is_null(i) {
                out.push(Some(false));
            } else {
                out.push(Some(is_valid_hkid(&read_str_cell(arr, i)?)));
            }
        }
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))))
    }
}

/// Validate a Hong Kong Identity Card number (`1–2` letters + `6` digits + check digit `0–9`/`A`,
/// optional parentheses around check digit).
pub fn is_valid_hkid(raw: &str) -> bool {
    let cleaned: String = raw
        .trim()
        .to_ascii_uppercase()
        .chars()
        .filter(|c| *c != '(' && *c != ')' && *c != ' ')
        .collect();
    let bytes = cleaned.as_bytes();
    let (prefix_val, second_val, digits, check_b) = match bytes.len() {
        8 => {
            if !bytes[0].is_ascii_uppercase() || !bytes[1..7].iter().all(|b| b.is_ascii_digit()) {
                return false;
            }
            (36i32, (bytes[0] - b'A' + 10) as i32, &bytes[1..7], bytes[7])
        }
        9 => {
            if !bytes[0].is_ascii_uppercase()
                || !bytes[1].is_ascii_uppercase()
                || !bytes[2..8].iter().all(|b| b.is_ascii_digit())
            {
                return false;
            }
            (
                (bytes[0] - b'A' + 10) as i32,
                (bytes[1] - b'A' + 10) as i32,
                &bytes[2..8],
                bytes[8],
            )
        }
        _ => return false,
    };

    let check_val = if check_b == b'A' {
        10i32
    } else if check_b.is_ascii_digit() {
        (check_b - b'0') as i32
    } else {
        return false;
    };

    let mut sum = prefix_val * 9 + second_val * 8;
    for (i, &d) in digits.iter().enumerate() {
        sum += (d - b'0') as i32 * (7 - i as i32);
    }
    sum += check_val;
    sum % 11 == 0
}

fn read_str_cell(arr: &ArrayRef, row: usize) -> Result<String> {
    match arr.data_type() {
        DataType::Utf8 => Ok(arr.as_any().downcast_ref::<StringArray>().unwrap().value(row).to_string()),
        DataType::LargeUtf8 => Ok(arr.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row).to_string()),
        DataType::Utf8View => Ok(arr.as_any().downcast_ref::<StringViewArray>().unwrap().value(row).to_string()),
        other => plan_err!("expected string column, got {other}"),
    }
}

fn is_valid_decimal(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    let unsigned = s.strip_prefix('-').or_else(|| s.strip_prefix('+')).unwrap_or(s);
    let (int_p, frac_p) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    !int_p.is_empty()
        && int_p.bytes().all(|b| b.is_ascii_digit())
        && frac_p.bytes().all(|b| b.is_ascii_digit())
}

/// Exact integer `HALF_UP` (standard round half away from zero) for `Decimal128`.
pub fn round_decimal_half_up(val: i128, cur_scale: i8, target_scale: i8) -> i128 {
    if cur_scale <= target_scale {
        return val;
    }
    let diff = (cur_scale - target_scale) as u32;
    let divisor = 10i128.pow(diff) as u128;
    let half = divisor / 2;
    let neg = val < 0;
    let abs_val = val.unsigned_abs();
    let mut q = abs_val / divisor;
    let r = abs_val % divisor;
    if r >= half {
        q += 1;
    }
    let rounded_abs = (q * divisor) as i128;
    if neg { -rounded_abs } else { rounded_abs }
}

/// Exact integer `HALF_EVEN` (banker's rounding) for `Decimal128`.
pub fn round_decimal_half_even(val: i128, cur_scale: i8, target_scale: i8) -> i128 {
    if cur_scale <= target_scale {
        return val;
    }
    let diff = (cur_scale - target_scale) as u32;
    let divisor = 10i128.pow(diff) as u128;
    let half = divisor / 2;
    let neg = val < 0;
    let abs_val = val.unsigned_abs();
    let mut q = abs_val / divisor;
    let r = abs_val % divisor;
    if r > half || (r == half && q % 2 == 1) {
        q += 1;
    }
    let rounded_abs = (q * divisor) as i128;
    if neg { -rounded_abs } else { rounded_abs }
}

/// Exact integer truncation toward zero for `Decimal128`.
pub fn trunc_decimal(val: i128, cur_scale: i8, target_scale: i8) -> i128 {
    if cur_scale <= target_scale {
        return val;
    }
    let diff = (cur_scale - target_scale) as u32;
    let divisor = 10i128.pow(diff) as u128;
    let neg = val < 0;
    let q = val.unsigned_abs() / divisor;
    let trunc_abs = (q * divisor) as i128;
    if neg { -trunc_abs } else { trunc_abs }
}

/// `to_float(x)`: a number as floating point, for the steps of a model formula. Columns cannot hold
/// the result; a mapping casts it back to its decimal type.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToFloatUdf {
    signature: Signature,
}

impl ToFloatUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ToFloatUdf {
    fn name(&self) -> &str {
        "to_float"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        check_numeric_arg(self.name(), arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_float_unary(args, |x| Ok(x))
    }
}

/// Standard normal cumulative distribution function `norm_cdf(x)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NormCdfUdf {
    signature: Signature,
}

impl NormCdfUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NormCdfUdf {
    fn name(&self) -> &str {
        "norm_cdf"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        check_numeric_arg(self.name(), arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_float_unary(args, |x| Ok(norm_cdf(x)))
    }
}

/// Inverse standard normal cumulative distribution function `norm_inv(p)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NormInvUdf {
    signature: Signature,
}

impl NormInvUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NormInvUdf {
    fn name(&self) -> &str {
        "norm_inv"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        check_numeric_arg(self.name(), arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_float_unary(args, |p| norm_inv(p).map_err(|e| datafusion::error::DataFusionError::Execution(e)))
    }
}

fn check_numeric_arg(name: &str, arg_types: &[DataType]) -> Result<DataType> {
    if arg_types.len() != 1 {
        return plan_err!("{name} expects 1 argument");
    }
    match &arg_types[0] {
        DataType::Null
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => Ok(DataType::Float64),
        t if t.is_integer() => Ok(DataType::Float64),
        other => plan_err!("{name} expects a numeric argument, got {other}"),
    }
}

fn invoke_float_unary(
    args: ScalarFunctionArgs,
    f: impl Fn(f64) -> Result<f64>,
) -> Result<ColumnarValue> {
    let is_scalar = matches!(&args.args[0], ColumnarValue::Scalar(_));
    let arr = match &args.args[0] {
        ColumnarValue::Scalar(s) => s.to_array_of_size(1)?,
        ColumnarValue::Array(a) => Arc::clone(a),
    };
    let cast_arr = cast(&arr, &DataType::Float64)?;
    let floats = cast_arr
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| datafusion::error::DataFusionError::Internal("cast to Float64 failed".to_string()))?;
    if is_scalar {
        let out = if floats.is_null(0) {
            None
        } else {
            Some(f(floats.value(0))?)
        };
        return Ok(ColumnarValue::Scalar(ScalarValue::Float64(out)));
    }
    let mut out = Vec::with_capacity(floats.len());
    for v in floats.iter() {
        out.push(match v {
            Some(x) => Some(f(x)?),
            None => None,
        });
    }
    Ok(ColumnarValue::Array(Arc::new(Float64Array::from(out)) as ArrayRef))
}

#[inline]
fn horner8(r: f64, c: &[f64; 8]) -> f64 {
    ((((((c[7] * r + c[6]) * r + c[5]) * r + c[4]) * r + c[3]) * r + c[2]) * r + c[1]) * r + c[0]
}

/// Standard normal cumulative distribution function.
pub fn norm_cdf(x: f64) -> f64 {
    // Using erfc avoids cancellation deep in the left tail.
    0.5 * libm::erfc(-x * std::f64::consts::FRAC_1_SQRT_2)
}

/// Inverse standard normal cumulative distribution function (Wichura AS 241 PPND16 + Halley step).
pub fn norm_inv(p: f64) -> std::result::Result<f64, String> {
    const FRAC_1_SQRT_2PI: f64 = 0.39894228040143267794;
    const A: [f64; 8] = [
        3.3871328727963666080e+0,
        1.3314166789178437745e+2,
        1.9715909503065514427e+3,
        1.3731693765509461125e+4,
        4.5921953931549871457e+4,
        6.7265770927008700853e+4,
        3.3430575583588128105e+4,
        2.5090809287301226727e+3,
    ];
    const B: [f64; 8] = [
        1.0,
        4.2313330701600911252e+1,
        6.8718700749205790830e+2,
        5.3941960214247511077e+3,
        2.1213794301586595867e+4,
        3.9307895800092710610e+4,
        2.8729085735721942674e+4,
        5.2264952788528545610e+3,
    ];
    const C: [f64; 8] = [
        1.42343711074968357734e+0,
        4.63033784615654529590e+0,
        5.76949722146069140550e+0,
        3.64784832476320460504e+0,
        1.27045825245236838258e+0,
        2.41780725177450611770e-1,
        2.27238449892691845833e-2,
        7.74545014278341407640e-4,
    ];
    const D: [f64; 8] = [
        1.0,
        2.05319162663775882187e+0,
        1.67638483018380384940e+0,
        6.89767334985100004550e-1,
        1.48103976427480074590e-1,
        1.51986665636164571966e-2,
        5.47593808499534494600e-4,
        1.05075007164441684324e-9,
    ];
    const E: [f64; 8] = [
        6.65790464350110377720e+0,
        5.46378491116411436990e+0,
        1.78482653991729133580e+0,
        2.96560571828504891230e-1,
        2.65321895265761230930e-2,
        1.24266094738807843860e-3,
        2.71155556874348757815e-5,
        2.01033439929228813265e-7,
    ];
    const F: [f64; 8] = [
        1.0,
        5.99832206555887937690e-1,
        1.36929880922735805310e-1,
        1.48753612908506148525e-2,
        7.86869131145613259100e-4,
        1.84631831751005468180e-5,
        1.42151175831644588870e-7,
        2.04426310338993978564e-15,
    ];

    if p.is_nan() || !(0.0..=1.0).contains(&p) {
        return Err(format!("norm_inv needs a probability from 0 to 1, got {p}"));
    }
    if p == 0.0 {
        return Ok(f64::NEG_INFINITY);
    }
    if p == 1.0 {
        return Ok(f64::INFINITY);
    }

    let q = p - 0.5;
    let mut x = if q.abs() <= 0.425 {
        let r = 0.180625 - q * q;
        q * horner8(r, &A) / horner8(r, &B)
    } else {
        let tail = if q < 0.0 { p } else { 1.0 - p };
        let r = (-tail.ln()).sqrt();
        let val = if r <= 5.0 {
            let r = r - 1.6;
            horner8(r, &C) / horner8(r, &D)
        } else {
            let r = r - 5.0;
            horner8(r, &E) / horner8(r, &F)
        };
        if q < 0.0 { -val } else { val }
    };

    // Evaluate the residual on the smaller tail to avoid cancellation near p = 1.
    let tail_err = |z: f64| if p <= 0.5 { norm_cdf(z) - p } else { (1.0 - p) - norm_cdf(-z) };
    let err = tail_err(x);
    if err != 0.0 {
        let pdf = (-0.5 * x * x).exp() * FRAC_1_SQRT_2PI;
        // Skip refinement in extreme subnormal tails where pdf underflow or erfc rounding could degrade PPND16.
        if pdf > f64::MIN_POSITIVE * 1e6 {
            let u = err / pdf;
            let denom = 1.0 + 0.5 * x * u;
            if u.is_finite() && denom.is_finite() && denom > 0.5 {
                let cand = x - u / denom;
                if cand.is_finite() && tail_err(cand).abs() < err.abs() {
                    x = cand;
                }
            }
        }
    }
    Ok(x)
}

/// Work out a condition that has no columns, such as `10 > 9 AND 'a' IN ('a', 'b')`. NULL is false.
pub fn is_true(condition: &str) -> anyhow::Result<bool> {
    use datafusion::arrow::array::{AsArray, RecordBatchOptions};
    use datafusion::arrow::{datatypes::Schema, record_batch::RecordBatch};
    static CTX: std::sync::LazyLock<SessionContext> = std::sync::LazyLock::new(|| {
        let ctx = SessionContext::new();
        register_builtin_udfs(&ctx);
        ctx
    });
    let empty = datafusion::common::DFSchema::empty();
    let expr = crate::moments::dates_and_times(CTX.parse_sql_expr(condition, &empty)?, &empty)?;
    let expr = CTX.create_physical_expr(expr, &empty)?;
    let one = RecordBatchOptions::new().with_row_count(Some(1));
    let row = RecordBatch::try_new_with_options(std::sync::Arc::new(Schema::empty()), vec![], &one)?;
    let out = expr.evaluate(&row)?.into_array(1)?;
    match out.data_type() {
        DataType::Null => Ok(false),
        DataType::Boolean => Ok(!out.is_null(0) && out.as_boolean().value(0)),
        other => anyhow::bail!("the result must be true or false, not {other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    fn assert_rel_close(actual: f64, expected: f64, tol: f64) {
        let denom = expected.abs().max(f64::MIN_POSITIVE);
        let rel = (actual - expected).abs() / denom;
        assert!(
            rel < tol,
            "actual={actual:e}, expected={expected:e}, rel={rel:e} >= {tol:e}"
        );
    }

    #[test]
    fn norm_cdf_and_inv_match_scipy_reference_values() {
        assert_rel_close(norm_inv(0.999).unwrap(), 3.090232306167813, 1e-14);
        assert_rel_close(norm_inv(0.0005).unwrap(), -3.2905267314919255, 1e-14);
        assert_rel_close(norm_inv(0.01).unwrap(), -2.3263478740408408, 1e-14);
        assert_rel_close(norm_cdf(-3.090232306167813), 0.001, 1e-14);
        assert_rel_close(norm_cdf(-10.0), 7.619853024160527e-24, 1e-14);
        assert_eq!(norm_cdf(0.0), 0.5);
        assert_eq!(norm_inv(0.5).unwrap(), 0.0);
        assert_eq!(norm_inv(0.0).unwrap(), f64::NEG_INFINITY);
        assert_eq!(norm_inv(1.0).unwrap(), f64::INFINITY);
    }

    #[test]
    fn norm_round_trips_across_full_tail_range() {
        for x in [-37.0, -20.0, -10.0, -5.0, -3.090232306167813, -1.0, 0.0, 1.0, 3.090232306167813, 5.0, 8.0] {
            let p = norm_cdf(x);
            let back = norm_inv(p).unwrap();
            if x == 0.0 {
                assert_eq!(back, 0.0);
            } else {
                // Near p = 1 an f64 cannot hold more digits of the tail, whatever the method.
                let pdf = (-0.5 * x * x).exp() * 0.3989422804014327;
                let held = if x > 0.0 { 2.0 * f64::EPSILON / (pdf * x) } else { 0.0 };
                assert_rel_close(back, x, held.max(1e-14));
            }
        }
        for p in [1e-300, 1e-100, 1e-20, 1e-10, 0.0005, 0.01, 0.25, 0.5, 0.75, 0.99, 0.999, 1.0 - 1e-12, 1.0 - 1e-16] {
            let x = norm_inv(p).unwrap();
            assert!(x.is_finite(), "p={p:e} gave non-finite {x}");
            if p <= 0.5 {
                assert_rel_close(norm_cdf(x), p, 1e-12);
            } else {
                assert_rel_close(norm_cdf(-x), 1.0 - p, 1e-12);
                assert_rel_close(norm_cdf(x), p, 1e-14);
            }
        }
    }

    #[test]
    fn norm_inv_rejects_invalid_probabilities() {
        for bad in [-0.01, -1e-300, 1.01, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let err = norm_inv(bad).unwrap_err();
            assert!(
                err.starts_with("norm_inv needs a probability from 0 to 1, got "),
                "unexpected error for {bad}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn norm_udfs_work_on_scalars_columns_decimals_ints_and_nulls() {
        let ctx = SessionContext::new();
        register_builtin_udfs(&ctx);

        let b = ctx
            .sql("SELECT NORM_CDF(0) AS c0, NORM_CDF(-10.0) AS cm10, NORM_INV(0.999) AS i999, NORM_CDF(NULL) AS cn, NORM_INV(NULL) AS inull")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let col_f64 = |i: usize| b[0].column(i).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(col_f64(0).value(0), 0.5);
        assert_rel_close(col_f64(1).value(0), 7.619853024160527e-24, 1e-14);
        assert_rel_close(col_f64(2).value(0), 3.090232306167813, 1e-14);
        assert!(col_f64(3).is_null(0));
        assert!(col_f64(4).is_null(0));

        let schema = Arc::new(Schema::new(vec![
            Field::new("p_dec", DataType::Decimal128(10, 4), true),
            Field::new("x_int", DataType::Int64, true),
            Field::new("x_flt", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(
                    Decimal128Array::from(vec![Some(9990), Some(5), None])
                        .with_precision_and_scale(10, 4)
                        .unwrap(),
                ),
                Arc::new(Int64Array::from(vec![Some(0), Some(-10), None])),
                Arc::new(Float64Array::from(vec![Some(-3.090232306167813), None, Some(0.0)])),
            ],
        )
        .unwrap();
        ctx.register_batch("t", batch).unwrap();
        let b2 = ctx
            .sql("SELECT NORM_INV(p_dec) AS inv, NORM_CDF(x_int) AS ci, NORM_CDF(x_flt) AS cf FROM t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let inv = b2[0].column(0).as_any().downcast_ref::<Float64Array>().unwrap();
        let ci = b2[0].column(1).as_any().downcast_ref::<Float64Array>().unwrap();
        let cf = b2[0].column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_rel_close(inv.value(0), 3.090232306167813, 1e-14);
        assert_rel_close(inv.value(1), -3.2905267314919255, 1e-14);
        assert!(inv.is_null(2));
        assert_eq!(ci.value(0), 0.5);
        assert_rel_close(ci.value(1), 7.619853024160527e-24, 1e-14);
        assert!(ci.is_null(2));
        assert_rel_close(cf.value(0), 0.001, 1e-14);
        assert!(cf.is_null(1));
        assert_eq!(cf.value(2), 0.5);

        let err = match ctx.sql("SELECT NORM_INV(1.5)").await {
            Ok(df) => df.collect().await.unwrap_err().to_string(),
            Err(e) => e.to_string(),
        };
        assert!(err.contains("norm_inv needs a probability from 0 to 1, got 1.5"), "{err}");
    }

    /// DataFusion 55 took `b AND c` together, and gave the wrong rows without a message.
    #[tokio::test]
    async fn distinct_from_ends_before_and_and_or() {
        let ctx = SessionContext::new();
        for (sql, right) in [("a IS NOT DISTINCT FROM b AND c", "(a IS NOT DISTINCT FROM b) AND c"), ("a IS DISTINCT FROM b OR c", "(a IS DISTINCT FROM b) OR c")] {
            let all = "(VALUES (true), (false), (NULL))";
            let wrong = format!("SELECT 1 FROM {all} x(a), {all} y(b), {all} z(c) WHERE ({sql}) IS DISTINCT FROM ({right})");
            let rows: usize = ctx.sql(&wrong).await.unwrap().collect().await.unwrap().iter().map(|b| b.num_rows()).sum();
            assert_eq!(rows, 0, "{sql}");
        }
    }
}
