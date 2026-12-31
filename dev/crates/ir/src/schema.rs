use regex::Regex;
use std::sync::OnceLock;

use crate::IrError;

/// Strong column/parameter types supported by ClearPipe Phase 0.
/// `double` is for rates and results of models; there is no `float`, whose 7 digits are too few.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldType {
    String,
    Int64,
    Boolean,
    Date,
    Timestamp,
    Decimal { precision: u8, scale: i8 },
    Double,
}

impl FieldType {
    pub fn parse(raw: &str) -> Result<Self, IrError> {
        let s = raw.trim().to_ascii_lowercase();
        if s == "float" || s == "f32" || s == "f64" || s == "real" {
            return Err(IrError::ForbiddenFloatType {
                raw: raw.to_string(),
            });
        }
        match s.as_str() {
            "string" | "str" | "utf8" | "varchar" | "text" => Ok(Self::String),
            "int" | "int64" | "bigint" | "integer" => Ok(Self::Int64),
            "bool" | "boolean" => Ok(Self::Boolean),
            "date" => Ok(Self::Date),
            "double" => Ok(Self::Double),
            "timestamp" | "datetime" => Ok(Self::Timestamp),
            _ => {
                static DEC_RE: OnceLock<Regex> = OnceLock::new();
                let re = DEC_RE.get_or_init(|| {
                    Regex::new(r"^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$").expect("valid decimal regex")
                });
                if let Some(caps) = re.captures(&s) {
                    let precision: u8 = caps[1].parse().map_err(|_| IrError::InvalidType {
                        raw: raw.to_string(),
                    })?;
                    let scale: i8 = caps[2].parse().map_err(|_| IrError::InvalidType {
                        raw: raw.to_string(),
                    })?;
                    if precision == 0 || precision > 38 || scale < 0 || scale as u8 > precision {
                        return Err(IrError::InvalidType {
                            raw: raw.to_string(),
                        });
                    }
                    Ok(Self::Decimal { precision, scale })
                } else {
                    Err(IrError::InvalidType {
                        raw: raw.to_string(),
                    })
                }
            }
        }
    }

    /// SQL type keyword used when generating explicit `CAST(...)` expressions.
    pub fn to_sql_type(&self) -> String {
        match self {
            Self::String => "VARCHAR".to_string(),
            Self::Int64 => "BIGINT".to_string(),
            Self::Boolean => "BOOLEAN".to_string(),
            Self::Date => "DATE".to_string(),
            Self::Timestamp => "TIMESTAMP".to_string(),
            Self::Decimal { precision, scale } => format!("DECIMAL({precision}, {scale})"),
            Self::Double => "DOUBLE".to_string(),
        }
    }
}

/// The number nearest to a text such as `0.05`, `-3` or `1.5E-7`. `NaN` and infinity are no values, and
/// `-0` is 0, so that equal numbers are equal keys.
pub fn parse_double(text: &str) -> Option<f64> {
    let plain = text.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'-' | b'+' | b'e' | b'E'));
    text.parse::<f64>().ok().filter(|v| plain && v.is_finite()).map(|v| v + 0.0)
}

/// As in `[schema]`.
impl std::fmt::Display for FieldType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::String => write!(f, "string"),
            Self::Int64 => write!(f, "int"),
            Self::Boolean => write!(f, "boolean"),
            Self::Date => write!(f, "date"),
            Self::Timestamp => write!(f, "timestamp"),
            Self::Decimal { precision, scale } => write!(f, "decimal({precision}, {scale})"),
            Self::Double => write!(f, "double"),
        }
    }
}

/// Column definition parsed from TOML shorthand like `"string! pii"` or `"decimal(18, 2)?"`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSpec {
    pub name: String,
    pub field_type: FieldType,
    pub nullable: bool,
    pub pii: bool,
}

/// Parse ClearPipe schema shorthand syntax:
/// - `"string! pii"` -> non-null string tagged as PII
/// - `"decimal(18, 2)?"` -> nullable decimal(18, 2)
/// - `"timestamp"` -> uses `default_nullable` from `clearpipe.toml` (default `false`)
pub fn parse_column_spec(
    name: &str,
    shorthand: &str,
    default_nullable: bool,
) -> Result<ColumnSpec, IrError> {
    let trimmed = shorthand.trim();
    if trimmed.is_empty() {
        return Err(IrError::InvalidSchema {
            column: name.to_string(),
            message: "empty column type shorthand".to_string(),
        });
    }

    // Split optional trailing flags like `pii` while keeping `decimal(18, 2)` intact.
    let (type_part, flags_part) = if let Some(close_paren) = trimmed.find(')') {
        let mut split_at = close_paren + 1;
        if let Some(ch) = trimmed[split_at..].chars().next() {
            if ch == '!' || ch == '?' {
                split_at += ch.len_utf8();
            }
        }
        (&trimmed[..split_at], trimmed[split_at..].trim())
    } else {
        match trimmed.split_once(char::is_whitespace) {
            Some((head, tail)) => (head.trim(), tail.trim()),
            None => (trimmed, ""),
        }
    };

    let (base_type, nullable) = if let Some(stripped) = type_part.strip_suffix('!') {
        (stripped, false)
    } else if let Some(stripped) = type_part.strip_suffix('?') {
        (stripped, true)
    } else {
        (type_part, default_nullable)
    };

    let field_type = FieldType::parse(base_type).map_err(|e| match e {
        IrError::InvalidType { .. } => IrError::InvalidSchema { column: name.to_string(), message: e.to_string() },
        e => e,
    })?;
    let mut pii = false;
    for flag in flags_part.split_whitespace() {
        if flag.eq_ignore_ascii_case("pii") {
            pii = true;
        } else {
            return Err(IrError::InvalidSchema {
                column: name.to_string(),
                message: format!("unknown schema flag '{flag}'"),
            });
        }
    }

    Ok(ColumnSpec {
        name: name.to_string(),
        field_type,
        nullable,
        pii,
    })
}
