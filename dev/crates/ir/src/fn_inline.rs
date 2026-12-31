use std::collections::HashMap;

use crate::schema::FieldType;
use crate::IrError;

/// Inline SQL expression function declared via `~~~~toml fn`.
#[derive(Debug, Clone)]
pub struct FnDef {
    pub name: String,
    pub params: Vec<(String, FieldType)>,
    pub returns: FieldType,
    pub body: String,
}

const MAX_INLINE_DEPTH: usize = 8;

/// Recursively expand calls to `~~~~toml fn` expression functions outside single-quoted SQL strings.
pub fn inline_functions(expr: &str, fns: &HashMap<String, FnDef>) -> Result<String, IrError> {
    if fns.is_empty() {
        return Ok(expr.to_string());
    }
    inline_depth(expr, fns, 0)
}

fn inline_depth(
    expr: &str,
    fns: &HashMap<String, FnDef>,
    depth: usize,
) -> Result<String, IrError> {
    if depth > MAX_INLINE_DEPTH {
        return Err(IrError::FnInlineDepthExceeded { max: MAX_INLINE_DEPTH });
    }

    let bytes = expr.as_bytes();
    let mut out = String::with_capacity(expr.len());
    let mut i = 0;
    let mut in_single_quote = false;

    while i < bytes.len() {
        let ch = expr[i..].chars().next().unwrap();
        if in_single_quote {
            out.push(ch);
            i += ch.len_utf8();
            if ch == '\'' {
                // Escaped single quote `''` stays inside string literal.
                if i < bytes.len() && bytes[i] == b'\'' {
                    out.push('\'');
                    i += 1;
                } else {
                    in_single_quote = false;
                }
            }
            continue;
        }

        if ch == '\'' {
            in_single_quote = true;
            out.push(ch);
            i += 1;
            continue;
        }

        if is_ident_start(ch) {
            let start = i;
            i += ch.len_utf8();
            while i < bytes.len() {
                let c = expr[i..].chars().next().unwrap();
                if is_ident_continue(c) {
                    i += c.len_utf8();
                } else {
                    break;
                }
            }
            let ident = &expr[start..i];

            // Look ahead past whitespace for `(` to see if this is a registered fn call.
            let mut look = i;
            while look < bytes.len() && bytes[look].is_ascii_whitespace() {
                look += 1;
            }
            if look < bytes.len() && bytes[look] == b'(' {
                if let Some(def) = fns.get(ident) {
                    let (args, after_paren) = parse_call_args(expr, look)?;
                    if args.len() != def.params.len() {
                        return Err(IrError::FnArityMismatch {
                            name: ident.to_string(),
                            expected: def.params.len(),
                            got: args.len(),
                        });
                    }
                    let mut expanded_args = Vec::with_capacity(args.len());
                    for a in args {
                        expanded_args.push(inline_depth(&a, fns, depth + 1)?);
                    }
                    let mut mapping = HashMap::new();
                    for ((p_name, _), arg_sql) in def.params.iter().zip(expanded_args.iter()) {
                        mapping.insert(p_name.as_str(), arg_sql.as_str());
                    }
                    let substituted = substitute_identifiers(&def.body, &mapping);
                    let fully_expanded = inline_depth(substituted.trim(), fns, depth + 1)?;
                    out.push('(');
                    out.push_str(&fully_expanded);
                    out.push(')');
                    i = after_paren;
                    continue;
                }
            }

            out.push_str(ident);
            continue;
        }

        out.push(ch);
        i += ch.len_utf8();
    }

    Ok(out)
}

pub(crate) fn parse_call_args(expr: &str, open_paren_idx: usize) -> Result<(Vec<String>, usize), IrError> {
    let bytes = expr.as_bytes();
    let mut i = open_paren_idx + 1;
    let mut depth = 1usize;
    let mut in_quote = false;
    let mut arg_start = i;
    let mut args = Vec::new();

    while i < bytes.len() {
        let ch = expr[i..].chars().next().unwrap();
        if in_quote {
            i += ch.len_utf8();
            if ch == '\'' {
                if i < bytes.len() && bytes[i] == b'\'' {
                    i += 1;
                } else {
                    in_quote = false;
                }
            }
            continue;
        }

        match ch {
            '\'' => {
                in_quote = true;
                i += 1;
            }
            '(' => {
                depth += 1;
                i += 1;
            }
            ')' => {
                depth -= 1;
                if depth == 0 {
                    let seg = expr[arg_start..i].trim();
                    if !(args.is_empty() && seg.is_empty()) {
                        args.push(seg.to_string());
                    }
                    return Ok((args, i + 1));
                }
                i += 1;
            }
            ',' if depth == 1 => {
                args.push(expr[arg_start..i].trim().to_string());
                i += 1;
                arg_start = i;
            }
            _ => {
                i += ch.len_utf8();
            }
        }
    }

    Err(IrError::UnclosedFnCall {
        snippet: expr[open_paren_idx..].chars().take(40).collect(),
    })
}

fn substitute_identifiers(body: &str, mapping: &HashMap<&str, &str>) -> String {
    let bytes = body.as_bytes();
    let mut out = String::with_capacity(body.len());
    let mut i = 0;
    let mut in_quote = false;

    while i < bytes.len() {
        let ch = body[i..].chars().next().unwrap();
        if in_quote {
            out.push(ch);
            i += ch.len_utf8();
            if ch == '\'' {
                if i < bytes.len() && bytes[i] == b'\'' {
                    out.push('\'');
                    i += 1;
                } else {
                    in_quote = false;
                }
            }
            continue;
        }

        if ch == '\'' {
            in_quote = true;
            out.push(ch);
            i += 1;
            continue;
        }

        if is_ident_start(ch) {
            let start = i;
            i += ch.len_utf8();
            while i < bytes.len() {
                let c = body[i..].chars().next().unwrap();
                if is_ident_continue(c) {
                    i += c.len_utf8();
                } else {
                    break;
                }
            }
            let ident = &body[start..i];
            if let Some(replacement) = mapping.get(ident) {
                out.push('(');
                out.push_str(replacement);
                out.push(')');
            } else {
                out.push_str(ident);
            }
            continue;
        }

        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

pub(crate) fn is_ident_start(c: char) -> bool {
    c.is_ascii_alphabetic() || c == '_'
}

pub(crate) fn is_ident_continue(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}
