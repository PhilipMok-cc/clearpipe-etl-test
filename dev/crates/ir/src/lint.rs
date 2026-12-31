use std::collections::HashSet;
use std::sync::OnceLock;

use regex::Regex;

use crate::compiler::{known_stage_columns, PipelineIR, StageKind};
use crate::floats::{in_rounding, makes_float};
use crate::{ColumnSpec, FieldType};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LintSeverity {
    Error,
    Warning,
}

impl std::fmt::Display for LintSeverity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Error => write!(f, "ERROR"),
            Self::Warning => write!(f, "WARN"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LintDiagnostic {
    pub code: String,
    pub severity: LintSeverity,
    pub stage: String,
    pub message: String,
    pub suggestion: String,
}

fn float_amount(stage: String, number: &str) -> LintDiagnostic {
    let (what, write) = match number.split_once('.') {
        Some((_, d)) => (number.to_string(), format!("CAST({number} AS decimal({}, {}))", number.trim_start_matches('0').len().saturating_sub(1).max(d.len()), d.len())),
        None => (format!("the number in {number}"), format!("CAST(… AS decimal(p, s)) around the number in {number}")),
    };
    LintDiagnostic {
        code: "FS-LINT-009".to_string(),
        severity: LintSeverity::Warning,
        stage,
        message: format!("{what} makes this a floating-point number before it is rounded, so the last cent may be wrong"),
        suggestion: format!("write {write}; for a model formula, say so with TO_FLOAT(x)"),
    }
}

/// A column of floating-point numbers with the name of an amount, which could lose a cent.
fn amount_as_double(stage: String, c: &str, t: &FieldType) -> Option<LintDiagnostic> {
    const AMOUNTS: [&str; 10] = ["amt", "amount", "amounts", "balance", "bal", "principal", "payment", "fee", "cost", "price"];
    const RATES: [&str; 9] = ["rate", "ratio", "pct", "percent", "percentage", "weight", "share", "factor", "score"];
    let name = c.to_lowercase();
    let has = |words: &[&str]| name.split(|c: char| !c.is_alphanumeric()).any(|w| words.contains(&w));
    let amount = has(&AMOUNTS) || ["\u{91d1}\u{984d}", "\u{9918}\u{984d}", "\u{7d50}\u{9918}"].iter().any(|w| c.contains(w));
    (*t == FieldType::Double && amount && !has(&RATES)).then(|| LintDiagnostic {
        code: "FS-LINT-010".to_string(),
        severity: LintSeverity::Warning,
        stage,
        message: format!("'{c}' looks like an amount, and a double is not exact: totals can be off by a cent"),
        suggestion: "use decimal(18, 2) or the like; double is for rates and the results of models".to_string(),
    })
}

/// Run static banking compliance checks across a compiled `PipelineIR`.
pub fn lint_pipeline(ir: &PipelineIR) -> Vec<LintDiagnostic> {
    let mut diags = Vec::new();

    // Collect nullable column names declared in source schemas for 3VL checks.
    let mut nullable_cols: HashSet<String> = HashSet::new();
    for node in ir.stages.values() {
        match &node.kind {
            StageKind::SourceCsv { schema, .. }
            | StageKind::SourceParquet { schema, .. }
            | StageKind::SourceDb { schema, .. }
            | StageKind::SourceTree { schema, .. }
            | StageKind::SourceExcel { schema, .. }
            | StageKind::SourceFixed { schema, .. } => {
                for col in schema {
                    if col.nullable {
                        nullable_cols.insert(col.name.clone());
                    }
                }
            }
            StageKind::SourceFormat { format, .. } => {
                nullable_cols.extend(format.columns().filter(|c| c.nullable).map(|c| c.name.clone()));
            }
            _ => {}
        }
    }

    static FLOAT_CAST_RE: OnceLock<Regex> = OnceLock::new();
    let float_cast_re = FLOAT_CAST_RE.get_or_init(|| {
        Regex::new(r"(?i)CAST\s*\([^)]+\bAS\s+(?:DOUBLE|FLOAT|REAL|FLOAT4|FLOAT8)\b")
            .expect("valid float cast regex")
    });

    static UNQUAL_TIME_RE: OnceLock<Regex> = OnceLock::new();
    let unqual_time_re = UNQUAL_TIME_RE.get_or_init(|| {
        Regex::new(r"(?i)\b(?:CURRENT_DATE|CURRENT_TIMESTAMP|NOW\s*\(\s*\))")
            .expect("valid time regex")
    });

    static SUM_AMT_RE: OnceLock<Regex> = OnceLock::new();
    let sum_amt_re = SUM_AMT_RE.get_or_init(|| {
        Regex::new(r"(?i)\bSUM\s*\(\s*[^)]*(?:amount|amt)[^)]*\)").expect("valid sum amt regex")
    });

    static GROUP_BY_CCY_RE: OnceLock<Regex> = OnceLock::new();
    let group_by_ccy_re = GROUP_BY_CCY_RE.get_or_init(|| {
        Regex::new(r"(?is)\bGROUP\s+BY\b.*?\b(?:currency|ccy)\b").expect("valid group by regex")
    });

    let mut known = None;
    for stage_id in &ir.topo_order {
        let Some(node) = ir.stages.get(stage_id) else {
            continue;
        };

        let given: Vec<&ColumnSpec> = match &node.kind {
            StageKind::SourceFormat { format, .. } => format.columns().collect(),
            StageKind::SourceCsv { schema, .. }
            | StageKind::SourceParquet { schema, .. }
            | StageKind::SourceDb { schema, .. }
            | StageKind::SourceTree { schema, .. }
            | StageKind::SourceExcel { schema, .. }
            | StageKind::SourceFixed { schema, .. } => schema.iter().collect(),
            _ => Vec::new(),
        };
        diags.extend(given.iter().filter_map(|c| amount_as_double(stage_id.clone(), &c.name, &c.field_type)));

        let doubles: HashSet<&str> = given.iter().filter(|c| c.field_type == FieldType::Double).map(|c| c.name.as_str()).collect();
        let mut read: Vec<(&str, &str, &str)> = Vec::new();
        if let StageKind::SourceFormat { format, .. } = &node.kind {
            read.extend(format.versions.iter().flat_map(|v| v.expressions().map(|(column, sql)| (v.path.as_str(), column, sql))));
        }
        read.extend(node.rules.iter().flat_map(|r| r.expressions().map(|(column, sql)| (r.path.as_str(), column, sql))));
        for (path, column, sql) in read {
            if float_cast_re.is_match(sql) && !doubles.contains(column) {
                diags.push(LintDiagnostic {
                    code: "FS-LINT-001".to_string(),
                    severity: LintSeverity::Error,
                    stage: format!("{stage_id}, {path}, {column}"),
                    message: "forbidden floating-point CAST in a format file".to_string(),
                    suggestion: "use DECIMAL(p, s) for amounts; for the steps of a model formula, use TO_FLOAT(x)".to_string(),
                });
            }
            if unqual_time_re.is_match(sql) {
                diags.push(LintDiagnostic {
                    code: "FS-LINT-003".to_string(),
                    severity: LintSeverity::Warning,
                    stage: format!("{stage_id}, {path}, {column}"),
                    message: "wall-clock function in a format file gives other values on a rerun".to_string(),
                    suggestion: if node.rules.is_some() { "compare with a date column of the data" } else { "use file.biz_date, from the name of the file" }.to_string(),
                });
            }
        }

        match &node.kind {
            StageKind::TransformWaterfall { supply, demand, links, supply_key, demand_key, passes, .. } => {
                let cols = known.get_or_insert_with(|| known_stage_columns(ir));
                let mut seen = HashSet::new();
                for (col, _) in passes.iter().flat_map(|p| &p.order_by) {
                    if col == supply_key || col == demand_key || !seen.insert(col) {
                        continue;
                    }
                    let sides: Vec<&str> = [("links", links), ("demand", demand), ("supply", supply)]
                        .into_iter()
                        .filter(|(_, from)| cols.get(from.as_str()).is_some_and(|c| c.contains(col)))
                        .map(|(side, _)| side)
                        .collect();
                    if sides.len() > 1 {
                        diags.push(LintDiagnostic {
                            code: "FS-LINT-008".to_string(),
                            severity: LintSeverity::Warning,
                            stage: stage_id.clone(),
                            message: format!(
                                "order_by column '{col}' is in {}; the value of {} is used, and the next only where it is empty",
                                sides.join(" and "),
                                sides[0]
                            ),
                            suggestion: format!("rename '{col}' on the side that is not meant"),
                        });
                    }
                }
            }
            StageKind::SourceFormat { format, .. } => {
                for v in &format.versions {
                    for m in v.remarks() {
                        diags.push(LintDiagnostic {
                            code: "FS-LINT-007".to_string(),
                            severity: LintSeverity::Warning,
                            stage: stage_id.clone(),
                            message: m,
                            suggestion: "write the reason into the 'note' cell of that row".to_string(),
                        });
                    }
                }
            }
            StageKind::TransformSql { compiled_sql, .. } => {
                diags.extend(in_rounding(compiled_sql, &HashSet::new()).map(|n| float_amount(stage_id.clone(), &n)));
                if float_cast_re.is_match(compiled_sql) {
                    diags.push(LintDiagnostic {
                        code: "FS-LINT-001".to_string(),
                        severity: LintSeverity::Error,
                        stage: stage_id.clone(),
                        message: "forbidden floating-point CAST detected in SQL".to_string(),
                        suggestion: "use CAST(... AS DECIMAL(18, 2)) for banking amounts".to_string(),
                    });
                }
                if unqual_time_re.is_match(compiled_sql) {
                    diags.push(LintDiagnostic {
                        code: "FS-LINT-003".to_string(),
                        severity: LintSeverity::Warning,
                        stage: stage_id.clone(),
                        message: "unqualified CURRENT_DATE/CURRENT_TIMESTAMP/NOW() lacks explicit HKT business-date semantics".to_string(),
                        suggestion: "bind $biz_date parameter instead of wall-clock SQL functions".to_string(),
                    });
                }
                if sum_amt_re.is_match(compiled_sql) && !group_by_ccy_re.is_match(compiled_sql) {
                    diags.push(LintDiagnostic {
                        code: "FS-LINT-004".to_string(),
                        severity: LintSeverity::Warning,
                        stage: stage_id.clone(),
                        message: "SUM(amount/amt) without GROUP BY currency/ccy risks mixing currencies".to_string(),
                        suggestion: "add currency/ccy to GROUP BY or convert to base currency first".to_string(),
                    });
                }
            }
            StageKind::TransformMap {
                stage_vars,
                outputs,
                ..
            } => {
                let mut floats: HashSet<&str> = HashSet::new();
                for (sv_name, sv_expr) in stage_vars {
                    diags.extend(in_rounding(sv_expr, &floats).map(|n| float_amount(format!("{stage_id}.{sv_name}"), &n)));
                    if makes_float(sv_expr, &floats) {
                        floats.insert(sv_name);
                    }
                    if float_cast_re.is_match(sv_expr) {
                        diags.push(LintDiagnostic {
                            code: "FS-LINT-001".to_string(),
                            severity: LintSeverity::Error,
                            stage: format!("{stage_id}.{sv_name}"),
                            message: "forbidden floating-point CAST in stage_var".to_string(),
                            suggestion: "use DECIMAL(p, s) for amounts; for the steps of a model formula, use TO_FLOAT(x)".to_string(),
                        });
                    }
                    if unqual_time_re.is_match(sv_expr) {
                        diags.push(LintDiagnostic {
                            code: "FS-LINT-003".to_string(),
                            severity: LintSeverity::Warning,
                            stage: format!("{stage_id}.{sv_name}"),
                            message: "unqualified wall-clock function in stage_var".to_string(),
                            suggestion: "use $biz_date parameter bound to HKT business date".to_string(),
                        });
                    }
                }

                for out in outputs {
                    if let Some(when_expr) = &out.when {
                        if float_cast_re.is_match(when_expr) {
                            diags.push(LintDiagnostic {
                                code: "FS-LINT-001".to_string(),
                                severity: LintSeverity::Error,
                                stage: format!("{stage_id}.{}", out.port),
                                message: "forbidden floating-point CAST in output 'when' predicate".to_string(),
                                suggestion: "use DECIMAL(p, s) for amounts; for the steps of a model formula, use TO_FLOAT(x)".to_string(),
                            });
                        }
                        if unqual_time_re.is_match(when_expr) {
                            diags.push(LintDiagnostic {
                                code: "FS-LINT-003".to_string(),
                                severity: LintSeverity::Warning,
                                stage: format!("{stage_id}.{}", out.port),
                                message: "unqualified wall-clock function in output 'when' predicate".to_string(),
                                suggestion: "use $biz_date parameter instead".to_string(),
                            });
                        }
                        check_3vl_nullable(
                            &format!("{stage_id}.{}", out.port),
                            when_expr,
                            &nullable_cols,
                            &mut diags,
                        );
                    }

                    for row in &out.mapping {
                        let at = || format!("{stage_id}.{}.{}", out.port, row.target);
                        diags.extend(in_rounding(&row.expr, &floats).map(|n| float_amount(at(), &n)));
                        diags.extend(amount_as_double(at(), &row.target, &row.field_type));
                        if float_cast_re.is_match(&row.expr) && row.field_type != FieldType::Double {
                            diags.push(LintDiagnostic {
                                code: "FS-LINT-001".to_string(),
                                severity: LintSeverity::Error,
                                stage: format!("{stage_id}.{}.{}", out.port, row.target),
                                message: "forbidden floating-point CAST in mapping expression".to_string(),
                                suggestion: "use DECIMAL(p, s) for amounts; for the steps of a model formula, use TO_FLOAT(x)".to_string(),
                            });
                        }
                        if unqual_time_re.is_match(&row.expr) {
                            diags.push(LintDiagnostic {
                                code: "FS-LINT-003".to_string(),
                                severity: LintSeverity::Warning,
                                stage: format!("{stage_id}.{}.{}", out.port, row.target),
                                message: "unqualified wall-clock function in mapping expression".to_string(),
                                suggestion: "use $biz_date parameter instead".to_string(),
                            });
                        }
                    }
                }
            }
            StageKind::TransformAggregate { group_by, results, .. } => {
                let has = |c: &str, words: [&str; 2]| {
                    let c = c.to_ascii_lowercase();
                    words.iter().any(|w| c.contains(w))
                };
                let sums_amount = results.iter().any(|r| {
                    r.function == "sum" && r.column.as_deref().is_some_and(|c| has(c, ["amount", "amt"]))
                });
                if sums_amount && !group_by.iter().any(|g| has(g, ["currency", "ccy"])) {
                    diags.push(LintDiagnostic {
                        code: "FS-LINT-004".to_string(),
                        severity: LintSeverity::Warning,
                        stage: stage_id.clone(),
                        message: "summing an amount without grouping by currency/ccy risks mixing currencies".to_string(),
                        suggestion: "add the currency column to group_by, or convert to one currency first".to_string(),
                    });
                }
            }
            StageKind::TransformFsm { transitions, .. } => {
                let mut has_otherwise: std::collections::HashMap<&str, bool> =
                    std::collections::HashMap::new();
                for tr in transitions {
                    let entry = has_otherwise.entry(tr.state.as_str()).or_insert(false);
                    if tr.when.eq_ignore_ascii_case("OTHERWISE")
                        || tr.when.eq_ignore_ascii_case("TRUE")
                    {
                        *entry = true;
                    }
                }
                let mut missing: Vec<&str> = has_otherwise
                    .into_iter()
                    .filter(|(_, ok)| !ok)
                    .map(|(st, _)| st)
                    .collect();
                missing.sort();
                for st in missing {
                    diags.push(LintDiagnostic {
                        code: "FS-LINT-006".to_string(),
                        severity: LintSeverity::Warning,
                        stage: format!("{stage_id}.{st}"),
                        message: format!(
                            "FSM state '{st}' has no OTHERWISE fallback transition"
                        ),
                        suggestion: "add an OTHERWISE rule to guarantee every row reaches a terminal pool"
                            .to_string(),
                    });
                }
            }
            StageKind::SinkParquet {
                commit_protocol, ..
            }
            | StageKind::SinkCsv {
                commit_protocol, ..
            }
            | StageKind::SinkFixed { commit_protocol, .. }
            | StageKind::SinkTree { commit_protocol, .. }
            | StageKind::SinkExcel { commit_protocol, .. } => {
                if ir.deterministic && commit_protocol.is_none() {
                    diags.push(LintDiagnostic {
                        code: "FS-LINT-005".to_string(),
                        severity: LintSeverity::Warning,
                        stage: stage_id.clone(),
                        message: "deterministic pipeline sink has no explicit commit_protocol".to_string(),
                        suggestion: "set commit_protocol = \"two_phase_staging\" for atomic publish".to_string(),
                    });
                }
            }
            _ => {}
        }
    }

    diags
}

fn check_3vl_nullable(
    stage_label: &str,
    when_expr: &str,
    nullable_cols: &HashSet<String>,
    diags: &mut Vec<LintDiagnostic>,
) {
    let mut sorted_cols: Vec<&String> = nullable_cols.iter().collect();
    sorted_cols.sort();
    for col in sorted_cols {
        let cmp_pat = format!(
            r"(?i)\b{}\s*(?:=|!=|<>|<=|>=|<|>|\bIN\b|\bNOT\s+IN\b)",
            regex::escape(col)
        );
        let null_guard_pat = format!(
            r"(?i)(?:\b{}\s+IS\s+(?:NOT\s+)?NULL\b|(?:COALESCE|NULLTO(?:EMPTY|ZERO))\s*\(\s*{})",
            regex::escape(col),
            regex::escape(col)
        );
        let has_cmp = Regex::new(&cmp_pat).map(|r| r.is_match(when_expr)).unwrap_or(false);
        let has_guard = Regex::new(&null_guard_pat)
            .map(|r| r.is_match(when_expr))
            .unwrap_or(false);
        if has_cmp && !has_guard {
            diags.push(LintDiagnostic {
                code: "FS-LINT-002".to_string(),
                severity: LintSeverity::Warning,
                stage: stage_label.to_string(),
                message: format!(
                    "nullable column '{col}' used in comparison without explicit IS NULL / COALESCE guard (SQL 3VL risk)"
                ),
                suggestion: format!("add '{col} IS NOT NULL' or wrap with COALESCE({col}, ...)"),
            });
        }
    }
}
