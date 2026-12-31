use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::{Arc, OnceLock};

use pipemd::{parse_markdown_table, parse_pipe_md, BlockKind, PipeDocument, MarkdownTable, TableAnchorKind};
use regex::Regex;
use toml_edit::{Item, Table};

use crate::unfinished::{self, Todo};
use crate::tree::{is_xml_name, parse_tree_column, parse_tree_names, TreeColumn, TreeOutput};
use crate::calendar::DayWord;
use crate::dataset::{connect, day_param, fill_in_path, take_over, take_dataset, DatasetUse, Keep};
use crate::dates::DatePattern;
use crate::excel::{excel_column, parse_excel_column, parse_excel_range, ExcelColumn, ExcelRange, ExcelSheets, SHEET_COLUMN};
use crate::frame::{check_frame, take_frame, FileFrame};
use crate::per_row::{row_columns, wrong_place};
use crate::remote::{remote_settings, take_command, take_remote, FileCommand, RemoteFile};
use crate::fixed::{
    parse_fixed_columns, parse_record_check, parse_record_type, FixedColumn, FixedKind, FixedLayout, FixedRecord, NullRule,
};
use crate::format::{self, FormatBody, FormatFiles};
use crate::dictionary::Asset;
use crate::rules::{check_rules, rules_for, rules_of, take_rules, with_params, Rules};
use crate::schema_file::RecordEnd;
use crate::fn_inline::{inline_functions, FnDef};
use crate::defaults::ProjectDefaults;
use crate::params::ParamDef;
use crate::output::{is_ebcdic, is_encoding, BlankNulls, CsvOutput, CsvQuotes, FixedEnd, FixedOutput, FixedTarget, ENCODINGS};
use crate::settings::{check_function, check_node, check_pipeline, check_test, expand_inline_tables};
use crate::schema::{parse_column_spec, ColumnSpec, FieldType};
use crate::subflow::{self, pairs, parse_call, Expanded, SubflowCall};
use crate::IrError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnmappedPolicy {
    Drop,
    Passthrough,
    Error,
}

impl UnmappedPolicy {
    pub fn parse(raw: &str) -> Result<Self, IrError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "drop" => Ok(Self::Drop),
            "passthrough" => Ok(Self::Passthrough),
            "error" => Ok(Self::Error),
            other => Err(IrError::InvalidConfig {
                stage: "policy".to_string(),
                message: format!("invalid unmapped policy '{other}'; expected drop, passthrough, or error"),
            }),
        }
    }
}

#[derive(Debug, Clone)]
pub struct MappingRow {
    pub target: String,
    pub field_type: FieldType,
    pub nullable: bool,
    pub raw_expr: String,
    pub expr: String,
    pub note: String,
}

#[derive(Debug, Clone)]
pub struct FsmTransitionIr {
    pub state: String,
    pub when: String,
    pub target: String,
    pub score_delta: i64,
    pub reason: String,
}

#[derive(Debug, Clone)]
pub struct WaterfallPassIr {
    pub name: String,
    pub mode: String,
    pub filter_value: Option<String>,
    pub order_by: Vec<(String, bool)>,
    pub max_rounds: usize,
}

#[derive(Debug, Clone)]
pub struct PreflightConfig {
    pub require_done_file: bool,
    pub min_rows: Option<u64>,
    pub header_trailer: bool,
}

#[derive(Debug, Clone)]
pub struct CircuitBreakerConfig {
    pub max_reject_rate: Option<f64>,
    pub max_row_drop_pct: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct MapOutput {
    pub port: String,
    pub when: Option<String>,
    pub otherwise: bool,
    pub unmapped: UnmappedPolicy,
    pub drop_cols: Vec<String>,
    pub pii_policy: Option<String>,
    pub mapping: Vec<MappingRow>,
    pub compiled_sql: String,
}

#[derive(Debug, Clone)]
pub struct JoinContractIr {
    pub alias: String,
    pub cardinality: String,
    pub on_violation: String,
    pub keys: Vec<String>,
}

/// One pair of key columns, written `"id"`, `"acct = account_no"` or `"acct = account_no as text"`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinKey {
    pub left: String,
    pub right: String,
    /// `text`, `number` or `date`: how to compare columns of different types.
    pub compare_as: Option<String>,
}

/// The optional `[range]` of `transform.lookup`. Without `to` the latest `from` not after `value`
/// applies.
#[derive(Debug, Clone)]
pub struct LookupRangeIr {
    pub value: String,
    pub from: String,
    pub to: Option<String>,
    pub include_to: bool,
    pub take_latest: bool,
}

#[derive(Debug, Clone)]
pub struct JoinStep {
    pub alias: String,
    pub right: String,
    pub keys: Vec<JoinKey>,
    pub how: String,
    pub select: Vec<String>,
    pub right_filter: Option<String>,
    pub trim_keys: bool,
    pub on_duplicate: String,
    /// Column and whether it sorts descending; for `keep_first`.
    pub order_by: Vec<(String, bool)>,
}

#[derive(Debug, Clone)]
pub struct LookupStep {
    pub alias: String,
    pub ref_stage: String,
    pub keys: Vec<JoinKey>,
    pub range: Option<LookupRangeIr>,
    pub select: Vec<String>,
    pub ref_filter: Option<String>,
    pub trim_keys: bool,
    pub on_duplicate: String,
    pub order_by: Vec<(String, bool)>,
    pub on_miss: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggregateResult {
    pub name: String,
    pub function: String,
    /// `None` for `count(*)`.
    pub column: Option<String>,
}

/// One piece of a surrogate key's format, such as `C{region}-{yyyy}-{seq:8}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyPart {
    Text(String),
    Column(String),
    /// `yyyy`, `yy`, `mm` or `dd` of the business date.
    Date(String),
    /// The number, padded with zeros to this many digits; 0 for no padding.
    Seq(usize),
}

impl fmt::Display for KeyPart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text(t) => write!(f, "{t}"),
            Self::Column(c) | Self::Date(c) => write!(f, "{{{c}}}"),
            Self::Seq(0) => write!(f, "{{seq}}"),
            Self::Seq(n) => write!(f, "{{seq:{n}}}"),
        }
    }
}

#[derive(Debug, Clone)]
pub enum StageKind {
    /// What a file used by a subflow node is given, when the file is looked at by itself. `schema` is
    /// empty when the file does not say which columns it needs.
    FlowInput { schema: Vec<ColumnSpec> },
    /// Another file, in [`compile_outline`] only.
    Subflow { call: SubflowCall, outputs: Vec<String> },
    SourceCsv {
        uri: String,
        has_header: bool,
        /// Text columns keep their spaces, and the word NULL.
        keep_text: bool,
        schema: Vec<ColumnSpec>,
        /// The byte between two fields, unless it is a comma.
        delimiter: Option<u8>,
        /// `None`: UTF-8.
        encoding: Option<String>,
        on_parse_error_route: Option<String>,
        preflight: Option<PreflightConfig>,
    },
    SourceParquet {
        uri: String,
        schema: Vec<ColumnSpec>,
        preflight: Option<PreflightConfig>,
    },
    /// `format = "fixed"`.
    SourceFixed {
        uri: String,
        /// `None`: each kind of record has its own.
        layout: Option<FixedLayout>,
        encoding: Option<String>,
        record_end: RecordEnd,
        record_length: Option<usize>,
        has_header_trailer: bool,
        /// Zero-based position and length of the field that tells kinds of records apart.
        record_type: Option<(usize, usize)>,
        records: Vec<FixedRecord>,
        /// The columns as far as they are known without reading other files.
        schema: Vec<ColumnSpec>,
        pii: Vec<String>,
        on_parse_error_route: Option<String>,
        preflight: Option<PreflightConfig>,
    },
    /// A file described by a format file.
    SourceFormat {
        uri: String,
        /// `format_file` as written; it may have parameters, see [`PipelineIR::with_formats`].
        path: String,
        format: Arc<FormatFiles>,
        /// The list whose items become rows.
        rows: Option<String>,
        on_parse_error_route: Option<String>,
        preflight: Option<PreflightConfig>,
    },
    /// `format = "json"` and `"xml"`.
    SourceTree {
        /// Ask a server once for each different row of this node.
        input: Option<String>,
        xml: bool,
        uri: String,
        /// Names from the top of the document to the elements that make the rows.
        rows: Vec<String>,
        /// JSON: every line is a document of its own. `None` finds out.
        lines: Option<bool>,
        encoding: Option<String>,
        schema: Vec<ColumnSpec>,
        /// Where each column of `schema` is.
        columns: Vec<TreeColumn>,
        on_parse_error_route: Option<String>,
        preflight: Option<PreflightConfig>,
    },
    SourceExcel {
        uri: String,
        sheets: ExcelSheets,
        range: ExcelRange,
        has_header: bool,
        /// The names are in the first column and each further column is a row.
        header_left: bool,
        schema: Vec<ColumnSpec>,
        /// One per entry of `schema`, but for the name of the sheet, which comes last.
        columns: Vec<ExcelColumn>,
        on_parse_error_route: Option<String>,
        preflight: Option<PreflightConfig>,
    },
    SourceDb {
        connection: String,
        table: Option<String>,
        sql: Option<String>,
        pre_sql: Vec<String>,
        post_sql: Vec<String>,
        /// `exec.db` stages to wait for.
        after: Vec<String>,
        schema: Vec<ColumnSpec>,
        preflight: Option<PreflightConfig>,
    },
    TransformJoin {
        left: String,
        steps: Vec<JoinStep>,
    },
    TransformLookup {
        main: String,
        steps: Vec<LookupStep>,
    },
    TransformChangeCapture {
        before: String,
        after: String,
        keys: Vec<String>,
        /// Columns whose changes count; empty for all columns except the keys and `ignore`.
        compare: Vec<String>,
        ignore: Vec<String>,
        keep_unchanged: bool,
        on_duplicate: String,
        order_by: Vec<(String, bool)>,
    },
    TransformSurrogateKey {
        input: String,
        /// Columns that identify a row; empty for all columns.
        keys: Vec<String>,
        output: String,
        /// Name of the map that remembers the keys, or `None` for keys that only last for one run.
        key_map: Option<String>,
        /// Empty for plain numbers.
        format: Vec<KeyPart>,
        /// Format parts for each value of which the numbers start again.
        restart: Vec<KeyPart>,
        start_at: i64,
    },
    /// Rows to columns: one row per key, one column per value of `names_from`.
    TransformPivot {
        input: String,
        keys: Vec<String>,
        names_from: String,
        values_from: Vec<String>,
        /// The values that become columns, each with the name to give it.
        values: Vec<(String, String)>,
        /// How several rows for one cell are combined; `None` stops the run.
        function: Option<String>,
        ignore_others: bool,
    },
    /// Columns to rows.
    TransformUnpivot {
        input: String,
        /// Output columns with the input columns they are filled from, all lists equally long.
        values: Vec<(String, Vec<String>)>,
        /// Gets the name of the input column.
        name_to: Option<String>,
        /// Gets the position in the list, from 1.
        index_to: Option<String>,
        skip_empty: bool,
    },
    TransformAggregate {
        input: String,
        group_by: Vec<String>,
        results: Vec<AggregateResult>,
    },
    TransformUnion {
        inputs: Vec<String>,
        distinct: bool,
        fill_missing: bool,
    },
    TransformSql {
        inputs: HashMap<String, String>,
        join_contracts: Vec<JoinContractIr>,
        sql: String,
        compiled_sql: String,
    },
    TransformMap {
        input: String,
        routing: String,
        stage_vars: Vec<(String, String)>,
        outputs: Vec<MapOutput>,
        classify_sql: String,
    },
    TransformDedup {
        input: String,
        keys: Vec<String>,
        order_by: Vec<(String, bool)>,
        keep: String,
    },
    TransformScd2 {
        input: String,
        target_uri: String,
        business_keys: Vec<String>,
        tracked_cols: Vec<String>,
        eff_from_col: String,
        eff_to_col: String,
        is_current_col: String,
        surrogate_key_col: String,
        biz_date_param: String,
        /// What the input of a rerun holds: `whole_day` or `corrections`. Without it, it counts as
        /// the whole day, and a rerun that lacks many keys of the earlier input is an error.
        rerun_input: Option<String>,
    },
    TransformFsm {
        input: String,
        initial_state: String,
        pools: Vec<String>,
        base_score: i64,
        pool_col: String,
        score_col: String,
        path_col: String,
        reasons_col: Option<String>,
        max_steps: usize,
        transitions: Vec<FsmTransitionIr>,
    },
    TransformWaterfall {
        supply: String,
        demand: String,
        links: String,
        supply_key: String,
        supply_amt: String,
        demand_key: String,
        demand_amt: String,
        link_supply_key: String,
        link_demand_key: String,
        link_cap_col: Option<String>,
        link_eff_col: Option<String>,
        link_weight_col: Option<String>,
        link_pass_col: Option<String>,
        /// Decimal places of the amounts; `None` follows the amount columns.
        scale: Option<i8>,
        passes: Vec<WaterfallPassIr>,
    },
    SinkCsv {
        input: String,
        uri: String,
        csv: CsvOutput,
        commit_protocol: Option<String>,
        circuit_breaker: Option<CircuitBreakerConfig>,
    },
    /// `sink.file` with `format = "fixed"`.
    SinkFixed {
        input: String,
        uri: String,
        fixed: FixedOutput,
        commit_protocol: Option<String>,
        circuit_breaker: Option<CircuitBreakerConfig>,
    },
    /// `format = "json"` and `"xml"`.
    SinkTree {
        input: String,
        uri: String,
        output: TreeOutput,
        commit_protocol: Option<String>,
        circuit_breaker: Option<CircuitBreakerConfig>,
    },
    SinkParquet {
        input: String,
        uri: String,
        commit_protocol: Option<String>,
        circuit_breaker: Option<CircuitBreakerConfig>,
    },
    /// `sink.file` with `body`: each row is sent to a REST or SOAP service.
    SinkCall {
        input: String,
        uri: String,
        /// Columns that tell a row from all others, so that it is never sent twice.
        keys: Vec<String>,
        circuit_breaker: Option<CircuitBreakerConfig>,
    },
    SinkExcel {
        /// What goes to the first sheet. Checks and row counts are about these rows.
        input: String,
        uri: String,
        sheet: Option<String>,
        /// Name and input of each further sheet, in the order of the file.
        more_sheets: Vec<(String, String)>,
        has_header: bool,
        commit_protocol: Option<String>,
        circuit_breaker: Option<CircuitBreakerConfig>,
    },
    /// SQL that is a step of its own, such as a stored procedure.
    ExecDb {
        connection: String,
        sql: Vec<String>,
        /// `sink.db` and `exec.db` stages to wait for.
        after: Vec<String>,
    },
    SinkDb {
        input: String,
        connection: String,
        table: String,
        mode: String,
        keys: Vec<String>,
        /// With `merge`: the rows whose keys are deleted from the table instead.
        delete_when: Option<String>,
        /// With `update`: rows whose key the table does not have are left out, with a warning.
        ignore_missing: bool,
        pre_sql: Vec<String>,
        post_sql: Vec<String>,
        circuit_breaker: Option<CircuitBreakerConfig>,
    },
}

impl StageKind {
    /// The connection of a node that works with a database.
    pub fn database(&self) -> Option<&str> {
        match self {
            Self::SourceDb { connection, .. } | Self::ExecDb { connection, .. } | Self::SinkDb { connection, .. } => Some(connection),
            _ => None,
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Self::FlowInput { .. } => "input",
            Self::Subflow { .. } => "subflow",
            Self::SourceCsv { .. } => "source.file",
            Self::SourceParquet { .. } => "source.file",
            Self::SourceFixed { .. } => "source.file",
            Self::SourceFormat { .. } => "source.file",
            Self::SourceTree { .. } => "source.file",
            Self::SourceExcel { .. } => "source.file",
            Self::SourceDb { .. } => "source.db",
            Self::TransformSql { .. } => "transform.sql",
            Self::TransformJoin { .. } => "transform.join",
            Self::TransformLookup { .. } => "transform.lookup",
            Self::TransformChangeCapture { .. } => "transform.change_capture",
            Self::TransformSurrogateKey { .. } => "transform.surrogate_key",
            Self::TransformAggregate { .. } => "transform.aggregate",
            Self::TransformPivot { .. } => "transform.pivot",
            Self::TransformUnpivot { .. } => "transform.unpivot",
            Self::TransformUnion { .. } => "transform.union",
            Self::TransformMap { .. } => "transform.map",
            Self::TransformDedup { .. } => "transform.dedup",
            Self::TransformScd2 { .. } => "transform.scd2",
            Self::TransformFsm { .. } => "transform.fsm",
            Self::TransformWaterfall { .. } => "transform.waterfall",
            Self::SinkCsv { .. } => "sink.file",
            Self::SinkFixed { .. } => "sink.file",
            Self::SinkTree { .. } => "sink.file",
            Self::SinkParquet { .. } => "sink.file",
            Self::SinkExcel { .. } => "sink.file",
            Self::SinkCall { .. } => "sink.file",
            Self::SinkDb { .. } => "sink.db",
            Self::ExecDb { .. } => "exec.db",
        }
    }

    /// The format of a `source.file` or `sink.file`.
    pub fn file_format(&self) -> Option<&'static str> {
        Some(match self {
            Self::SourceCsv { .. } | Self::SinkCsv { .. } => "csv",
            Self::SourceFixed { .. } | Self::SinkFixed { .. } => "fixed",
            Self::SourceFormat { format, .. } => match format.newest().body {
                FormatBody::Csv { .. } => "csv",
                FormatBody::Fixed { .. } => "fixed",
            },
            Self::SourceParquet { .. } | Self::SinkParquet { .. } => "parquet",
            Self::SourceTree { xml: true, .. } | Self::SinkTree { output: TreeOutput::Xml { .. }, .. } => "xml",
            Self::SourceTree { .. } | Self::SinkTree { .. } => "json",
            Self::SourceExcel { .. } | Self::SinkExcel { .. } => "excel",
            _ => return None,
        })
    }

    /// Where a source sends rows it cannot read, if it collects them.
    pub fn reject_route(&self) -> Option<&str> {
        match self {
            Self::SourceCsv { on_parse_error_route, .. }
            | Self::SourceFixed { on_parse_error_route, .. }
            | Self::SourceFormat { on_parse_error_route, .. }
            | Self::SourceTree { on_parse_error_route, .. }
            | Self::SourceExcel { on_parse_error_route, .. } => on_parse_error_route.as_deref(),
            _ => None,
        }
    }

    /// Upstream references (`stage` or `stage.port`) with the name each input goes by. The name is
    /// `None` where a stage has a single input or where inputs are not told apart.
    pub fn inputs(&self) -> Vec<(Option<&str>, &str)> {
        match self {
            Self::SourceCsv { .. }
            | Self::SourceParquet { .. }
            | Self::SourceFixed { .. }
            | Self::SourceFormat { .. }
            | Self::SourceExcel { .. }
            | Self::SourceDb { .. }
            | Self::ExecDb { .. }
            | Self::FlowInput { .. } => Vec::new(),
            Self::SourceTree { input, .. } => input.iter().map(|i| (None, i.as_str())).collect(),
            Self::Subflow { call, .. } => call.inputs.iter().map(|(n, r)| (Some(n.as_str()), r.as_str())).collect(),
            Self::TransformSql { inputs, .. } => {
                let mut pairs: Vec<_> =
                    inputs.iter().map(|(a, r)| (Some(a.as_str()), r.as_str())).collect();
                pairs.sort();
                pairs
            }
            Self::TransformJoin { left, steps } => std::iter::once((Some("left"), left.as_str()))
                .chain(steps.iter().map(|s| (Some(s.alias.as_str()), s.right.as_str())))
                .collect(),
            Self::TransformChangeCapture { before, after, .. } => {
                vec![(Some("before"), before), (Some("after"), after)]
            }
            Self::TransformLookup { main, steps } => std::iter::once((Some("main"), main.as_str()))
                .chain(steps.iter().map(|s| (Some(s.alias.as_str()), s.ref_stage.as_str())))
                .collect(),
            Self::TransformWaterfall { supply, demand, links, .. } => {
                vec![(Some("supply"), supply), (Some("demand"), demand), (Some("links"), links)]
            }
            Self::TransformUnion { inputs, .. } => inputs.iter().map(|i| (None, i.as_str())).collect(),
            Self::TransformSurrogateKey { input, .. }
            | Self::TransformAggregate { input, .. }
            | Self::TransformPivot { input, .. }
            | Self::TransformUnpivot { input, .. }
            | Self::TransformMap { input, .. }
            | Self::TransformDedup { input, .. }
            | Self::TransformScd2 { input, .. }
            | Self::TransformFsm { input, .. }
            | Self::SinkCsv { input, .. }
            | Self::SinkFixed { input, .. }
            | Self::SinkTree { input, .. }
            | Self::SinkParquet { input, .. }
            | Self::SinkCall { input, .. }
            | Self::SinkDb { input, .. } => vec![(None, input)],
            Self::SinkExcel { input, more_sheets, .. } => {
                std::iter::once((None, input.as_str())).chain(more_sheets.iter().map(|(s, i)| (Some(s.as_str()), i.as_str()))).collect()
            }
        }
    }

    /// Stages that must have finished first, without giving any rows.
    pub fn waits_for(&self) -> &[String] {
        match self {
            Self::SourceDb { after, .. } | Self::ExecDb { after, .. } => after,
            _ => &[],
        }
    }

    /// Columns of a pivot: name, input column to take the value from, and the value of `names_from`
    /// it belongs to. Keys have neither.
    pub fn pivot_columns(&self) -> Vec<(String, Option<&str>, Option<&str>)> {
        let Self::TransformPivot { keys, values_from, values, .. } = self else { return Vec::new() };
        let mut out: Vec<_> = keys.iter().map(|k| (k.clone(), None, None)).collect();
        for (value, name) in values {
            for from in values_from {
                let name = if values_from.len() == 1 { name.clone() } else { format!("{name}_{from}") };
                out.push((name, Some(from.as_str()), Some(value.as_str())));
            }
        }
        out
    }

    pub fn is_sink(&self) -> bool {
        self.type_name().starts_with("sink.")
    }

    pub fn is_source(&self) -> bool {
        matches!(
            self,
            Self::FlowInput { .. }
                | Self::SourceCsv { .. }
                | Self::SourceParquet { .. }
                | Self::SourceFixed { .. }
                | Self::SourceFormat { .. }
                | Self::SourceTree { .. }
                | Self::SourceExcel { .. }
                | Self::SourceDb { .. }
        )
    }

    pub fn sink_input(&self) -> Option<&str> {
        match self {
            Self::SinkCsv { input, .. }
            | Self::SinkFixed { input, .. }
            | Self::SinkTree { input, .. }
            | Self::SinkParquet { input, .. }
            | Self::SinkExcel { input, .. }
            | Self::SinkCall { input, .. }
            | Self::SinkDb { input, .. } => Some(input),
            _ => None,
        }
    }

    /// Declared columns of a source output (`port = None` for the main output, `Some("reject")` for
    /// bad rows, or a record kind). `None` means this stage has no such source output; `Some(vec![])`
    /// means the output exists without a declared schema.
    pub fn source_schema(&self, port: Option<&str>) -> Option<Vec<ColumnSpec>> {
        match self {
            Self::FlowInput { schema }
            | Self::SourceParquet { schema, .. }
            | Self::SourceDb { schema, .. } => port.is_none().then(|| schema.clone()),
            Self::SourceCsv { schema, .. }
            | Self::SourceTree { schema, .. }
            | Self::SourceExcel { schema, .. } => match port {
                None => Some(schema.clone()),
                Some("reject") => Some(reject_schema()),
                _ => None,
            },
            Self::SourceFixed { records, schema, pii, .. } => match port {
                Some("reject") => Some(reject_schema()),
                None if records.is_empty() => Some(schema.clone()),
                Some(p) if !records.is_empty() => {
                    let r = records.iter().find(|r| r.name == p)?;
                    let layout = r.layout.as_ref()?;
                    let mut cols: Vec<ColumnSpec> = layout
                        .columns
                        .iter()
                        .map(|c| fixed_column_spec(c, pii.contains(&c.name)))
                        .collect();
                    for (rec_name, col_name) in &r.carry {
                        if let Some(col) = records
                            .iter()
                            .find(|o| o.name == *rec_name)
                            .and_then(|o| o.layout.as_ref())
                            .and_then(|l| l.columns.iter().find(|c| c.name == *col_name))
                        {
                            cols.push(fixed_column_spec(col, pii.contains(&col.name)));
                        }
                    }
                    Some(cols)
                }
                _ => None,
            },
            Self::SourceFormat { format, .. } => match port {
                Some("reject") => Some(reject_schema()),
                None if !format.has_kinds() => {
                    Some(format.outputs.first().map_or_else(Vec::new, |o| o.schema.clone()))
                }
                Some(p) if format.has_kinds() => {
                    format.outputs.iter().find(|o| o.name == p).map(|o| o.schema.clone())
                }
                _ => None,
            },
            _ => None,
        }
    }
}

fn reject_schema() -> Vec<ColumnSpec> {
    let col = |name: &str, field_type: FieldType| ColumnSpec {
        name: name.to_string(),
        field_type,
        nullable: true,
        pii: false,
    };
    vec![
        col("_source_file", FieldType::String),
        col("_source_row", FieldType::Int64),
        col("_raw_line", FieldType::String),
        col("_reject_reason", FieldType::String),
    ]
}

#[derive(Debug, Clone)]
pub struct StageNode {
    pub id: String,
    pub kind: StageKind,
    /// For a file node whose files are on a server.
    pub remote: Option<RemoteFile>,
    pub command: Option<FileCommand>,
    /// For a file node that names a dataset; its path is filled in already.
    pub dataset: Option<DatasetUse>,
    /// For a file sink.
    pub frame: FileFrame,
    /// What columns mean: the comment after their type.
    pub notes: HashMap<String, String>,
    /// For a source: columns that another pipeline marks as personal data before it writes them.
    pub inherited_pii: Vec<String>,
    /// For a source that does not say which columns it has: those that another pipeline writes. The
    /// table or file may have more, so nothing is refused because of this.
    pub upstream_columns: Vec<(String, Option<FieldType>)>,
    /// For a source: how its rows are cleaned and checked once they are read.
    pub rules: Option<Arc<Rules>>,
    pub dependencies: Vec<String>,
}

impl StageKind {
    /// The format file of a node: its path as written, and what it holds.
    pub fn format_files(&self) -> Option<(&str, &FormatFiles)> {
        match self {
            Self::SourceFormat { path, format, .. }
            | Self::SinkFixed { fixed: FixedOutput { layout: FixedTarget::Format { path, format }, .. }, .. } => Some((path, format)),
            _ => None,
        }
    }
}

impl StageNode {
    /// [`StageKind::source_schema`], with the rows that the rules of the source turn away.
    pub fn source_schema(&self, port: Option<&str>) -> Option<Vec<ColumnSpec>> {
        match port {
            Some("reject") if self.rules.is_some() => Some(reject_schema()),
            _ => self.kind.source_schema(port),
        }
    }

    /// Every path of the node, as written: with its `${env.…}` and other placeholders.
    pub fn path_templates(&self) -> Vec<&str> {
        let mut all: Vec<&str> = match &self.kind {
            StageKind::SourceCsv { uri, .. }
            | StageKind::SourceParquet { uri, .. }
            | StageKind::SourceFixed { uri, .. }
            | StageKind::SourceFormat { uri, .. }
            | StageKind::SourceTree { uri, .. }
            | StageKind::SourceExcel { uri, .. }
            | StageKind::SinkCsv { uri, .. }
            | StageKind::SinkFixed { uri, .. }
            | StageKind::SinkTree { uri, .. }
            | StageKind::SinkParquet { uri, .. }
            | StageKind::SinkExcel { uri, .. }
            | StageKind::SinkCall { uri, .. }
            | StageKind::TransformScd2 { target_uri: uri, .. }
            | StageKind::SinkDb { table: uri, .. } => vec![uri],
            StageKind::SourceDb { table: Some(table), .. } => vec![table],
            _ => Vec::new(),
        };
        all.extend(self.remote.iter().flat_map(|r| &r.query).map(|(_, v)| v.as_str()));
        all.extend(self.remote.iter().filter_map(|r| r.sent.as_ref()).map(|s| s.body.as_str()));
        all.extend(self.command.iter().flat_map(|c| &c.command).map(String::as_str));
        all
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchMode {
    Exact,
    Subset,
}

#[derive(Debug, Clone)]
pub enum TestSpec {
    FnTest {
        id: String,
        fn_name: String,
        cases: MarkdownTable,
    },
    StageTest {
        id: String,
        target: String,
        match_mode: MatchMode,
        /// The name of the file that a source with a format file is to read.
        file: Option<String>,
        tolerance: Option<String>,
        relative_tolerance: Option<String>,
        params: HashMap<String, String>,
        inputs: HashMap<String, MarkdownTable>,
        expect: HashMap<String, MarkdownTable>,
    },
    FlowTest {
        id: String,
        /// Sources that read their own file, such as a table of rates kept in the project.
        read_files: Vec<String>,
        match_mode: MatchMode,
        tolerance: Option<String>,
        relative_tolerance: Option<String>,
        params: HashMap<String, String>,
        inputs: HashMap<String, MarkdownTable>,
        expect: HashMap<String, MarkdownTable>,
    },
    ContractTest {
        id: String,
        assertion: String,
        tolerance: Option<String>,
        on_fail: String,
    },
}

#[derive(Debug, Clone)]
pub struct PipelineIR {
    pub id: String,
    pub version: String,
    pub owner: Option<String>,
    pub deterministic: bool,
    pub param_sets: Vec<String>,
    pub params: Vec<ParamDef>,
    pub functions: HashMap<String, FnDef>,
    pub stages: HashMap<String, StageNode>,
    pub topo_order: Vec<String>,
    pub tests: Vec<TestSpec>,
    /// `node.output` of each subflow, and `node` for its first output, with what it is in `stages`.
    pub aliases: BTreeMap<String, String>,
    /// What the file gives when it is used as a subflow: names, and what they are in `stages`.
    pub outputs: Vec<(String, String)>,
    pub input_checks: Vec<InputCheck>,
    pub defaults: ProjectDefaults,
}

/// Compile a parsed `.pipe.md` document into a validated, topologically sorted `PipelineIR`.
/// Subflows are replaced by the nodes in their files.
pub fn compile_pipeline(
    doc: &PipeDocument,
    defaults: &ProjectDefaults,
) -> Result<PipelineIR, IrError> {
    let mut list = unfinished::lines(&unfinished::unfinished(doc)?);
    let done = compile_any(doc, defaults, true).map(|(ir, _)| ir);
    if list.is_empty() {
        return done;
    }
    // Other mistakes are said at the same time: a step that is marked is often not complete either.
    match done {
        Err(IrError::Unfinished { list: more }) => list.extend(more),
        Err(e) => list.push(format!("- {e}")),
        Ok(_) => {}
    }
    Err(IrError::Unfinished { list })
}

/// Also a pipeline that is marked `unfinished`, with what is still to be done, for following its
/// columns. It must not be run: everything that runs or checks one takes [`compile_pipeline`].
pub(crate) fn compile_to_follow(doc: &PipeDocument, defaults: &ProjectDefaults) -> Result<(PipelineIR, Vec<Todo>), IrError> {
    let mut open = unfinished::unfinished(doc)?;
    let (ir, inside) = compile_any(doc, defaults, false)?;
    open.extend(inside);
    Ok((ir, open))
}

/// `stop` at what is still to be done in the files of the subflows; otherwise it is returned.
fn compile_any(doc: &PipeDocument, defaults: &ProjectDefaults, stop: bool) -> Result<(PipelineIR, Vec<Todo>), IrError> {
    let _keep = Keep::new();
    let fm = parse_frontmatter(doc, defaults)?;
    let flow = Expanded::new(doc, &fm, defaults, false)?;
    let open = flow.unfinished()?;
    if stop && !open.is_empty() {
        return Err(IrError::Unfinished { list: unfinished::lines(&open) });
    }
    flow.check_outputs(0)?;
    let mut stages = input_stages(&fm);
    let mut tests = Vec::new();
    for (at, scope) in flow.scopes.iter().enumerate() {
        let located = |e| flow.located(at, e);
        let functions = parse_functions(&scope.doc).map_err(located)?;
        for block in scope.doc.blocks_of_kind(BlockKind::Node) {
            let id = scope.prefix.clone() + &req_str(&block.doc, "id", "stage").map_err(located)?;
            let ty = req_str(&block.doc, "type", &id).map_err(located)?;
            if ty == "subflow" {
                continue;
            }
            let mut node = flow.node(at, &block.doc)?;
            fill_in_path(&mut node, scope.day.as_deref(), defaults).map_err(|m| located(invalid(&id, &m)))?;
            let node = parse_node(&scope.doc, &id, &ty, &node, &functions, defaults).map_err(located)?;
            if stages.insert(id.clone(), node).is_some() {
                return Err(IrError::DuplicateStage { id });
            }
        }
        for test in parse_tests(&scope.doc).map_err(located)? {
            match test {
                TestSpec::ContractTest { id, assertion, tolerance, on_fail } => {
                    let (id, assertion) = (scope.prefix.clone() + &id, flow.contract(at, &assertion)?);
                    tests.push(TestSpec::ContractTest { id, assertion, tolerance, on_fail });
                }
                // The other tests of a subflow belong to its own file.
                test if at == 0 => tests.push(test),
                _ => {}
            }
        }
    }
    let topo_order = topo_sort(&stages)?;
    check_ports(&stages)?;
    check_sql_steps(&stages)?;
    check_reject_routes(&stages)?;
    let functions = parse_functions(doc)?;
    let aliases = flow.aliases()?;
    let mut outputs = Vec::new();
    for (name, inner) in &fm.outputs {
        outputs.push((name.clone(), flow.resolve(0, inner)?));
    }
    let input_checks = flow.input_checks()?;
    let ir = fm.into_ir(flow.params, functions, stages, topo_order, tests, aliases, defaults);
    let mut ir = PipelineIR { outputs, input_checks, ..ir };
    let own: Vec<String> = flow.scopes.iter().map(|s| s.id.clone()).collect();
    connect(&mut ir, &own).map_err(|(id, m)| invalid(&id, &m))?;
    take_over(&mut ir, &own);
    crate::patterns::check_patterns(&ir)?;
    crate::sql_names::check_params(&ir)?;
    let usual: HashMap<_, _> = ir.params.iter().filter_map(|p| Some((p.name.clone(), p.default.clone()?))).collect();
    let chosen = ir.with_formats(&usual)?.into_owned();
    check_fsm_columns(&chosen)?;
    check_contracts(&chosen)?;
    check_stage_tests(&chosen)?;
    check_rules(&chosen)?;
    Ok((chosen, open))
}

/// The pipeline as it is drawn: each subflow is one node, [`StageKind::Subflow`]. It cannot be run.
pub fn compile_outline(doc: &PipeDocument, defaults: &ProjectDefaults) -> Result<PipelineIR, IrError> {
    let fm = parse_frontmatter(doc, defaults)?;
    let functions = parse_functions(doc)?;
    let mut stages = input_stages(&fm);
    for block in doc.blocks_of_kind(BlockKind::Node) {
        let id = req_str(&block.doc, "id", "stage")?;
        let mut node = block.doc.clone();
        fill_in_path(&mut node, day_param(&fm).as_deref(), defaults).map_err(|m| invalid(&id, &m))?;
        let node = parse_node(doc, &id, &req_str(&node, "type", &id)?, &node, &functions, defaults)?;
        stages.insert(id, node);
    }
    let topo_order = topo_sort(&stages)?;
    let params = fm.params.clone();
    Ok(fm.into_ir(params, functions, stages, topo_order, Vec::new(), BTreeMap::new(), defaults))
}

/// Compile only the nodes that are complete, leaving out unfinished ones and whatever reads them.
/// The designer uses it to offer column names while a pipeline is still being drawn.
pub fn compile_ready_nodes(doc: &PipeDocument, defaults: &ProjectDefaults) -> Option<PipelineIR> {
    let _keep = Keep::new();
    let fm = parse_frontmatter(doc, defaults).ok()?;
    let flow = Expanded::new(doc, &fm, defaults, true).ok()?;
    let mut stages = input_stages(&fm);
    for (at, scope) in flow.scopes.iter().enumerate() {
        let functions = parse_functions(&scope.doc).ok()?;
        for block in scope.doc.blocks_of_kind(BlockKind::Node) {
            let (Ok(id), Ok(ty)) = (req_str(&block.doc, "id", ""), req_str(&block.doc, "type", "")) else {
                continue;
            };
            let Ok(mut node) = flow.node(at, &block.doc) else { continue };
            if fill_in_path(&mut node, scope.day.as_deref(), defaults).is_err() {
                continue;
            }
            let id = scope.prefix.clone() + &id;
            if let (false, Ok(node)) = (ty == "subflow", parse_node(&scope.doc, &id, &ty, &node, &functions, defaults)) {
                stages.insert(id, node);
            }
        }
    }
    loop {
        let known: HashSet<String> = stages.keys().cloned().collect();
        stages.retain(|_, s: &mut StageNode| s.dependencies.iter().all(|d| known.contains(d)));
        if stages.len() == known.len() {
            break;
        }
    }
    let topo_order = topo_sort(&stages).ok()?;
    let functions = parse_functions(doc).ok()?;
    let aliases = flow.aliases().unwrap_or_default();
    let own: Vec<String> = flow.scopes.iter().map(|s| s.id.clone()).collect();
    let mut ir = fm.into_ir(flow.params, functions, stages, topo_order, Vec::new(), aliases, defaults);
    let _ = connect(&mut ir, &own);
    take_over(&mut ir, &own);
    Some(ir)
}

/// The inputs of a file that a subflow node uses, when the file is looked at by itself.
fn input_stages(fm: &Frontmatter) -> HashMap<String, StageNode> {
    let stage = |i: &FlowInput| StageNode {
        id: i.name.clone(),
        kind: StageKind::FlowInput { schema: i.columns.clone() },
        remote: None,
        command: None,
        dataset: None,
        frame: FileFrame::default(),
        notes: HashMap::new(),
        inherited_pii: Vec::new(),
        upstream_columns: Vec::new(),
        rules: None,
        dependencies: vec![],
    };
    fm.inputs.iter().map(|i| (i.name.clone(), stage(i))).collect()
}

/// Something a file used by a subflow node takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowInput {
    pub name: String,
    /// Empty when only the name is given, in `inputs = [...]`.
    pub columns: Vec<ColumnSpec>,
}

/// Columns that a subflow asks of one of its inputs, in a pipeline that uses it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputCheck {
    /// `node` or `node.output` that goes in.
    pub reference: String,
    /// The subflow node, and the name of the input.
    pub subflow: String,
    pub input: FlowInput,
}

/// The `~~~~toml pipeline` block.
pub(crate) struct Frontmatter {
    id: String,
    version: String,
    owner: Option<String>,
    deterministic: bool,
    pub param_sets: Vec<String>,
    pub params: Vec<ParamDef>,
    /// What a file used by a subflow node takes and gives; see `subflow.rs`.
    pub inputs: Vec<FlowInput>,
    pub outputs: Vec<(String, String)>,
}

impl Frontmatter {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    #[allow(clippy::too_many_arguments)]
    fn into_ir(
        self,
        params: Vec<ParamDef>,
        functions: HashMap<String, FnDef>,
        stages: HashMap<String, StageNode>,
        topo_order: Vec<String>,
        tests: Vec<TestSpec>,
        aliases: BTreeMap<String, String>,
        defaults: &ProjectDefaults,
    ) -> PipelineIR {
        PipelineIR {
            id: self.id,
            version: self.version,
            owner: self.owner,
            deterministic: self.deterministic,
            param_sets: self.param_sets,
            params,
            functions,
            stages,
            topo_order,
            tests,
            aliases,
            outputs: self.outputs,
            input_checks: Vec::new(),
            defaults: defaults.clone(),
        }
    }
}

pub(crate) fn parse_frontmatter(doc: &PipeDocument, defaults: &ProjectDefaults) -> Result<Frontmatter, IrError> {
    let Some(fm) = doc.pipeline_meta() else {
        return Err(IrError::InvalidConfig {
            stage: "pipeline".to_string(),
            message: "missing ~~~~toml pipeline block (or +++ frontmatter)".to_string(),
        });
    };
    let fm = &expand_inline_tables(fm);
    check_pipeline(fm)?;
    let id = req_str(fm, "id", "frontmatter")?;
    let version = fm
        .get("version")
        .and_then(|v| v.as_str())
        .unwrap_or("0.1.0")
        .to_string();
    let owner = fm.get("owner").and_then(|v| v.as_str()).map(String::from);
    let deterministic = fm
        .get("deterministic")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    let mut param_sets = Vec::new();
    if let Some(arr) = fm.get("param_sets").and_then(|v| v.as_array()) {
        for item in arr.iter() {
            if let Some(s) = item.as_str() {
                param_sets.push(s.to_string());
            }
        }
    }

    let mut params = Vec::new();
    if let Some(tbl) = fm.get("params").and_then(|v| v.as_table()) {
        for (name, item) in tbl.iter() {
            let p_tbl = item.as_inline_table().map(|t| t.clone().into_table());
            let sub = item.as_table().cloned().or(p_tbl).ok_or_else(|| IrError::InvalidConfig {
                stage: "frontmatter.params".to_string(),
                message: format!("param '{name}' must be a table"),
            })?;
            let ty_str = sub.get("type").and_then(|v| v.as_str()).unwrap_or("string");
            let param_type = FieldType::parse(ty_str)?;
            let required = sub.get("required").and_then(|v| v.as_bool()).unwrap_or(false);
            let default = sub.get("default").map(item_to_plain_string);
            if let (FieldType::Date, Some(d)) = (&param_type, default.as_deref().map(str::trim).filter(|d| !d.is_empty() && !d.contains('$'))) {
                if crate::dates::parse_day(d).is_none() && DayWord::parse(d).is_none() {
                    let words = DayWord::EXAMPLES;
                    return Err(invalid("pipeline", &format!("params.{name}: default = \"{d}\" must be a date such as \"2026-12-22\", {words}")));
                }
            }
            let from = crate::dataset::param_from(&sub).map_err(|m| invalid("pipeline", &format!("params.{name}: {m}")))?;
            params.push(ParamDef { name: name.to_string(), param_type, required, default, from });
        }
    }
    if let Some(p) = params.iter().find(|p| p.from.is_some()) {
        if !params.iter().any(|d| d.name == "biz_date" && d.param_type == FieldType::Date && d.from.is_none()) {
            let why = "'from' takes the value of the newest day before the business date, so the pipeline needs the parameter biz_date with type = \"date\"";
            return Err(invalid("pipeline", &format!("params.{}: {why}", p.name)));
        }
    }

    let inputs = flow_inputs(fm, defaults.nullable)?;
    let outputs = pairs(fm, "outputs", "pipeline")?;
    let is_name = |n: &str| !n.is_empty() && n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if let Some(n) = inputs.iter().map(|i| &i.name).chain(outputs.iter().map(|(n, _)| n)).find(|n| !is_name(n)) {
        return Err(invalid("pipeline", &format!("'{n}' cannot be the name of an input or output; use letters, digits and _")));
    }

    Ok(Frontmatter { id, version, owner, deterministic, param_sets, params, inputs, outputs })
}

/// `inputs = ["apps"]`, or `[input.apps]` with the columns.
fn flow_inputs(fm: &toml_edit::DocumentMut, nullable: bool) -> Result<Vec<FlowInput>, IrError> {
    let named = str_list(fm.get("inputs"), "inputs", "pipeline")?;
    let mut inputs: Vec<FlowInput> = named.into_iter().map(|name| FlowInput { name, columns: Vec::new() }).collect();
    let Some(item) = fm.get("input") else { return Ok(inputs) };
    let wrong = |m: String| Err(invalid("pipeline", &m));
    let Some(tables) = item.as_table_like() else {
        return wrong("'input' must be tables, such as [input.apps] with one line for each column".to_string());
    };
    for (name, table) in tables.iter() {
        let Some(table) = table.as_table_like() else {
            return wrong(format!("'input.{name}' must be a table with one line for each column, such as cust_id = \"string!\""));
        };
        if inputs.iter().any(|i| i.name == name) {
            return wrong(format!("'{name}' is in both inputs = [...] and [input.{name}]; keep [input.{name}] only"));
        }
        let mut columns: Vec<ColumnSpec> = Vec::new();
        for (column, spec) in table.iter() {
            let Some(spec) = spec.as_str() else {
                return wrong(format!("'input.{name}.{column}' must be a type in quotes, such as \"string!\""));
            };
            let spec = parse_column_spec(column, spec, nullable).map_err(|e| invalid("pipeline", &format!("[input.{name}]: {e}")))?;
            if columns.iter().any(|c| c.name.eq_ignore_ascii_case(column)) {
                return wrong(format!("[input.{name}] has the column '{column}' twice"));
            }
            columns.push(spec);
        }
        if columns.is_empty() {
            return wrong(format!("[input.{name}] has no columns; write one line for each, such as cust_id = \"string!\""));
        }
        inputs.push(FlowInput { name: name.to_string(), columns });
    }
    Ok(inputs)
}

pub(crate) fn parse_functions(doc: &PipeDocument) -> Result<HashMap<String, FnDef>, IrError> {
    let mut fns = HashMap::new();
    for block in doc.blocks_of_kind(BlockKind::Fn) {
        let name = req_str(&block.doc, "name", "fn")?;
        check_function(&block.doc, &name)?;
        let returns_raw = req_str(&block.doc, "returns", &name)?;
        let returns = FieldType::parse(&returns_raw)?;
        let body = req_str(&block.doc, "body", &name)?;
        let mut params = Vec::new();
        if let Some(arr) = block.doc.get("params").and_then(|v| v.as_array()) {
            for item in arr.iter() {
                let it = item.as_inline_table().ok_or_else(|| IrError::InvalidConfig {
                    stage: name.clone(),
                    message: "each fn param must be an inline table { name = ..., type = ... }".to_string(),
                })?;
                let p_name = it
                    .get("name")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| IrError::InvalidConfig {
                        stage: name.clone(),
                        message: "fn param missing 'name'".to_string(),
                    })?;
                let p_ty = it
                    .get("type")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| IrError::InvalidConfig {
                        stage: name.clone(),
                        message: format!("fn param '{p_name}' missing 'type'"),
                    })?;
                params.push((p_name.to_string(), FieldType::parse(p_ty)?));
            }
        }
        fns.insert(
            name.clone(),
            FnDef {
                name,
                params,
                returns,
                body,
            },
        );
    }
    Ok(fns)
}

fn parse_node(
    flow_doc: &PipeDocument,
    id: &str,
    stage_type: &str,
    doc: &toml_edit::DocumentMut,
    functions: &HashMap<String, FnDef>,
    defaults: &ProjectDefaults,
) -> Result<StageNode, IrError> {
    let mut doc = doc.clone();
    let notes = column_notes(&doc);
    let named = take_rules(stage_type, &mut doc, id, defaults)?;
    let dataset = take_dataset(&mut doc);
    let remote = take_remote(stage_type, &mut doc).map_err(|m| invalid(id, &m))?;
    let command = take_command(stage_type, &mut doc).map_err(|m| invalid(id, &m))?;
    let frame = take_frame(stage_type, &mut doc).map_err(|m| invalid(id, &m))?;
    let direct = doc.get("commit_protocol").and_then(Item::as_str) == Some("direct");
    let calls = stage_type == "sink.file" && remote.as_ref().is_some_and(|r| r.sent.is_some());
    if stage_type == "sink.file" && !calls && doc.contains_key("keys") {
        return Err(invalid(id, "'keys' goes with 'body', to send each row to a REST or SOAP service"));
    }
    let parsed = match calls {
        true => parse_call_sink(&doc, id),
        false => parse_stage(flow_doc, id, stage_type, &doc, functions, defaults),
    };
    let (kind, dependencies) =
        parsed.map_err(|e| match e {
            e @ IrError::InvalidSchema { .. } => invalid(id, &e.to_string()),
            // The settings taken out above are allowed too.
            IrError::InvalidConfig { stage, message } if message.starts_with("unknown setting") => {
                IrError::InvalidConfig { stage, message: message + remote_settings(stage_type) }
            }
            e => e,
        })?;
    let format = kind.file_format().unwrap_or_default();
    if !calls && format != "xml" && remote.as_ref().and_then(|r| r.sent.as_ref()).is_some_and(|s| s.soap.is_some()) {
        return Err(invalid(id, "a SOAP service answers in XML; set format = \"xml\""));
    }
    if command.is_some() && ["parquet", "excel"].contains(&format) {
        return Err(invalid(id, &format!("'command' is not possible with {format} files; run the script as a job of the schedule")));
    }
    if calls && (command.is_some() || dataset.is_some() || frame.done || frame.lines().next().is_some()) {
        return Err(invalid(id, "'command', 'dataset', 'header', 'trailer' and 'done' are for files; with 'body' no file is written"));
    }
    check_frame(&frame, format, direct, dataset.is_some()).map_err(|m| invalid(id, &m))?;
    let mut node = StageNode { id: id.to_string(), kind, remote, command, dataset, frame, notes, inherited_pii: Vec::new(), upstream_columns: Vec::new(), rules: None, dependencies };
    node.rules = rules_of(&node, named, defaults).map_err(|m| invalid(id, &m))?.map(Arc::new);
    check_row_places(&node)?;
    Ok(node)
}

fn parse_call_sink(doc: &toml_edit::DocumentMut, id: &str) -> Result<(StageKind, Vec<String>), IrError> {
    known_keys(doc, &["input", "uri", "keys", "circuit_breaker"], id)?;
    let input = filled(doc, "input", id)?;
    let keys = str_list(doc.get("keys"), "keys", id)?;
    if keys.is_empty() {
        return Err(invalid(id, "'keys' must name the columns that tell a row from all others, such as keys = [\"txn_id\"]; a row that was sent is never sent again"));
    }
    no_repeats(keys.iter().map(String::as_str), id)?;
    let dep = stage_root(&input).to_string();
    let kind = StageKind::SinkCall { input, uri: filled(doc, "uri", id)?, keys, circuit_breaker: parse_circuit_breaker(doc.get("circuit_breaker")) };
    Ok((kind, vec![dep]))
}

/// Where `${row.…}` may stand, and that answers can be told apart.
fn check_row_places(node: &StageNode) -> Result<(), IrError> {
    let bad = |m: &str| Err(invalid(&node.id, m));
    let used = row_columns(node);
    if let Some(m) = wrong_place(&used) {
        return bad(&m);
    }
    match &node.kind {
        StageKind::SinkCall { .. } if used.is_empty() => bad("'body' has no ${row.…}, so every row would send the same; write a column as ${row.amount}"),
        StageKind::SinkCall { .. } => Ok(()),
        StageKind::SourceTree { input: Some(_), lines, preflight, schema, columns, .. } => {
            if node.remote.is_none() {
                return bad("'input' asks a REST or SOAP service about each row; name it in 'connection'");
            }
            if used.is_empty() {
                return bad("with 'input' the request is made for each row, so 'uri', [query] or 'body' must have a column of it, such as ${row.cust_id}");
            }
            if node.command.is_some() || lines.is_some() || preflight.as_ref().is_some_and(|p| p.require_done_file) {
                return bad("'command', 'lines' and 'preflight.require_done_file' are not possible with 'input'");
            }
            for name in &used {
                let Some(i) = schema.iter().position(|c| c.name == *name) else {
                    return bad(&format!("add {name} to [columns], such as {name} = \"string!\"; it is filled in from the question and says which answer belongs to which row"));
                };
                if columns[i].path.up > 0 || columns[i].path.names != [name.clone()] || columns[i].pattern.is_some() {
                    return bad(&format!("the column '{name}' is filled in from ${{row.{name}}}, so only its type can be given"));
                }
            }
            Ok(())
        }
        _ if !used.is_empty() => bad("${row.…} is for a request about each row; connect the node that has the rows ('input'), or use ${param.…}"),
        _ => Ok(()),
    }
}

/// `cust_id = "string!"  # Customer number`: the comment says what the column is.
fn column_notes(doc: &toml_edit::DocumentMut) -> HashMap<String, String> {
    let mut notes = HashMap::new();
    let mut take = |table: Option<&Item>| {
        for (name, value) in table.and_then(Item::as_table_like).into_iter().flat_map(|t| t.iter()) {
            let comment = value.as_value().and_then(|v| v.decor().suffix()?.as_str()?.trim().strip_prefix('#'));
            if let Some(c) = comment.map(|c| c.trim_start_matches('#').trim()).filter(|c| !c.is_empty()) {
                notes.insert(name.to_string(), c.to_string());
            }
        }
    };
    take(doc.get("schema"));
    take(doc.get("columns"));
    for (_, record) in doc.get("records").and_then(Item::as_table_like).into_iter().flat_map(|t| t.iter()) {
        take(record.as_table_like().and_then(|r| r.get("columns")));
    }
    notes
}

fn parse_stage(
    flow_doc: &PipeDocument,
    stage_id: &str,
    stage_type: &str,
    doc: &toml_edit::DocumentMut,
    functions: &HashMap<String, FnDef>,
    defaults: &ProjectDefaults,
) -> Result<(StageKind, Vec<String>), IrError> {
    let doc = &expand_inline_tables(doc);
    if let (true, Some(path)) = (stage_type == "source.file", format::format_file(doc.get("format_file"), stage_id)?) {
        return parse_format_source(doc, &path, stage_id, defaults);
    }
    if ["source.file", "sink.file"].contains(&stage_type) {
        no_layout_files(doc.as_table(), stage_id)?;
    }
    let file = file_format(stage_type, doc, stage_id)?;
    let (stage_type, doc) = file.as_ref().map_or((stage_type, doc), |(t, d)| (t.as_str(), d));
    check_node(doc, stage_type, stage_id)?;
    match stage_type {
        // Only for drawing; `compile_pipeline` has replaced it.
        "subflow" => {
            let call = parse_call(doc, stage_id)?;
            let file = parse_pipe_md(&subflow::load(&call, defaults, stage_id)?)?;
            let outputs = parse_frontmatter(&file, defaults)?.outputs.into_iter().map(|(n, _)| n).collect();
            let deps = dedup(call.inputs.iter().map(|(_, r)| stage_root(r).to_string()).collect());
            Ok((StageKind::Subflow { call, outputs }, deps))
        }
        "source.excel" => parse_excel_source(doc, stage_id, defaults),
        "source.json" | "source.xml" => parse_tree_source(doc, stage_id, stage_type == "source.xml", defaults),
        "source.csv" => {
            let uri = req_str(doc, "uri", stage_id)?;
            let has_header = doc
                .get("has_header")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let schema = parse_schema_table(doc.get("schema").and_then(|v| v.as_table()), defaults.nullable)?;
            let delimiter = parse_delimiter(doc, stage_id)?;
            let on_parse_error_route = doc
                .get("on_parse_error")
                .and_then(|v| v.as_table())
                .and_then(|t| t.get("route_to"))
                .and_then(|v| v.as_str())
                .map(String::from);
            let preflight = parse_preflight(doc.get("preflight"));
            Ok((
                StageKind::SourceCsv {
                    uri,
                    has_header,
                    keep_text: opt_bool(doc.get("keep_text"), "keep_text", stage_id)?,
                    schema,
                    delimiter,
                    encoding: parse_csv_encoding(doc, stage_id)?.0,
                    on_parse_error_route,
                    preflight,
                },
                vec![],
            ))
        }
        "source.parquet" => {
            let uri = req_str(doc, "uri", stage_id)?;
            let schema = parse_schema_table(doc.get("schema").and_then(|v| v.as_table()), defaults.nullable)?;
            let preflight = parse_preflight(doc.get("preflight"));
            Ok((
                StageKind::SourceParquet {
                    uri,
                    schema,
                    preflight,
                },
                vec![],
            ))
        }
        "source.fixed" => parse_fixed_source(doc, stage_id, defaults),
        "source.db" => {
            known_keys(doc, &["connection", "table", "sql", "pre_sql", "post_sql", "after", "schema", "preflight", "format_file"], stage_id)?;
            let connection = filled(doc, "connection", stage_id)?;
            let (table, sql) = (opt_str(doc.get("table")), opt_str(doc.get("sql")));
            if table.is_some() == sql.is_some() {
                return Err(invalid(stage_id, "source.db needs either 'table' or 'sql'"));
            }
            let schema = parse_schema_table(doc.get("schema").and_then(|v| v.as_table()), defaults.nullable)?;
            let preflight = parse_preflight(doc.get("preflight"));
            let after = str_list(doc.get("after"), "after", stage_id)?;
            let kind = StageKind::SourceDb {
                connection,
                table,
                sql,
                pre_sql: str_list(doc.get("pre_sql"), "pre_sql", stage_id)?,
                post_sql: str_list(doc.get("post_sql"), "post_sql", stage_id)?,
                after: after.clone(),
                schema,
                preflight,
            };
            Ok((kind, after))
        }
        "exec.db" => {
            known_keys(doc, &["connection", "sql", "after"], stage_id)?;
            let connection = filled(doc, "connection", stage_id)?;
            let sql = str_list(doc.get("sql"), "sql", stage_id)?;
            if sql.is_empty() {
                return Err(invalid(stage_id, "'sql' is not filled in"));
            }
            let after = str_list(doc.get("after"), "after", stage_id)?;
            Ok((StageKind::ExecDb { connection, sql, after: after.clone() }, after))
        }
        "transform.join" => {
            known_keys(
                doc,
                &["left", "right", "keys", "how", "select", "right_filter", "trim_keys", "on_duplicate", "order_by", "more"],
                stage_id,
            )?;
            let left = filled(doc, "left", stage_id)?;
            let first = parse_join_step(doc.as_table(), "right".to_string(), None, functions, stage_id)?;
            let mut steps = vec![first];
            for (i, tbl) in more_tables(doc.get("more"), stage_id)?.into_iter().enumerate() {
                let alias = format!("right{}", i + 2);
                let step = parse_join_step(tbl, alias, Some(&steps[0]), functions, stage_id)
                    .map_err(|e| in_more(stage_id, i + 1, e))?;
                steps.push(step);
            }
            let deps = dedup(
                std::iter::once(left.as_str())
                    .chain(steps.iter().map(|s| s.right.as_str()))
                    .map(|r| stage_root(r).to_string())
                    .collect(),
            );
            Ok((StageKind::TransformJoin { left, steps }, deps))
        }
        "transform.lookup" => {
            known_keys(
                doc,
                &["main", "ref", "keys", "range", "select", "ref_filter", "trim_keys", "on_duplicate", "order_by", "on_miss", "more"],
                stage_id,
            )?;
            let main = filled(doc, "main", stage_id)?;
            let first = parse_lookup_step(doc.as_table(), "ref".to_string(), None, functions, stage_id)?;
            let mut steps = vec![first];
            for (i, tbl) in more_tables(doc.get("more"), stage_id)?.into_iter().enumerate() {
                let alias = format!("ref{}", i + 2);
                let step = parse_lookup_step(tbl, alias, Some(&steps[0]), functions, stage_id)
                    .map_err(|e| in_more(stage_id, i + 1, e))?;
                steps.push(step);
            }
            let deps = dedup(
                std::iter::once(main.as_str())
                    .chain(steps.iter().map(|s| s.ref_stage.as_str()))
                    .map(|r| stage_root(r).to_string())
                    .collect(),
            );
            Ok((StageKind::TransformLookup { main, steps }, deps))
        }
        "transform.change_capture" => {
            known_keys(
                doc,
                &["before", "after", "keys", "compare", "ignore", "keep_unchanged", "on_duplicate", "order_by"],
                stage_id,
            )?;
            let before = filled(doc, "before", stage_id)?;
            let after = filled(doc, "after", stage_id)?;
            let keys = str_list(doc.get("keys"), "keys", stage_id)?;
            if keys.is_empty() {
                return Err(invalid(stage_id, "transform.change_capture needs 'keys', such as keys = [\"cust_id\"]"));
            }
            let compare = str_list(doc.get("compare"), "compare", stage_id)?;
            let ignore = str_list(doc.get("ignore"), "ignore", stage_id)?;
            if !compare.is_empty() && !ignore.is_empty() {
                return Err(invalid(stage_id, "use either 'compare' or 'ignore', not both"));
            }
            let (on_duplicate, order_by) = parse_on_duplicate(doc, &["fail_job", "keep_first"], stage_id)?;
            let deps = dedup(vec![stage_root(&before).to_string(), stage_root(&after).to_string()]);
            Ok((
                StageKind::TransformChangeCapture {
                    before,
                    after,
                    keys,
                    compare,
                    ignore,
                    keep_unchanged: opt_bool(doc.get("keep_unchanged"), "keep_unchanged", stage_id)?,
                    on_duplicate,
                    order_by,
                },
                deps,
            ))
        }
        "transform.surrogate_key" => {
            known_keys(doc, &["input", "keys", "output", "key_map", "format", "restart", "start_at"], stage_id)?;
            let input = filled(doc, "input", stage_id)?;
            let keys = str_list(doc.get("keys"), "keys", stage_id)?;
            if keys.is_empty() {
                return Err(invalid(stage_id, "transform.surrogate_key needs 'keys', such as keys = [\"cust_no\"] or keys = \"all\""));
            }
            let key_map = opt_str(doc.get("key_map")).ok_or_else(|| {
                invalid(
                    stage_id,
                    "'key_map' is not filled in; name the map that remembers the keys, such as key_map = \"customer\", \
                     or use \"temp\" for keys that are thrown away after the run",
                )
            })?;
            if key_map.len() > 64 || !key_map.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-') {
                return Err(invalid(stage_id, "'key_map' may only have letters, digits, _ and -"));
            }
            let format = parse_key_format(&opt_str(doc.get("format")).unwrap_or_default(), stage_id)?;
            let restart = str_list(doc.get("restart"), "restart", stage_id)?
                .iter()
                .map(|r| {
                    let named = |p: &&KeyPart| matches!(p, KeyPart::Column(c) | KeyPart::Date(c) if c == r);
                    format.iter().find(named).cloned().ok_or_else(|| {
                        let m = format!("restart = '{r}' needs {{{r}}} in 'format', or the same key would be given twice");
                        invalid(stage_id, &m)
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let start_at = match doc.get("start_at") {
                None => 1,
                Some(v) => v
                    .as_integer()
                    .filter(|n| *n >= 0)
                    .ok_or_else(|| invalid(stage_id, "'start_at' must be a whole number, 0 or more"))?,
            };
            let all = keys == ["all"] && doc.get("keys").is_some_and(|k| k.is_str());
            let dep = stage_root(&input).to_string();
            Ok((
                StageKind::TransformSurrogateKey {
                    input,
                    keys: if all { Vec::new() } else { keys },
                    output: filled(doc, "output", stage_id)?,
                    key_map: Some(key_map).filter(|m| m != "temp"),
                    format,
                    restart,
                    start_at,
                },
                vec![dep],
            ))
        }
        "transform.aggregate" => {
            known_keys(doc, &["input", "group_by", "results"], stage_id)?;
            let input = filled(doc, "input", stage_id)?;
            let group_by = str_list(doc.get("group_by"), "group_by", stage_id)?;
            let results = parse_aggregate_results(doc.get("results"), stage_id)?;
            if let Some(r) = results.iter().find(|r| group_by.iter().any(|g| g.eq_ignore_ascii_case(&r.name))) {
                return Err(invalid(stage_id, &format!("'{}' is both a group column and a result", r.name)));
            }
            let dep = stage_root(&input).to_string();
            Ok((StageKind::TransformAggregate { input, group_by, results }, vec![dep]))
        }
        "transform.pivot" => parse_pivot(doc, stage_id),
        "transform.unpivot" => parse_unpivot(doc, stage_id),
        "transform.union" => {
            known_keys(doc, &["inputs", "mode", "missing_columns"], stage_id)?;
            let inputs = str_list(doc.get("inputs"), "inputs", stage_id)?;
            if inputs.len() < 2 {
                return Err(invalid(stage_id, "transform.union needs at least two 'inputs'"));
            }
            let mode = one_of(doc.get("mode"), "mode", &["all", "distinct"], stage_id)?;
            let missing =
                one_of(doc.get("missing_columns"), "missing_columns", &["fail_job", "null_fill"], stage_id)?;
            let deps = dedup(inputs.iter().map(|i| stage_root(i).to_string()).collect());
            Ok((
                StageKind::TransformUnion {
                    inputs,
                    distinct: mode.as_deref() == Some("distinct"),
                    fill_missing: missing.as_deref() == Some("null_fill"),
                },
                deps,
            ))
        }
        "transform.sql" => {
            let mut inputs = HashMap::new();
            let mut deps = Vec::new();
            if let Some(tbl) = doc.get("inputs").and_then(|v| v.as_table()) {
                for (alias, item) in tbl.iter() {
                    let src = item.as_str().ok_or_else(|| IrError::InvalidConfig {
                        stage: stage_id.to_string(),
                        message: format!("input '{alias}' must be a string"),
                    })?;
                    inputs.insert(alias.to_string(), src.to_string());
                    deps.push(stage_root(src).to_string());
                }
            }
            if doc.get("inputs").is_some_and(|v| v.as_table().is_none()) {
                return Err(IrError::InvalidConfig {
                    stage: stage_id.to_string(),
                    message: "'inputs' gives each input a name for the SQL; write [inputs] and below it lines like  t = \"node_id\"".to_string(),
                });
            }
            let sql = req_str(doc, "sql", stage_id)?;
            let compiled_sql = inline_functions(&sql, functions)?;

            let mut join_contracts = Vec::new();
            if let Some(jc_tbl) = doc.get("join_contracts").and_then(|v| v.as_table()) {
                for (alias, item) in jc_tbl.iter() {
                    let t = item.as_table().ok_or_else(|| IrError::InvalidConfig {
                        stage: stage_id.to_string(),
                        message: format!("join_contracts.{alias} must be a table"),
                    })?;
                    let cardinality = t
                        .get("cardinality")
                        .and_then(|v| v.as_str())
                        .unwrap_or("many_to_one")
                        .to_string();
                    let on_violation = t
                        .get("on_violation")
                        .and_then(|v| v.as_str())
                        .unwrap_or("fail_job")
                        .to_string();
                    let mut keys = Vec::new();
                    if let Some(arr) = t.get("keys").and_then(|v| v.as_array()) {
                        for k in arr.iter() {
                            if let Some(s) = k.as_str() {
                                keys.push(s.to_string());
                            }
                        }
                    } else {
                        keys = extract_join_keys_for_alias(&sql, alias);
                    }
                    if keys.is_empty() && cardinality != "many_to_many" {
                        return Err(IrError::InvalidConfig {
                            stage: stage_id.to_string(),
                            message: format!(
                                "join_contracts.{alias}: cannot tell the join keys from the SQL; add keys = [\"...\"]"
                            ),
                        });
                    }
                    join_contracts.push(JoinContractIr {
                        alias: alias.to_string(),
                        cardinality,
                        on_violation,
                        keys,
                    });
                }
            }

            Ok((
                StageKind::TransformSql {
                    inputs,
                    join_contracts,
                    sql,
                    compiled_sql,
                },
                dedup(deps),
            ))
        }
        "lookup.range" => Err(invalid(
            stage_id,
            "type 'lookup.range' is now type = \"transform.lookup\": eq_keys is keys, and [range] holds value (was probe_col), \
             from (range_from), to (range_to), include_to (inclusive_to) and on_overlap",
        )),
        "transform.map" => {
            let input = req_str(doc, "input", stage_id)?;
            let routing = doc
                .get("routing")
                .and_then(|v| v.as_str())
                .unwrap_or("first_match")
                .to_string();
            if routing != "first_match" {
                return Err(IrError::InvalidConfig {
                    stage: stage_id.to_string(),
                    message: format!("unsupported routing '{routing}'; only 'first_match' exists"),
                });
            }

            let mut stage_vars = Vec::new();
            if let Some(sv_tbl) = doc.get("stage_vars").and_then(|v| v.as_table()) {
                for (name, item) in sv_tbl.iter() {
                    let expr = item.as_str().ok_or_else(|| IrError::InvalidConfig {
                        stage: stage_id.to_string(),
                        message: format!("stage_var '{name}' must be a string expression"),
                    })?;
                    let expanded = inline_functions(expr, functions)?;
                    stage_vars.push((name.to_string(), expanded));
                }
            }

            let out_tbl = doc
                .get("outputs")
                .and_then(|v| v.as_table())
                .ok_or_else(|| IrError::InvalidConfig {
                    stage: stage_id.to_string(),
                    message: "transform.map requires [outputs.<port>]".to_string(),
                })?;

            let mut outputs = Vec::new();
            let input_table_ref = normalize_table_ref(&input);

            for (port, item) in out_tbl.iter() {
                let p_tbl = item.as_table().ok_or_else(|| IrError::InvalidConfig {
                    stage: stage_id.to_string(),
                    message: format!("output '{port}' must be a table"),
                })?;
                let otherwise = p_tbl
                    .get("otherwise")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let when_raw = p_tbl.get("when").and_then(|v| v.as_str()).map(String::from);
                let when = match when_raw {
                    Some(w) => Some(inline_functions(&w, functions)?),
                    None => None,
                };
                let unmapped_str = p_tbl
                    .get("unmapped")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&defaults.unmapped);
                let unmapped = UnmappedPolicy::parse(unmapped_str)?;
                let mut drop_cols = Vec::new();
                if let Some(arr) = p_tbl.get("drop").and_then(|v| v.as_array()) {
                    for d in arr.iter() {
                        if let Some(s) = d.as_str() {
                            drop_cols.push(s.to_string());
                        }
                    }
                }
                let pii_policy = one_of(
                    p_tbl.get("pii_policy"),
                    "pii_policy",
                    &["mask", "tokenize"],
                    stage_id,
                )?;
                let anchor_key = format!("{stage_id}.{port}");
                let md_tbl = if let Some(anchored) =
                    flow_doc.find_table(TableAnchorKind::Mapping, &anchor_key)
                {
                    anchored.table.clone()
                } else if let Some(mapping_str) = p_tbl.get("mapping").and_then(|v| v.as_str()) {
                    parse_markdown_table(mapping_str)?
                } else {
                    return Err(IrError::InvalidConfig {
                        stage: stage_id.to_string(),
                        message: format!(
                            "output '{port}' missing mapping table (expected heading '#### Mapping: `{anchor_key}`' or inline 'mapping')"
                        ),
                    });
                };
                let mapping = parse_stm_mapping(&md_tbl, functions, defaults.nullable)?;

                outputs.push(MapOutput {
                    port: port.to_string(),
                    when,
                    otherwise,
                    unmapped,
                    drop_cols,
                    pii_policy,
                    mapping,
                    compiled_sql: String::new(),
                });
            }

            let classify_sql = build_classify_sql(&input_table_ref, &stage_vars, &outputs);
            for (idx, out) in outputs.iter_mut().enumerate() {
                out.compiled_sql = compile_map_output_sql(&classify_sql, idx, out);
            }
            let dep = stage_root(&input).to_string();
            Ok((
                StageKind::TransformMap {
                    input,
                    routing,
                    stage_vars,
                    outputs,
                    classify_sql,
                },
                vec![dep],
            ))
        }
        "transform.dedup" => {
            let input = req_str(doc, "input", stage_id)?;
            let mut keys = Vec::new();
            if let Some(arr) = doc.get("keys").and_then(|v| v.as_array()) {
                for k in arr.iter() {
                    if let Some(s) = k.as_str() {
                        keys.push(s.to_string());
                    }
                }
            }
            if keys.is_empty() {
                return Err(IrError::InvalidConfig {
                    stage: stage_id.to_string(),
                    message: "transform.dedup requires non-empty 'keys'".to_string(),
                });
            }
            let order_by = parse_order_by(doc.get("order_by"), stage_id)?;
            let keep = one_of(doc.get("keep"), "keep", &["first", "last"], stage_id)?
                .unwrap_or_else(|| "last".to_string());
            let dep = stage_root(&input).to_string();
            Ok((
                StageKind::TransformDedup {
                    input,
                    keys,
                    order_by,
                    keep,
                },
                vec![dep],
            ))
        }
        "transform.scd2" => {
            let input = req_str(doc, "input", stage_id)?;
            let target_uri = doc
                .get("target_uri")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let business_keys = parse_str_array(doc.get("business_keys"));
            if business_keys.is_empty() {
                return Err(IrError::InvalidConfig {
                    stage: stage_id.to_string(),
                    message: "transform.scd2 requires non-empty 'business_keys'".to_string(),
                });
            }
            let tracked_cols = parse_str_array(doc.get("tracked_cols"));
            let eff_from_col = doc
                .get("eff_from_col")
                .and_then(|v| v.as_str())
                .unwrap_or("eff_from")
                .to_string();
            let eff_to_col = doc
                .get("eff_to_col")
                .and_then(|v| v.as_str())
                .unwrap_or("eff_to")
                .to_string();
            let is_current_col = doc
                .get("is_current_col")
                .and_then(|v| v.as_str())
                .unwrap_or("is_current")
                .to_string();
            let surrogate_key_col = doc
                .get("surrogate_key_col")
                .and_then(|v| v.as_str())
                .unwrap_or("sk_id")
                .to_string();
            let biz_date_param = doc
                .get("biz_date_param")
                .and_then(|v| v.as_str())
                .unwrap_or("biz_date")
                .to_string();
            let dep = stage_root(&input).to_string();
            Ok((
                StageKind::TransformScd2 {
                    input,
                    target_uri,
                    business_keys,
                    tracked_cols,
                    eff_from_col,
                    eff_to_col,
                    is_current_col,
                    surrogate_key_col,
                    biz_date_param,
                    rerun_input: one_of(doc.get("rerun_input"), "rerun_input", &["whole_day", "corrections"], stage_id)?,
                },
                vec![dep],
            ))
        }
        "transform.fsm" => {
            let input = req_str(doc, "input", stage_id)?;
            let initial_state = doc
                .get("initial_state")
                .and_then(|v| v.as_str())
                .unwrap_or("START")
                .to_string();
            let pools = parse_str_array(doc.get("pools"));
            let base_score = doc
                .get("base_score")
                .and_then(|v| v.as_integer())
                .unwrap_or(0);
            let pool_col = doc
                .get("pool_col")
                .and_then(|v| v.as_str())
                .unwrap_or("pool")
                .to_string();
            let score_col = doc
                .get("score_col")
                .and_then(|v| v.as_str())
                .unwrap_or("score")
                .to_string();
            let path_col = doc
                .get("path_col")
                .and_then(|v| v.as_str())
                .unwrap_or("_decision_path")
                .to_string();
            let reasons_col = doc
                .get("reasons_col")
                .and_then(|v| v.as_str())
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(String::from);
            let max_steps = doc
                .get("max_steps")
                .and_then(|v| v.as_integer())
                .unwrap_or(64)
                .max(1) as usize;

            let md_tbl = if let Some(anchored) =
                flow_doc.find_table(TableAnchorKind::Transitions, stage_id)
            {
                anchored.table.clone()
            } else if let Some(raw_tbl) = doc.get("transitions").and_then(|v| v.as_str()) {
                parse_markdown_table(raw_tbl)?
            } else {
                return Err(IrError::InvalidConfig {
                    stage: stage_id.to_string(),
                    message: format!(
                        "transform.fsm requires heading '#### Transitions: `{stage_id}`' or inline 'transitions'"
                    ),
                });
            };
            let transitions = parse_fsm_transitions(stage_id, &md_tbl)?;
            validate_fsm_graph(stage_id, &initial_state, &pools, &transitions)?;

            let dep = stage_root(&input).to_string();
            Ok((
                StageKind::TransformFsm {
                    input,
                    initial_state,
                    pools,
                    base_score,
                    pool_col,
                    score_col,
                    path_col,
                    reasons_col,
                    max_steps,
                    transitions,
                },
                vec![dep],
            ))
        }
        "transform.waterfall" => {
            let supply = req_str(doc, "supply", stage_id)?;
            let demand = req_str(doc, "demand", stage_id)?;
            let links = req_str(doc, "links", stage_id)?;
            let supply_key = doc
                .get("supply_key")
                .and_then(|v| v.as_str())
                .unwrap_or("col_id")
                .to_string();
            let supply_amt = doc
                .get("supply_amt")
                .and_then(|v| v.as_str())
                .unwrap_or("avail_amt")
                .to_string();
            let demand_key = doc
                .get("demand_key")
                .and_then(|v| v.as_str())
                .unwrap_or("exp_id")
                .to_string();
            let demand_amt = doc
                .get("demand_amt")
                .and_then(|v| v.as_str())
                .unwrap_or("exp_amt")
                .to_string();
            let link_supply_key = doc
                .get("link_supply_key")
                .and_then(|v| v.as_str())
                .unwrap_or(&supply_key)
                .to_string();
            let link_demand_key = doc
                .get("link_demand_key")
                .and_then(|v| v.as_str())
                .unwrap_or(&demand_key)
                .to_string();
            let link_cap_col = doc
                .get("link_cap_col")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .map(String::from);
            let link_eff_col = doc
                .get("link_eff_col")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .map(String::from);
            let link_weight_col = doc
                .get("link_weight_col")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .map(String::from);
            let link_pass_col = doc
                .get("link_pass_col")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .map(String::from);
            let scale = match doc.get("scale").and_then(|v| v.as_integer()) {
                Some(n) if !(0..=9).contains(&n) => {
                    return Err(invalid(stage_id, &format!("waterfall scale must be 0..=9, got {n}")));
                }
                n => n.map(|n| n as i8),
            };

            let mut passes = Vec::new();
            if let Some(arr) = doc.get("passes").and_then(|i| i.as_array_of_tables()) {
                for (pi, tbl) in arr.iter().enumerate() {
                    let name = tbl
                        .get("name")
                        .and_then(|v| v.as_str())
                        .map(String::from)
                        .unwrap_or_else(|| format!("pass_{}", pi + 1));
                    let mode = tbl
                        .get("mode")
                        .and_then(|v| v.as_str())
                        .unwrap_or("priority")
                        .trim()
                        .to_ascii_lowercase();
                    if !matches!(mode.as_str(), "priority" | "pro_rata") {
                        return Err(IrError::InvalidConfig {
                            stage: stage_id.to_string(),
                            message: format!(
                                "waterfall pass '{name}' invalid mode '{mode}'; expected 'priority' or 'pro_rata'"
                            ),
                        });
                    }
                    let filter_value = tbl
                        .get("filter_value")
                        .and_then(|v| {
                            v.as_str()
                                .map(String::from)
                                .or_else(|| v.as_integer().map(|n| n.to_string()))
                        })
                        .filter(|s| !s.trim().is_empty());
                    let order_by = tbl
                        .get("order_by")
                        .and_then(|v| v.as_array())
                        .map(|a| {
                            a.iter()
                                .filter_map(|v| v.as_str())
                                .map(|entry| {
                                    let parts: Vec<&str> = entry.split_whitespace().collect();
                                    let col = parts.first().copied().unwrap_or("").to_string();
                                    let desc = parts
                                        .get(1)
                                        .map(|d| d.eq_ignore_ascii_case("DESC"))
                                        .unwrap_or(false);
                                    (col, desc)
                                })
                                .filter(|(c, _)| !c.is_empty())
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default();
                    let max_rounds = tbl
                        .get("max_rounds")
                        .and_then(|v| v.as_integer())
                        .unwrap_or(32)
                        .max(1) as usize;
                    passes.push(WaterfallPassIr {
                        name,
                        mode,
                        filter_value,
                        order_by,
                        max_rounds,
                    });
                }
            }
            if passes.is_empty() {
                passes.push(WaterfallPassIr {
                    name: "default_priority".to_string(),
                    mode: "priority".to_string(),
                    filter_value: None,
                    order_by: Vec::new(),
                    max_rounds: 32,
                });
            }

            let mut deps = Vec::new();
            for r in [&supply, &demand, &links] {
                let root = stage_root(r).to_string();
                if !deps.contains(&root) {
                    deps.push(root);
                }
            }
            Ok((
                StageKind::TransformWaterfall {
                    supply,
                    demand,
                    links,
                    supply_key,
                    supply_amt,
                    demand_key,
                    demand_amt,
                    link_supply_key,
                    link_demand_key,
                    link_cap_col,
                    link_eff_col,
                    link_weight_col,
                    link_pass_col,
                    scale,
                    passes,
                },
                deps,
            ))
        }
        "sink.csv" => {
            let input = req_str(doc, "input", stage_id)?;
            let uri = req_str(doc, "uri", stage_id)?;
            let commit_protocol = one_of(
                doc.get("commit_protocol"),
                "commit_protocol",
                &["two_phase_staging", "direct"],
                stage_id,
            )?;
            let circuit_breaker = parse_circuit_breaker(doc.get("circuit_breaker"));
            let dep = stage_root(&input).to_string();
            Ok((
                StageKind::SinkCsv {
                    input,
                    uri,
                    csv: parse_csv_output(doc, stage_id)?,
                    commit_protocol,
                    circuit_breaker,
                },
                vec![dep],
            ))
        }
        "sink.excel" => parse_excel_sink(doc, stage_id),
        "sink.fixed" => parse_fixed_sink(doc, stage_id, defaults),
        "sink.json" | "sink.xml" => parse_tree_sink(doc, stage_id, stage_type == "sink.xml"),
        "sink.parquet" => {
            let input = req_str(doc, "input", stage_id)?;
            let uri = req_str(doc, "uri", stage_id)?;
            let commit_protocol = one_of(
                doc.get("commit_protocol"),
                "commit_protocol",
                &["two_phase_staging", "direct"],
                stage_id,
            )?;
            let circuit_breaker = parse_circuit_breaker(doc.get("circuit_breaker"));
            let dep = stage_root(&input).to_string();
            Ok((
                StageKind::SinkParquet {
                    input,
                    uri,
                    commit_protocol,
                    circuit_breaker,
                },
                vec![dep],
            ))
        }
        "sink.db" => {
            known_keys(
                doc,
                &["input", "connection", "table", "mode", "keys", "on_miss", "delete_when", "pre_sql", "post_sql", "circuit_breaker"],
                stage_id,
            )?;
            let input = filled(doc, "input", stage_id)?;
            let mode = one_of(doc.get("mode"), "mode", &["insert", "truncate", "replace", "merge", "update"], stage_id)?
                .unwrap_or_else(|| "insert".to_string());
            let keys = str_list(doc.get("keys"), "keys", stage_id)?;
            if mode == "replace" && keys.is_empty() {
                let m = "mode = \"replace\" needs 'keys': the columns that say which part of the table the input is, such as [\"biz_date\"]";
                return Err(invalid(stage_id, m));
            }
            if !matches!(mode.as_str(), "replace" | "merge" | "update") && !keys.is_empty() {
                return Err(invalid(stage_id, "'keys' goes with mode = \"merge\", \"update\" or \"replace\""));
            }
            let on_miss = one_of(doc.get("on_miss"), "on_miss", &["fail_job", "ignore"], stage_id)?;
            if mode != "update" && on_miss.is_some() {
                return Err(invalid(stage_id, "'on_miss' goes with mode = \"update\""));
            }
            let delete_when = opt_expr(doc.get("delete_when"), functions)?;
            if doc.contains_key("delete_when") && delete_when.is_none() {
                return Err(invalid(stage_id, "'delete_when' must be a condition, such as \"change_type = 'delete'\""));
            }
            if mode != "merge" && delete_when.is_some() {
                return Err(invalid(stage_id, "'delete_when' goes with mode = \"merge\""));
            }
            let dep = stage_root(&input).to_string();
            Ok((
                StageKind::SinkDb {
                    input,
                    connection: filled(doc, "connection", stage_id)?,
                    table: filled(doc, "table", stage_id)?,
                    mode,
                    keys,
                    delete_when,
                    ignore_missing: on_miss.as_deref() == Some("ignore"),
                    pre_sql: str_list(doc.get("pre_sql"), "pre_sql", stage_id)?,
                    post_sql: str_list(doc.get("post_sql"), "post_sql", stage_id)?,
                    circuit_breaker: parse_circuit_breaker(doc.get("circuit_breaker")),
                },
                vec![dep],
            ))
        }
        other => Err(IrError::UnsupportedStageType {
            stage: stage_id.to_string(),
            stage_type: other.to_string(),
        }),
    }
}

fn parse_tree_source(
    doc: &toml_edit::DocumentMut,
    id: &str,
    xml: bool,
    defaults: &ProjectDefaults,
) -> Result<(StageKind, Vec<String>), IrError> {
    let mut known = vec!["uri", "rows", "columns", "encoding", "on_parse_error", "preflight", "input"];
    if !xml {
        known.push("lines");
    }
    known_keys(doc, &known, id)?;
    let rows = parse_tree_names(&opt_str(doc.get("rows")).unwrap_or_default()).map_err(|m| invalid(id, &format!("rows: {m}")))?;
    if xml && rows.is_empty() {
        return Err(invalid(id, "'rows' must lead from the outermost element to the one that makes a row, such as \"orders/order\""));
    }
    if rows.iter().any(|n| xml && n.starts_with('@')) {
        return Err(invalid(id, "'rows' must name elements, not attributes"));
    }
    let table = doc
        .get("columns")
        .and_then(|v| v.as_table_like())
        .filter(|t| !t.is_empty())
        .ok_or_else(|| invalid(id, "list the columns in [columns], such as amt = \"decimal(18, 2)? at total/amount\""))?;
    let (mut schema, mut columns) = (Vec::new(), Vec::new());
    for (name, v) in table.iter() {
        let text = v.as_str().ok_or_else(|| invalid(id, &format!("column '{name}' must be a text such as \"string\"")))?;
        let (spec, column) = parse_tree_column(name, text, defaults.nullable).map_err(|m| invalid(id, &m))?;
        // The outermost element of an XML document has nothing above it.
        let levels = rows.len() - usize::from(xml);
        if column.path.up > levels {
            return Err(invalid(id, &format!("column '{name}' goes up {} levels, but 'rows' has only {levels} above it", column.path.up)));
        }
        if column.path.up > 0 && column.path.names[0] == rows[rows.len() - column.path.up] {
            return Err(invalid(id, &format!("column '{name}' leads back to the rows; leave out '../'")));
        }
        schema.push(spec);
        columns.push(column);
    }
    no_repeats(schema.iter().map(|c| c.name.as_str()), id)?;
    let lines = match doc.get("lines") {
        None => None,
        Some(_) => Some(opt_bool(doc.get("lines"), "lines", id)?),
    };
    let input = opt_str(doc.get("input")).filter(|i| !i.trim().is_empty());
    let dependencies = input.iter().map(|i| stage_root(i).to_string()).collect();
    let kind = StageKind::SourceTree {
        input,
        xml,
        uri: filled(doc, "uri", id)?,
        rows,
        lines,
        encoding: opt_str(doc.get("encoding")),
        schema,
        columns,
        on_parse_error_route: doc
            .get("on_parse_error")
            .and_then(|v| v.as_table_like())
            .and_then(|t| t.get("route_to"))
            .and_then(|v| v.as_str())
            .map(String::from),
        preflight: parse_preflight(doc.get("preflight")),
    };
    Ok((kind, dependencies))
}

pub(crate) fn parse_delimiter(doc: &toml_edit::DocumentMut, id: &str) -> Result<Option<u8>, IrError> {
    // Not trimmed: a tab is a delimiter too.
    match doc.get("delimiter").map(|d| d.as_str().unwrap_or("").as_bytes()) {
        None => Ok(None),
        Some([b]) if !b"\"\r\n".contains(b) => Ok(Some(*b)),
        Some(_) => Err(invalid(id, "'delimiter' must be one character, such as \"|\" or \"\\t\"")),
    }
}

pub(crate) fn parse_record_length(doc: &toml_edit::DocumentMut, id: &str) -> Result<Option<usize>, IrError> {
    let Some(v) = doc.get("record_length") else { return Ok(None) };
    let n = v.as_integer().and_then(|n| usize::try_from(n).ok()).filter(|n| *n > 0);
    n.map(Some).ok_or_else(|| invalid(id, "'record_length' must be a number of bytes"))
}

pub(crate) fn parse_record_end(doc: &toml_edit::DocumentMut, id: &str) -> Result<RecordEnd, IrError> {
    Ok(match opt_str(doc.get("record_end")).as_deref() {
        None | Some("auto") => RecordEnd::Auto,
        Some("newline") => RecordEnd::Newline,
        Some("none") => RecordEnd::None,
        Some("length") => RecordEnd::Length,
        Some(o) => return Err(invalid(id, &format!("unknown record_end '{o}'; use auto, newline, none or length"))),
    })
}

/// `when = "1"` or `when = ["1", "2"]`, taken as written: a record type may be a blank.
pub(crate) fn record_type_values(item: Option<&Item>) -> Vec<String> {
    match item {
        Some(v) if v.is_str() => v.as_str().map(String::from).into_iter().collect(),
        Some(v) => v.as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default(),
        None => Vec::new(),
    }
}

pub(crate) fn parse_encoding(doc: &toml_edit::DocumentMut, id: &str) -> Result<Option<String>, IrError> {
    let encoding = opt_str(doc.get("encoding"));
    match &encoding {
        Some(e) if !is_encoding(e) => Err(invalid(
            id,
            &format!("unknown encoding '{e}'; use {ENCODINGS}"),
        )),
        _ => Ok(encoding),
    }
}

/// The encoding, and whether a mark at the start of the file says that it is UTF-8.
pub(crate) fn parse_csv_encoding(doc: &toml_edit::DocumentMut, id: &str) -> Result<(Option<String>, bool), IrError> {
    if opt_str(doc.get("encoding")).is_some_and(|e| e.eq_ignore_ascii_case("utf-8-bom")) {
        return Ok((None, true));
    }
    let encoding = parse_encoding(doc, id)?;
    if encoding.as_deref().is_some_and(is_ebcdic) {
        return Err(invalid(id, "EBCDIC is for fixed-width records; use format = \"fixed\""));
    }
    Ok((encoding, false))
}

fn parse_csv_output(doc: &toml_edit::DocumentMut, id: &str) -> Result<CsvOutput, IrError> {
    let (encoding, bom) = parse_csv_encoding(doc, id)?;
    let pattern = |key: &str| {
        let text = opt_str(doc.get(key));
        text.map(|t| DatePattern::from_letters(&t).map_err(|m| invalid(id, &format!("{key}: {m}")))).transpose()
    };
    let null_text = doc.get("null_text").and_then(|v| v.as_str()).unwrap_or("").to_string();
    if null_text.contains(['"', '\r', '\n']) {
        return Err(invalid(id, "'null_text' cannot hold quotes or line breaks"));
    }
    Ok(CsvOutput {
        delimiter: parse_delimiter(doc, id)?.unwrap_or(b','),
        has_header: doc.get("has_header").and_then(|v| v.as_bool()).unwrap_or(true),
        quotes: match one_of(doc.get("quotes"), "quotes", &["needed", "always", "never"], id)?.as_deref() {
            Some("always") => CsvQuotes::Always,
            Some("never") => CsvQuotes::Never,
            _ => CsvQuotes::Needed,
        },
        crlf: one_of(doc.get("line_end"), "line_end", &["lf", "crlf"], id)?.as_deref() == Some("crlf"),
        encoding,
        bom,
        null_text,
        date_format: pattern("date_format")?,
        timestamp_format: pattern("timestamp_format")?,
    })
}

fn parse_fixed_sink(doc: &toml_edit::DocumentMut, id: &str, defaults: &ProjectDefaults) -> Result<(StageKind, Vec<String>), IrError> {
    known_keys(
        doc,
        &[
            "input", "uri", "format_file", "columns", "encoding", "record_end", "record_length", "blank_if_null", "commit_protocol", "circuit_breaker",
        ],
        id,
    )?;
    let input = filled(doc, "input", id)?;
    let layout = match (parse_layout(doc.as_table(), id)?, format::format_file(doc.get("format_file"), id)?) {
        (Some(l), None) => FixedTarget::Columns(l),
        (None, Some(path)) => {
            if let Some(k) = ["encoding", "record_length"].iter().find(|k| doc.contains_key(k)) {
                return Err(invalid(id, &format!("the format file says '{k}'; remove it here")));
            }
            let format = Arc::new(FormatFiles::load_any(&path, defaults, id)?);
            FixedTarget::Format { path, format }
        }
        _ => return Err(invalid(id, "give the layout as 'format_file' or [columns], one of them")),
    };
    let encoding = parse_encoding(doc, id)?;
    let record_end =
        one_of(doc.get("record_end"), "record_end", &["auto", "newline", "crlf", "none", "length"], id)?;
    let blank_if_null = match doc.get("blank_if_null") {
        Some(v) if v.as_str() == Some("all") => BlankNulls::All,
        v => match str_list(v, "blank_if_null", id)? {
            names if names.is_empty() => BlankNulls::None,
            names => BlankNulls::Columns(names),
        },
    };
    let dep = stage_root(&input).to_string();
    let kind = StageKind::SinkFixed {
        input,
        uri: filled(doc, "uri", id)?,
        fixed: FixedOutput {
            layout,
            encoding,
            record_end: match record_end.as_deref() {
                Some("newline") => Some(FixedEnd::Newline),
                Some("crlf") => Some(FixedEnd::CrLf),
                Some("none") => Some(FixedEnd::None),
                Some("length") => Some(FixedEnd::Length),
                _ => None,
            },
            record_length: parse_record_length(doc, id)?,
            blank_if_null,
        },
        commit_protocol: one_of(doc.get("commit_protocol"), "commit_protocol", &["two_phase_staging", "direct"], id)?,
        circuit_breaker: parse_circuit_breaker(doc.get("circuit_breaker")),
    };
    Ok((kind, vec![dep]))
}

/// Which reader or writer a `source.file` or `sink.file` uses: `source.csv` and so on, by `format`
/// or, without it, by the end of the file name. Those names are used in this crate only.
fn file_format(
    stage_type: &str,
    doc: &toml_edit::DocumentMut,
    id: &str,
) -> Result<Option<(String, toml_edit::DocumentMut)>, IrError> {
    const FORMATS: &[&str] = &["csv", "fixed", "json", "xml", "parquet", "excel"];
    let Some((way, kind)) = stage_type.split_once('.').filter(|(w, _)| ["source", "sink"].contains(w)) else {
        return Ok(None);
    };
    let kind = if kind == "copybook" { "fixed" } else { kind };
    if FORMATS.contains(&kind) {
        let m = format!("type '{stage_type}' is now type = \"{way}.file\" with format = \"{kind}\"");
        return Err(invalid(id, &m));
    }
    if kind != "file" {
        return Ok(None);
    }
    let format = match one_of(doc.get("format"), "format", FORMATS, id)? {
        Some(f) => f,
        None if way == "sink" && doc.contains_key("format_file") => "fixed".to_string(),
        None => {
            let uri = opt_str(doc.get("uri")).unwrap_or_default().to_ascii_lowercase();
            let uri = uri.strip_suffix(".gz").unwrap_or(&uri);
            let end = uri.rsplit_once('.').map_or("", |(_, e)| e);
            let end = if ["xlsx", "xlsm", "xlsb", "xls", "ods"].contains(&end) { "excel" } else { end };
            let found = FORMATS.iter().find(|f| **f == end && end != "fixed");
            found.map(|f| f.to_string()).ok_or_else(|| {
                invalid(id, &format!("the file name does not tell the format; set format to one of: {}", FORMATS.join(", ")))
            })?
        }
    };
    let packed = opt_str(doc.get("uri")).is_some_and(|u| u.to_ascii_lowercase().ends_with(".gz"));
    if packed && ["parquet", "excel"].contains(&format.as_str()) {
        return Err(invalid(id, &format!("{format} files are compressed already; leave out .gz")));
    }
    let mut doc = doc.clone();
    doc.remove("format");
    Ok(Some((format!("{way}.{format}"), doc)))
}

fn parse_excel_source(
    doc: &toml_edit::DocumentMut,
    id: &str,
    defaults: &ProjectDefaults,
) -> Result<(StageKind, Vec<String>), IrError> {
    known_keys(doc, &["uri", "sheet", "range", "header", "has_header", "columns", "on_parse_error", "preflight"], id)?;
    let table = doc
        .get("columns")
        .and_then(|v| v.as_table_like())
        .filter(|t| !t.is_empty())
        .ok_or_else(|| invalid(id, "list the columns in [columns], such as amt = \"decimal(18, 2) at Amount\""))?;
    let has_header = doc.get("has_header").is_none() || opt_bool(doc.get("has_header"), "has_header", id)?;
    let header_left = one_of(doc.get("header"), "header", &["top", "left"], id)?.is_some_and(|h| h == "left");
    if header_left && !has_header {
        return Err(invalid(id, "header = \"left\" means that the names are in the first column, so it does not go with has_header = false"));
    }
    let sheets = match doc.get("sheet") {
        None => ExcelSheets::Only,
        Some(v) => match (v.as_str(), v.as_array()) {
            (Some(s), _) if s.contains('*') => ExcelSheets::Like(s.to_string()),
            (Some(s), _) => ExcelSheets::Named(s.to_string()),
            (_, Some(a)) if !a.is_empty() && a.iter().all(|n| n.as_str().is_some_and(|n| !n.contains('*'))) => {
                ExcelSheets::List(a.iter().filter_map(|n| n.as_str().map(String::from)).collect())
            }
            _ => return Err(invalid(id, "'sheet' must be the name of a sheet, a list of names such as [\"Jan\", \"Feb\"], or \"*\" for all")),
        },
    };
    if let ExcelSheets::List(all) = &sheets {
        no_repeats(all.iter().map(String::as_str), id)?;
    }
    let (mut schema, mut columns) = (Vec::new(), Vec::new());
    for (name, v) in table.iter() {
        let text = v.as_str().ok_or_else(|| invalid(id, &format!("column '{name}' must be a text such as \"string\"")))?;
        let (spec, column) = parse_excel_column(name, text, defaults.nullable).map_err(|m| invalid(id, &m))?;
        if let (false, Some(at)) = (has_header, &column.at) {
            if excel_column(at).is_none() {
                return Err(invalid(id, &format!("column '{name}': without a header row, 'at' must be a column letter such as C")));
            }
        }
        schema.push(spec);
        columns.push(column);
    }
    if !has_header && columns.iter().any(|c| c.at.is_some()) && columns.iter().any(|c| c.at.is_none()) {
        return Err(invalid(id, "without a header row, give 'at' for every column or for none"));
    }
    if sheets.several() {
        schema.push(ColumnSpec { nullable: false, ..parse_excel_column(SHEET_COLUMN, "string", false).map_err(|m| invalid(id, &m))?.0 });
    }
    no_repeats(schema.iter().map(|c| c.name.as_str()), id)?;
    let text = |key: &str| match doc.get(key) {
        None => Ok(None),
        Some(v) if v.is_str() => Ok(opt_str(Some(v))),
        Some(_) => Err(invalid(id, &format!("'{key}' must be text in quotes"))),
    };
    let kind = StageKind::SourceExcel {
        uri: filled(doc, "uri", id)?,
        sheets,
        range: text("range")?.map_or(Ok(ExcelRange::default()), |r| parse_excel_range(&r)).map_err(|m| invalid(id, &m))?,
        has_header,
        header_left,
        schema,
        columns,
        on_parse_error_route: doc
            .get("on_parse_error")
            .and_then(|v| v.as_table_like())
            .and_then(|t| t.get("route_to"))
            .and_then(|v| v.as_str())
            .map(String::from),
        preflight: parse_preflight(doc.get("preflight")),
    };
    Ok((kind, vec![]))
}

fn parse_excel_sink(doc: &toml_edit::DocumentMut, id: &str) -> Result<(StageKind, Vec<String>), IrError> {
    known_keys(doc, &["input", "uri", "sheet", "more_sheets", "has_header", "commit_protocol", "circuit_breaker"], id)?;
    let (input, uri) = (filled(doc, "input", id)?, filled(doc, "uri", id)?);
    if !uri.to_ascii_lowercase().ends_with(".xlsx") {
        return Err(invalid(id, "Excel files are written as .xlsx; end 'uri' with that"));
    }
    let sheet = opt_str(doc.get("sheet"));
    let mut more_sheets = Vec::new();
    if let Some(item) = doc.get("more_sheets") {
        let how = || invalid(id, "'more_sheets' has one line for each further sheet: \"name of the sheet\" = \"node\"");
        for (name, from) in item.as_table_like().ok_or_else(how)?.iter() {
            let from = from.as_str().map(str::trim).filter(|f| !f.is_empty()).ok_or_else(how)?;
            more_sheets.push((name.to_string(), from.to_string()));
        }
    }
    let mut taken = HashSet::new();
    for s in std::iter::once(sheet.as_deref().unwrap_or("Sheet1")).chain(more_sheets.iter().map(|(s, _)| s.as_str())) {
        if s.trim().is_empty() || s.encode_utf16().count() > 31 || s.contains(['[', ']', ':', '*', '?', '/', '\\']) || s.starts_with('\'') || s.ends_with('\'') {
            return Err(invalid(id, "a sheet name has at most 31 characters and none of [ ] : * ? / \\"));
        }
        // Excel does not tell upper and lower case apart.
        if !taken.insert(s.to_lowercase()) {
            return Err(invalid(id, &format!("two sheets have the name '{s}'")));
        }
    }
    let mut deps = vec![stage_root(&input).to_string()];
    for (_, i) in &more_sheets {
        let dep = stage_root(i).to_string();
        if !deps.contains(&dep) {
            deps.push(dep);
        }
    }
    let kind = StageKind::SinkExcel {
        input,
        uri,
        sheet,
        more_sheets,
        has_header: doc.get("has_header").is_none() || opt_bool(doc.get("has_header"), "has_header", id)?,
        commit_protocol: one_of(doc.get("commit_protocol"), "commit_protocol", &["two_phase_staging", "direct"], id)?,
        circuit_breaker: parse_circuit_breaker(doc.get("circuit_breaker")),
    };
    Ok((kind, deps))
}

fn parse_tree_sink(doc: &toml_edit::DocumentMut, id: &str, xml: bool) -> Result<(StageKind, Vec<String>), IrError> {
    let mut known = vec!["input", "uri", "commit_protocol", "circuit_breaker"];
    known.extend(if xml { &["root", "row"][..] } else { &["layout"] });
    known_keys(doc, &known, id)?;
    let input = filled(doc, "input", id)?;
    let output = if xml {
        let name = |key: &str, default: &str| {
            let n = opt_str(doc.get(key)).unwrap_or_else(|| default.to_string());
            if is_xml_name(&n) { Ok(n) } else { Err(invalid(id, &format!("'{n}' cannot be the name of an XML element"))) }
        };
        TreeOutput::Xml { root: name("root", "rows")?, row: name("row", "row")? }
    } else {
        match one_of(doc.get("layout"), "layout", &["lines", "array"], id)?.as_deref() {
            Some("array") => TreeOutput::JsonArray,
            _ => TreeOutput::JsonLines,
        }
    };
    let dep = stage_root(&input).to_string();
    let kind = StageKind::SinkTree {
        input,
        uri: filled(doc, "uri", id)?,
        output,
        commit_protocol: one_of(doc.get("commit_protocol"), "commit_protocol", &["two_phase_staging", "direct"], id)?,
        circuit_breaker: parse_circuit_breaker(doc.get("circuit_breaker")),
    };
    Ok((kind, vec![dep]))
}

fn parse_pivot(doc: &toml_edit::DocumentMut, id: &str) -> Result<(StageKind, Vec<String>), IrError> {
    known_keys(doc, &["input", "keys", "names_from", "values_from", "values", "function", "unlisted"], id)?;
    let input = filled(doc, "input", id)?;
    let keys = str_list(doc.get("keys"), "keys", id)?;
    let names_from = filled(doc, "names_from", id)?;
    let values_from = str_list(doc.get("values_from"), "values_from", id)?;
    if keys.is_empty() || values_from.is_empty() {
        return Err(invalid(id, "transform.pivot needs 'keys' and 'values_from'"));
    }
    // `"USD"`, or `"USD = amt_usd"` to choose the column's name.
    let values: Vec<(String, String)> = str_list(doc.get("values"), "values", id)?
        .iter()
        .map(|v| {
            let (value, name) = v.split_once('=').unwrap_or((v, v));
            (value.trim().to_string(), name.trim().to_string())
        })
        .collect();
    if values.is_empty() {
        return Err(invalid(
            id,
            &format!("'values' must list which values of '{names_from}' become columns, such as [\"HKD\", \"USD\"]"),
        ));
    }
    let function = one_of(doc.get("function"), "function", &["sum", "max", "min", "count", "avg"], id)?;
    let unlisted = one_of(doc.get("unlisted"), "unlisted", &["fail_job", "ignore"], id)?;
    let kind = StageKind::TransformPivot {
        input: input.clone(),
        keys,
        names_from,
        values_from,
        values,
        function,
        ignore_others: unlisted.as_deref() == Some("ignore"),
    };
    let names = kind.pivot_columns();
    no_repeats(names.iter().map(|(n, ..)| n.as_str()), id)?;
    Ok((kind, vec![stage_root(&input).to_string()]))
}

fn parse_unpivot(doc: &toml_edit::DocumentMut, id: &str) -> Result<(StageKind, Vec<String>), IrError> {
    known_keys(doc, &["input", "columns", "value_to", "values", "name_to", "index_to", "skip_empty"], id)?;
    let input = filled(doc, "input", id)?;
    let (columns, value_to) = (str_list(doc.get("columns"), "columns", id)?, opt_str(doc.get("value_to")));
    let mut values = Vec::new();
    match (doc.get("values"), columns.is_empty(), value_to) {
        (None, false, Some(to)) => values.push((to, columns)),
        (Some(t), true, None) => {
            let t = t.as_table_like().ok_or_else(|| invalid(id, "write [values] with one list of columns per output column"))?;
            for (name, list) in t.iter() {
                values.push((name.to_string(), str_list(Some(list), name, id)?));
            }
        }
        _ => {
            return Err(invalid(
                id,
                "transform.unpivot needs 'columns' and 'value_to', or [values] when several columns are filled at once",
            ))
        }
    }
    let n = values.first().map_or(0, |(_, l)| l.len());
    if n == 0 || values.iter().any(|(_, l)| l.len() != n) {
        return Err(invalid(id, "every list in [values] must name the same number of columns"));
    }
    let (name_to, index_to) = (opt_str(doc.get("name_to")), opt_str(doc.get("index_to")));
    no_repeats(values.iter().map(|(n, _)| n.as_str()).chain(name_to.as_deref()).chain(index_to.as_deref()), id)?;
    let skip_empty = opt_bool(doc.get("skip_empty"), "skip_empty", id)?;
    let dep = stage_root(&input).to_string();
    Ok((StageKind::TransformUnpivot { input, values, name_to, index_to, skip_empty }, vec![dep]))
}

fn no_repeats<'a>(names: impl Iterator<Item = &'a str>, id: &str) -> Result<(), IrError> {
    let mut seen = HashSet::new();
    for n in names {
        if !seen.insert(n.to_ascii_lowercase()) {
            return Err(invalid(id, &format!("there would be two columns named '{n}'")));
        }
    }
    Ok(())
}

fn parse_fixed_source(
    doc: &toml_edit::DocumentMut,
    id: &str,
    defaults: &ProjectDefaults,
) -> Result<(StageKind, Vec<String>), IrError> {
    known_keys(
        doc,
        &[
            "uri", "columns", "encoding", "record_end", "record_length", "record_type",
            "records", "has_header_trailer", "schema", "pii", "on_parse_error", "preflight",
        ],
        id,
    )?;
    let uri = req_str(doc, "uri", id)?;
    let layout = parse_layout(doc.as_table(), id)?;
    let has_header_trailer = opt_bool(doc.get("has_header_trailer"), "has_header_trailer", id)?;
    let encoding = opt_str(doc.get("encoding"));
    let record_end = parse_record_end(doc, id)?;
    let record_length = parse_record_length(doc, id)?;
    let record_type = opt_str(doc.get("record_type"))
        .map(|t| {
            parse_record_type(&t).ok_or_else(|| {
                invalid(id, "'record_type' must be the first byte and the length, such as \"1:1\"")
            })
        })
        .transpose()?;
    let mut records = Vec::new();
    if let Some(tables) = doc.get("records") {
        let tables = tables.as_table_like().ok_or_else(|| invalid(id, "write each kind of record as [records.<name>]"))?;
        for (name, item) in tables.iter() {
            let t = item
                .as_table_like()
                .ok_or_else(|| invalid(id, &format!("[records.{name}] must be a table")))?;
            let whose = format!("{id}, [records.{name}]");
            no_layout_files(t, &whose)?;
            let allowed = ["when", "columns", "check", "carry"];
            if let Some((k, _)) = t.iter().find(|(k, _)| !allowed.contains(k)) {
                return Err(invalid(&whose, &format!("unknown setting '{k}'; a record has: {}", allowed.join(", "))));
            }
            if name == "reject" || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                return Err(invalid(&whose, "use letters, digits and _ for the name of a record; 'reject' is taken"));
            }
            let when = record_type_values(t.get("when"));
            if when.is_empty() || when.iter().any(String::is_empty) {
                return Err(invalid(&whose, "'when' must hold the record type, such as \"1\""));
            }
            let mut carry = Vec::new();
            for c in str_list(t.get("carry"), "carry", &whose)? {
                let (r, col) = c.split_once('.').ok_or_else(|| {
                    invalid(&whose, &format!("carry '{c}' must name a record and a column, such as \"header.batch_date\""))
                })?;
                carry.push((r.trim().to_string(), col.trim().to_string()));
            }
            let checks = str_list(t.get("check"), "check", &whose)?
                .iter()
                .map(|c| parse_record_check(c).map_err(|m| invalid(&whose, &m)))
                .collect::<Result<Vec<_>, _>>()?;
            let layout = parse_layout(t, &whose)?;
            if layout.is_none() && (!checks.is_empty() || !carry.is_empty()) {
                return Err(invalid(&whose, "'check' and 'carry' need a layout"));
            }
            records.push(FixedRecord { name: name.to_string(), when, layout, checks, carry });
        }
        for r in &records {
            let named = r.checks.iter().filter_map(|c| c.record.as_ref()).chain(r.carry.iter().map(|(n, _)| n));
            for n in named {
                if !records.iter().any(|o| o.name == *n) {
                    return Err(invalid(id, &format!("[records.{}] mentions '{n}', but there is no [records.{n}]", r.name)));
                }
            }
        }
    }
    if records.is_empty() == record_type.is_some() {
        return Err(invalid(id, "'record_type' and [records.<name>] go together"));
    }
    if layout.is_none() == records.is_empty() {
        return Err(invalid(id, "give the layout as 'format_file' or [columns], or [columns] in each [records.<name>]"));
    }
    if has_header_trailer && !records.is_empty() {
        return Err(invalid(id, "'has_header_trailer' does not go with [records]; describe the header and trailer there"));
    }
    let mut schema = parse_schema_table(doc.get("schema").and_then(|v| v.as_table()), defaults.nullable)?;
    let mut pii = str_list(doc.get("pii"), "pii", id)?;
    pii.extend(schema.iter().filter(|c| c.pii).map(|c| c.name.clone()));
    if let (Some(l), true) = (&layout, schema.is_empty()) {
        schema = l.columns.iter().map(|c| fixed_column_spec(c, pii.contains(&c.name))).collect();
    }
    let on_parse_error_route = doc
        .get("on_parse_error")
        .and_then(|v| v.as_table_like())
        .and_then(|t| t.get("route_to"))
        .and_then(|v| v.as_str())
        .map(String::from);
    let preflight = parse_preflight(doc.get("preflight"));
    let kind = StageKind::SourceFixed {
        uri,
        layout,
        encoding,
        record_end,
        record_length,
        has_header_trailer,
        record_type,
        records,
        schema,
        pii,
        on_parse_error_route,
        preflight,
    };
    Ok((kind, vec![]))
}

fn parse_format_source(
    doc: &toml_edit::DocumentMut,
    path: &str,
    id: &str,
    defaults: &ProjectDefaults,
) -> Result<(StageKind, Vec<String>), IrError> {
    const KEYS: &[&str] = &["uri", "format_file", "rows", "on_parse_error", "preflight"];
    if let Some((k, _)) = doc.iter().find(|(k, _)| !["id", "type"].contains(k) && !KEYS.contains(k)) {
        let m = format!("unknown setting '{k}'; with 'format_file' this node has: {}. The format file says how the file is written", KEYS.join(", "));
        return Err(invalid(id, &m));
    }
    check_node(doc, "source.format", id)?;
    let route = doc.get("on_parse_error").and_then(|v| v.as_table_like()).and_then(|t| t.get("route_to"));
    let rows = opt_str(doc.get("rows"));
    let mut format = FormatFiles::load_any(path, defaults, id)?;
    if let Some(r) = &rows {
        format = format.with_rows(r, id)?;
    }
    let kind = StageKind::SourceFormat {
        uri: filled(doc, "uri", id)?,
        path: path.to_string(),
        format: Arc::new(format),
        rows,
        on_parse_error_route: opt_str(route),
        preflight: parse_preflight(doc.get("preflight")),
    };
    Ok((kind, vec![]))
}

pub(crate) fn fixed_column_spec(c: &FixedColumn, pii: bool) -> ColumnSpec {
    let field_type = match &c.kind {
        FixedKind::Text | FixedKind::Graphic | FixedKind::National | FixedKind::List { .. } => FieldType::String,
        FixedKind::Date(_) => FieldType::Date,
        FixedKind::Timestamp(_) => FieldType::Timestamp,
        _ if c.integer => FieldType::Int64,
        FixedKind::Zoned { digits, scale, .. }
        | FixedKind::Packed { digits, scale, .. }
        | FixedKind::Binary { digits, scale, .. }
        | FixedKind::Number { digits, scale, .. } => {
            FieldType::Decimal { precision: *digits as u8, scale: *scale as i8 }
        }
    };
    ColumnSpec { name: c.name.clone(), field_type, nullable: c.null != NullRule::Never, pii }
}

/// Settings of earlier versions that named another file with the layout.
fn no_layout_files(t: &dyn toml_edit::TableLike, stage: &str) -> Result<(), IrError> {
    match ["copybook", "schema_file"].iter().find(|k| t.contains_key(k)) {
        Some(k) => Err(invalid(stage, &format!(
            "'{k}' is no longer a setting; turn that file into a format file with `clearpipe format new <file>` and give it as 'format_file'"
        ))),
        None => Ok(()),
    }
}

fn parse_layout(t: &dyn toml_edit::TableLike, stage: &str) -> Result<Option<FixedLayout>, IrError> {
    no_layout_files(t, stage)?;
    Ok(match t.get("columns") {
        None => None,
        Some(c) => {
            let c = c.as_table_like().ok_or_else(|| invalid(stage, "'columns' must be a table"))?;
            let list = c
                .iter()
                .map(|(k, v)| match v.as_str() {
                    Some(s) => Ok((k.to_string(), s.to_string())),
                    None => Err(invalid(stage, &format!("column '{k}' must be a text such as \"string(10)\""))),
                })
                .collect::<Result<Vec<_>, _>>()?;
            Some(parse_fixed_columns(&list).map_err(|m| invalid(stage, &m))?)
        }
    })
}

/// Whether an `exec.db` waits, directly or not, for a table to be written. Then it runs when the
/// outputs are published.
pub fn runs_after_writing(stages: &HashMap<String, StageNode>, id: &str) -> bool {
    stages.get(id).is_some_and(|s| {
        s.kind.is_sink() || s.kind.waits_for().iter().any(|a| runs_after_writing(stages, a))
    })
}

/// The nodes by name. A check that stops at the first mistake must find the same one every time,
/// and a map gives its entries in another order in every run.
fn by_name(stages: &HashMap<String, StageNode>) -> impl Iterator<Item = (&String, &StageNode)> {
    let mut all: Vec<_> = stages.iter().collect();
    all.sort_by(|a, b| a.0.cmp(b.0));
    all.into_iter()
}

fn check_sql_steps(stages: &HashMap<String, StageNode>) -> Result<(), IrError> {
    for (_, s) in by_name(stages) {
        let reads = matches!(s.kind, StageKind::SourceDb { .. });
        for a in s.kind.waits_for() {
            let Some(first) = stages.get(a) else { continue };
            let may = match &first.kind {
                StageKind::ExecDb { .. } => true,
                StageKind::SinkDb { .. } => !reads,
                _ => false,
            };
            if !may {
                let kinds = if reads { "exec.db" } else { "sink.db and exec.db" };
                return Err(invalid(&s.id, &format!("'after' takes {kinds} nodes only; '{a}' is a {}", first.kind.type_name())));
            }
            if first.kind.database() != s.kind.database() {
                return Err(invalid(
                    &s.id,
                    &format!(
                        "'{a}' uses another connection, where changes stay invisible until the run ends; \
                         put this step into a pipeline that runs afterwards"
                    ),
                ));
            }
            if reads && runs_after_writing(stages, a) {
                return Err(invalid(
                    &s.id,
                    &format!("'{a}' runs after a table is written, which is at the end of the run; read the table in a pipeline that runs afterwards"),
                ));
            }
        }
    }
    Ok(())
}

/// A file with several kinds of records has no single output; whoever reads it must say which.
/// A node that writes has none, except for the rows a table does not take.
fn check_ports(stages: &HashMap<String, StageNode>) -> Result<(), IrError> {
    for (_, s) in by_name(stages) {
        for (_, input) in s.kind.inputs() {
            let (from, port) = input.split_once('.').map_or((input, None), |(a, b)| (a, Some(b)));
            match stages.get(from).map(|s| &s.kind) {
                Some(StageKind::SinkDb { .. }) if port != Some("reject") => {
                    let m = format!("'{from}' writes a table; its only output is '{from}.reject', the rows that do not fit it");
                    return Err(invalid(&s.id, &m));
                }
                Some(k) if k.is_sink() && !matches!(k, StageKind::SinkDb { .. }) => {
                    return Err(invalid(&s.id, &format!("'{from}' writes a file and has no output to read")));
                }
                _ => {}
            }
            let ports: Vec<String> = match stages.get(from).map(|s| &s.kind) {
                Some(StageKind::SourceFixed { records, .. }) => {
                    records.iter().filter(|r| r.layout.is_some()).map(|r| format!("{from}.{}", r.name)).collect()
                }
                Some(StageKind::SourceFormat { format, .. }) if format.has_kinds() => {
                    format.outputs.iter().map(|o| format!("{from}.{}", o.name)).collect()
                }
                _ => continue,
            };
            if ports.is_empty() || port == Some("reject") {
                continue;
            }
            if !ports.contains(&input.to_string()) {
                return Err(invalid(&s.id, &format!("'{input}' is not an output; choose one of: {}", ports.join(", "))));
            }
        }
    }
    Ok(())
}

/// `route_to` names the node that receives the bad rows, or is just "reject".
fn check_reject_routes(stages: &HashMap<String, StageNode>) -> Result<(), IrError> {
    for (_, s) in by_name(stages) {
        let Some(to) = s.kind.reject_route().filter(|r| *r != "reject") else { continue };
        let port = format!("{}.reject", s.id);
        if !stages.get(to).is_some_and(|t| t.kind.inputs().iter().any(|(_, i)| *i == port)) {
            let m = format!("on_parse_error.route_to = \"{to}\", but no node '{to}' reads '{port}'");
            return Err(invalid(&s.id, &m));
        }
    }
    Ok(())
}

pub(crate) fn invalid(stage: &str, message: &str) -> IrError {
    IrError::InvalidConfig { stage: stage.to_string(), message: message.to_string() }
}

const JOIN_STEP_KEYS: &[&str] =
    &["right", "keys", "how", "select", "right_filter", "trim_keys", "on_duplicate", "order_by"];
const LOOKUP_STEP_KEYS: &[&str] =
    &["ref", "keys", "range", "select", "ref_filter", "trim_keys", "on_duplicate", "order_by", "on_miss"];

fn parse_join_step(
    table: &Table,
    alias: String,
    base: Option<&JoinStep>,
    functions: &HashMap<String, FnDef>,
    stage_id: &str,
) -> Result<JoinStep, IrError> {
    if base.is_some() {
        known_table_keys(table, JOIN_STEP_KEYS, stage_id)?;
    }
    let right = filled(table, "right", stage_id)?;
    let keys = match table.get("keys") {
        Some(v) => parse_join_keys(Some(v), stage_id)?,
        None => base.map_or_else(Vec::new, |b| b.keys.clone()),
    };
    if keys.is_empty() {
        return Err(invalid(stage_id, "transform.join needs 'keys', such as keys = [\"cust_id\"]"));
    }
    if table.get("how").and_then(|v| v.as_str()).is_some_and(|h| h.trim().eq_ignore_ascii_case("right")) {
        return Err(invalid(stage_id, "there is no right join; swap 'left' and 'right' and use how = \"left\""));
    }
    let how = match one_of(table.get("how"), "how", &["inner", "left", "full"], stage_id)? {
        Some(h) => h,
        None => base.map_or_else(|| "inner".to_string(), |b| b.how.clone()),
    };
    let trim_keys = match table.get("trim_keys") {
        Some(v) => opt_bool(Some(v), "trim_keys", stage_id)?,
        None => base.is_some_and(|b| b.trim_keys),
    };
    let right_filter = opt_expr(table.get("right_filter"), functions)?;
    let (on_duplicate, order_by) = parse_on_duplicate(table, &["fail_job", "keep_first", "keep_all"], stage_id)?;
    Ok(JoinStep {
        alias,
        right,
        keys,
        how,
        select: str_list(table.get("select"), "select", stage_id)?,
        right_filter,
        trim_keys,
        on_duplicate,
        order_by,
    })
}

fn parse_lookup_step(
    table: &Table,
    alias: String,
    base: Option<&LookupStep>,
    functions: &HashMap<String, FnDef>,
    stage_id: &str,
) -> Result<LookupStep, IrError> {
    if base.is_some() {
        known_table_keys(table, LOOKUP_STEP_KEYS, stage_id)?;
    }
    let ref_stage = filled(table, "ref", stage_id)?;
    let keys = match table.get("keys") {
        Some(v) => parse_join_keys(Some(v), stage_id)?,
        None => base.map_or_else(Vec::new, |b| b.keys.clone()),
    };
    let range = match table.get("range") {
        None => None,
        Some(v) => {
            let t = item_as_subtable(v)
                .ok_or_else(|| invalid(stage_id, "'range' must be a table, such as [range] with value and from"))?;
            let need = |k: &str| {
                opt_str(t.get(k)).ok_or_else(|| invalid(stage_id, &format!("[range] needs '{k}'")))
            };
            if let Some((k, _)) = t
                .iter()
                .find(|(k, _)| !["value", "from", "to", "include_to", "on_overlap"].contains(k))
            {
                return Err(invalid(stage_id, &format!("[range] has no setting '{k}'")));
            }
            let overlap =
                one_of(t.get("on_overlap"), "range.on_overlap", &["fail_job", "take_latest"], stage_id)?;
            Some(LookupRangeIr {
                value: need("value")?,
                from: need("from")?,
                to: opt_str(t.get("to")),
                include_to: opt_bool(t.get("include_to"), "range.include_to", stage_id)?,
                take_latest: overlap.as_deref() == Some("take_latest"),
            })
        }
    };
    if keys.is_empty() && range.is_none() {
        return Err(invalid(stage_id, "transform.lookup needs 'keys', a [range], or both"));
    }
    let on_miss = match one_of(table.get("on_miss"), "on_miss", &["null_fill", "reject", "fail_job"], stage_id)? {
        Some(m) => m,
        None => base.map_or_else(|| "null_fill".to_string(), |b| b.on_miss.clone()),
    };
    let trim_keys = match table.get("trim_keys") {
        Some(v) => opt_bool(Some(v), "trim_keys", stage_id)?,
        None => base.is_some_and(|b| b.trim_keys),
    };
    let ref_filter = opt_expr(table.get("ref_filter"), functions)?;
    let (on_duplicate, order_by) = parse_on_duplicate(table, &["fail_job", "keep_first"], stage_id)?;
    if on_duplicate == "keep_first" && range.as_ref().is_some_and(|r| r.to.is_some()) {
        return Err(invalid(
            stage_id,
            "on_duplicate is not used when [range] has a 'to'; set range.on_overlap = \"take_latest\" instead",
        ));
    }
    Ok(LookupStep {
        alias,
        ref_stage,
        keys,
        range,
        select: str_list(table.get("select"), "select", stage_id)?,
        ref_filter,
        trim_keys,
        on_duplicate,
        order_by,
        on_miss,
    })
}

/// Refuse settings the node does not have, so a misspelt one is not silently ignored.
fn known_keys(doc: &toml_edit::DocumentMut, allowed: &[&str], stage: &str) -> Result<(), IrError> {
    match doc.iter().find(|(k, _)| !["id", "type", "unfinished"].contains(k) && !allowed.contains(k)) {
        Some((k, _)) => {
            Err(invalid(stage, &format!("unknown setting '{k}'; this node has: {}", allowed.join(", "))))
        }
        None => Ok(()),
    }
}

fn known_table_keys(table: &Table, allowed: &[&str], stage: &str) -> Result<(), IrError> {
    match table.iter().find(|(k, _)| !allowed.contains(k)) {
        Some((k, _)) => {
            Err(invalid(stage, &format!("unknown setting '{k}'; expected one of: {}", allowed.join(", "))))
        }
        None => Ok(()),
    }
}

fn more_tables<'a>(item: Option<&'a Item>, stage: &str) -> Result<Vec<&'a Table>, IrError> {
    let Some(item) = item else { return Ok(Vec::new()) };
    if let Some(arr) = item.as_array_of_tables() {
        return Ok(arr.iter().collect());
    }
    if item.as_array().is_some_and(|a| a.is_empty()) {
        return Ok(Vec::new());
    }
    Err(invalid(stage, "'more' must be a list of tables, written as [[more]]"))
}

fn in_more(stage: &str, block: usize, e: IrError) -> IrError {
    match e {
        IrError::InvalidConfig { stage, message } => {
            IrError::InvalidConfig { stage, message: format!("[[more]] {block}: {message}") }
        }
        other => invalid(stage, &format!("[[more]] {block}: {other}")),
    }
}

/// A string setting; blank counts as not set.
pub(crate) fn opt_str(item: Option<&Item>) -> Option<String> {
    item.and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()).map(String::from)
}

fn filled(table: &Table, key: &str, stage: &str) -> Result<String, IrError> {
    opt_str(table.get(key)).ok_or_else(|| invalid(stage, &format!("'{key}' is not filled in")))
}

pub(crate) fn opt_bool(item: Option<&Item>, key: &str, stage: &str) -> Result<bool, IrError> {
    match item {
        None => Ok(false),
        Some(v) => v.as_bool().ok_or_else(|| invalid(stage, &format!("'{key}' must be true or false"))),
    }
}

fn opt_expr(item: Option<&Item>, functions: &HashMap<String, FnDef>) -> Result<Option<String>, IrError> {
    opt_str(item).map(|e| inline_functions(&e, functions)).transpose()
}

/// What `transform.change_capture` adds to each row.
pub const CHANGE_COLUMNS: [&str; 2] = ["change_type", "changed_columns"];

/// A list of strings; a single string counts as a list of one.
pub(crate) fn str_list(item: Option<&Item>, key: &str, stage: &str) -> Result<Vec<String>, IrError> {
    let Some(item) = item else { return Ok(Vec::new()) };
    if item.is_str() {
        return Ok(opt_str(Some(item)).into_iter().collect());
    }
    let wrong = || invalid(stage, &format!("'{key}' must be a list of strings"));
    item.as_array()
        .ok_or_else(wrong)?
        .iter()
        .map(|v| v.as_str().map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).ok_or_else(wrong))
        .collect()
}

/// What to do when a key appears more than once, and the sort order that decides which row stays.
fn parse_on_duplicate(
    table: &Table,
    allowed: &[&str],
    stage_id: &str,
) -> Result<(String, Vec<(String, bool)>), IrError> {
    let choice = one_of(table.get("on_duplicate"), "on_duplicate", allowed, stage_id)?
        .unwrap_or_else(|| "fail_job".to_string());
    let order_by = parse_order_by(table.get("order_by"), stage_id)?;
    match (choice == "keep_first", order_by.is_empty()) {
        (true, true) => Err(invalid(
            stage_id,
            "on_duplicate = \"keep_first\" needs 'order_by', such as order_by = [\"upd_time desc\", \"seq desc\"]",
        )),
        (false, false) => Err(invalid(stage_id, "'order_by' is only used with on_duplicate = \"keep_first\"")),
        _ => Ok((choice, order_by)),
    }
}

/// `["upd_time desc", "seq"]`; ascending unless stated.
fn parse_order_by(item: Option<&Item>, stage_id: &str) -> Result<Vec<(String, bool)>, IrError> {
    str_list(item, "order_by", stage_id)?
        .iter()
        .map(|s| {
            let words: Vec<&str> = s.split_whitespace().collect();
            let descending = match words[1..] {
                [] => false,
                [d] if d.eq_ignore_ascii_case("asc") => false,
                [d] if d.eq_ignore_ascii_case("desc") => true,
                _ => {
                    let m = format!("order_by '{s}' must be a column, optionally followed by asc or desc");
                    return Err(invalid(stage_id, &m));
                }
            };
            Ok((words[0].to_string(), descending))
        })
        .collect()
}

/// `C{region}-{yyyy}-{seq:8}`; empty for plain numbers.
fn parse_key_format(raw: &str, stage: &str) -> Result<Vec<KeyPart>, IrError> {
    let mut parts = Vec::new();
    let mut rest = raw;
    while !rest.is_empty() {
        let Some(open) = rest.find('{') else {
            parts.push(KeyPart::Text(rest.to_string()));
            break;
        };
        if open > 0 {
            parts.push(KeyPart::Text(rest[..open].to_string()));
        }
        let close = rest.find('}').filter(|c| *c > open).ok_or_else(|| invalid(stage, "'format' has a { without a }"))?;
        let name = rest[open + 1..close].trim();
        parts.push(match name.split_once(':') {
            Some(("seq", n)) => {
                let digits = n.trim().parse().ok().filter(|n| (1..=18).contains(n));
                KeyPart::Seq(digits.ok_or_else(|| invalid(stage, "'format': write {seq:8} with 1 to 18 digits"))?)
            }
            _ if name == "seq" => KeyPart::Seq(0),
            _ if ["yyyy", "yy", "mm", "dd"].contains(&name) => KeyPart::Date(name.to_string()),
            _ if name.is_empty() => return Err(invalid(stage, "'format' has an empty {}")),
            _ => KeyPart::Column(name.to_string()),
        });
        rest = &rest[close + 1..];
    }
    match parts.iter().filter(|p| matches!(p, KeyPart::Seq(_))).count() {
        1 => Ok(parts),
        _ if parts.is_empty() => Ok(parts),
        _ => Err(invalid(stage, "'format' needs the number exactly once, as {seq} or {seq:8}")),
    }
}

fn parse_join_keys(item: Option<&Item>, stage: &str) -> Result<Vec<JoinKey>, IrError> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"(?i)^([^\s=]+)(?:\s*=\s*([^\s=]+))?(?:\s+as\s+(text|number|date))?$").expect("valid key regex")
    });
    str_list(item, "keys", stage)?
        .iter()
        .map(|raw| {
            let c = re.captures(raw).ok_or_else(|| {
                invalid(
                    stage,
                    &format!("cannot read key '{raw}'; write \"id\", \"left_col = right_col\" or \"id as text\" (text, number, date)"),
                )
            })?;
            let left = c[1].to_string();
            Ok(JoinKey {
                right: c.get(2).map_or_else(|| left.clone(), |m| m.as_str().to_string()),
                compare_as: c.get(3).map(|m| m.as_str().to_ascii_lowercase()),
                left,
            })
        })
        .collect()
}

/// `[results]` maps each output column to `sum(col)`, `count(*)` and so on.
fn parse_aggregate_results(item: Option<&Item>, stage: &str) -> Result<Vec<AggregateResult>, IrError> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"(?i)^(sum|count|count_distinct|min|max|avg)\s*\(\s*([^\s()]+)\s*\)$").expect("valid result regex")
    });
    let tbl = item.and_then(item_as_subtable).unwrap_or_default();
    if tbl.is_empty() {
        return Err(invalid(stage, "transform.aggregate needs [results], such as total = \"sum(amount)\""));
    }
    tbl.iter()
        .map(|(name, v)| {
            let raw = v.as_str().unwrap_or_default().trim();
            let caps = re.captures(raw).filter(|c| &c[2] != "*" || c[1].eq_ignore_ascii_case("count"));
            let c = caps.ok_or_else(|| {
                invalid(
                    stage,
                    &format!("cannot read result {name} = '{raw}'; use sum, count, count_distinct, min, max or avg of one column, or count(*)"),
                )
            })?;
            Ok(AggregateResult {
                name: name.to_string(),
                function: c[1].to_ascii_lowercase(),
                column: Some(c[2].to_string()).filter(|s| s != "*"),
            })
        })
        .collect()
}

fn parse_schema_table(
    tbl: Option<&Table>,
    default_nullable: bool,
) -> Result<Vec<ColumnSpec>, IrError> {
    let Some(tbl) = tbl else {
        return Ok(Vec::new());
    };
    let mut cols = Vec::new();
    for (name, item) in tbl.iter() {
        let shorthand = item.as_str().ok_or_else(|| IrError::InvalidSchema {
            column: name.to_string(),
            message: "schema value must be a shorthand string".to_string(),
        })?;
        cols.push(parse_column_spec(name, shorthand, default_nullable)?);
    }
    Ok(cols)
}

fn parse_stm_mapping(
    md: &MarkdownTable,
    functions: &HashMap<String, FnDef>,
    default_nullable: bool,
) -> Result<Vec<MappingRow>, IrError> {
    let target_idx = md.col_index("target").ok_or_else(|| IrError::InvalidConfig {
        stage: "transform.map".to_string(),
        message: "STM mapping table missing 'target' column".to_string(),
    })?;
    let type_idx = md.col_index("type").ok_or_else(|| IrError::InvalidConfig {
        stage: "transform.map".to_string(),
        message: "STM mapping table missing 'type' column".to_string(),
    })?;
    let expr_idx = md.col_index("expr").ok_or_else(|| IrError::InvalidConfig {
        stage: "transform.map".to_string(),
        message: "STM mapping table missing 'expr' column".to_string(),
    })?;
    let note_idx = md.col_index("note");

    let mut rows = Vec::with_capacity(md.rows.len());
    for row in &md.rows {
        let target = row[target_idx].clone().unwrap_or_default();
        // The name is kept as it is written, so quotes as in SQL add nothing.
        let target = match target.strip_prefix('"').and_then(|t| t.strip_suffix('"')) {
            Some(t) if !t.is_empty() => t.replace("\"\"", "\""),
            _ => target,
        };
        let type_raw = row[type_idx].clone().unwrap_or_default();
        let spec = parse_column_spec(&target, &type_raw, default_nullable)?;
        let expr_raw = row[expr_idx].clone().unwrap_or_else(|| "NULL".to_string());
        let expr = inline_functions(&expr_raw, functions)?;
        let note = note_idx
            .and_then(|i| row[i].clone())
            .unwrap_or_default();

        rows.push(MappingRow {
            target,
            field_type: spec.field_type,
            nullable: spec.nullable,
            raw_expr: expr_raw,
            expr,
            note,
        });
    }
    Ok(rows)
}

/// SQL for one output port, built on the same classification the engine runs, so unit tests and
/// production always route a row to the same port.
fn compile_map_output_sql(classify_sql: &str, port_idx: usize, out: &MapOutput) -> String {
    let mut items: Vec<String> = out
        .mapping
        .iter()
        .map(|m| format!("CAST(({}) AS {}) AS \"{}\"", m.expr, m.field_type.to_sql_type(), m.target.replace('"', "\"\"")))
        .collect();
    if matches!(out.unmapped, UnmappedPolicy::Passthrough) {
        items.push("* EXCEPT (_port_id)".to_string());
    }
    format!(
        "SELECT {} FROM ({classify_sql}) AS _routed WHERE _port_id = {port_idx}",
        items.join(", ")
    )
}

/// Parse a non-negative decimal (plain or scientific) into exact `(mantissa, scale)` where the
/// value is `mantissa * 10^(-scale)`, without going through floating-point.
pub fn parse_nonneg_decimal(raw: &str) -> Result<(i128, u32), String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("must not be empty".to_string());
    }
    if s.starts_with('-') {
        return Err("must not be negative".to_string());
    }
    let (mant, exp) = match s.find(['e', 'E']) {
        Some(pos) => {
            let e: i32 = s[pos + 1..].parse().map_err(|_| "invalid exponent".to_string())?;
            (&s[..pos], e)
        }
        None => (s, 0),
    };
    let (int_part, frac_part) = match mant.split_once('.') {
        Some((i, f)) => {
            if f.is_empty() {
                return Err("missing digits after decimal point".to_string());
            }
            (i, f)
        }
        None => (mant, ""),
    };
    if int_part.is_empty()
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err("expected a non-negative decimal such as 0.01".to_string());
    }
    let mut digits = format!("{int_part}{frac_part}");
    let mut raw_scale: i64 = (frac_part.len() as i64) - (exp as i64);
    let trimmed = digits.trim_start_matches('0');
    if trimmed.is_empty() {
        return Ok((0, 0));
    }
    digits = trimmed.to_string();
    if raw_scale < 0 {
        let pad = (-raw_scale) as usize;
        if digits.len().saturating_add(pad) > 39 {
            return Err("number is too large".to_string());
        }
        digits.push_str(&"0".repeat(pad));
        raw_scale = 0;
    } else {
        while raw_scale > 0 && digits.ends_with('0') {
            digits.pop();
            raw_scale -= 1;
        }
        if raw_scale > 38 {
            return Err("too many decimal places (maximum 38)".to_string());
        }
    }
    let mantissa: i128 = digits.parse().map_err(|_| "number is too large".to_string())?;
    Ok((mantissa, raw_scale as u32))
}

pub fn parse_nonneg_f64(raw: &str) -> Result<f64, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("must not be empty".to_string());
    }
    if s.starts_with('-') {
        return Err("must not be negative".to_string());
    }
    let v: f64 = s
        .parse()
        .map_err(|_| "expected a non-negative number such as 0.000000001".to_string())?;
    if !v.is_finite() || v < 0.0 {
        return Err("expected a non-negative finite number".to_string());
    }
    Ok(v)
}

fn parse_tests(doc: &PipeDocument) -> Result<Vec<TestSpec>, IrError> {
    let mut tests = Vec::new();
    for block in doc.blocks_of_kind(BlockKind::Test) {
        let toml = &expand_inline_tables(&block.doc);
        let id = req_str(toml, "id", "test")?;
        check_test(toml, &id)?;
        let test_type = toml.get("type").and_then(|v| v.as_str());
        if test_type == Some("contract") {
            let assertion = req_str(toml, "assert", &id)?;
            let tolerance = toml.get("tolerance").map(item_to_plain_string);
            if let Some(t) = &tolerance {
                parse_nonneg_decimal(t)
                    .map_err(|m| invalid(&id, &format!("invalid tolerance '{t}': {m}")))?;
            }
            let on_fail = toml
                .get("on_fail")
                .and_then(|v| v.as_str())
                .unwrap_or("fail_job")
                .to_string();
            tests.push(TestSpec::ContractTest {
                id,
                assertion,
                tolerance,
                on_fail,
            });
            continue;
        }

        let target = if test_type == Some("flow") {
            None
        } else {
            let target = req_str(toml, "target", &id)?;
            if let Some(fn_name) = target.strip_prefix("fn:") {
                let cases = if let Some(anchored) = doc.find_table(TableAnchorKind::Cases, &id) {
                    anchored.table.clone()
                } else if let Some(tbl_str) = toml
                    .get("cases")
                    .and_then(|v| v.as_table())
                    .and_then(|t| t.get("table"))
                    .and_then(|v| v.as_str())
                {
                    parse_markdown_table(tbl_str)?
                } else {
                    return Err(IrError::InvalidConfig {
                        stage: id.clone(),
                        message: format!(
                            "fn test requires heading '#### Cases: `{id}`' or inline [cases].table"
                        ),
                    });
                };
                tests.push(TestSpec::FnTest {
                    id,
                    fn_name: fn_name.to_string(),
                    cases,
                });
                continue;
            }
            Some(target)
        };

        let match_mode = match toml
            .get("match_mode")
            .and_then(|v| v.as_str())
            .unwrap_or("exact")
        {
            "exact" => MatchMode::Exact,
            "subset" => MatchMode::Subset,
            other => {
                return Err(IrError::InvalidConfig {
                    stage: id,
                    message: format!("invalid match_mode '{other}'"),
                });
            }
        };

        let tolerance = toml.get("tolerance").map(item_to_plain_string);
        if let Some(t) = &tolerance {
            parse_nonneg_decimal(t)
                .map_err(|m| invalid(&id, &format!("invalid tolerance '{t}': {m}")))?;
        }
        let relative_tolerance = toml.get("relative_tolerance").map(item_to_plain_string);
        if let Some(t) = &relative_tolerance {
            parse_nonneg_f64(t)
                .map_err(|m| invalid(&id, &format!("invalid relative_tolerance '{t}': {m}")))?;
        }

        let mut params = HashMap::new();
        if let Some(p_tbl) = toml.get("params").and_then(|v| v.as_table()) {
            for (k, v) in p_tbl.iter() {
                params.insert(k.to_string(), item_to_plain_string(v));
            }
        }

        let mut inputs = HashMap::new();
        if let Some(i_tbl) = toml.get("inputs").and_then(|v| v.as_table()) {
            for (name, v) in i_tbl.iter() {
                let raw = v.as_str().ok_or_else(|| IrError::InvalidConfig {
                    stage: id.clone(),
                    message: format!("test input '{name}' must be a markdown table string"),
                })?;
                inputs.insert(name.to_string(), parse_markdown_table(raw)?);
            }
        }
        let prefix = format!("{id}.");
        for (alias, anchored) in doc.tables_with_prefix(TableAnchorKind::Input, &prefix) {
            inputs.insert(alias.to_string(), anchored.table.clone());
        }

        let mut expect = HashMap::new();
        if let Some(e_tbl) = toml.get("expect").and_then(|v| v.as_table()) {
            for (port, v) in e_tbl.iter() {
                let raw = v.as_str().ok_or_else(|| IrError::InvalidConfig {
                    stage: id.clone(),
                    message: format!("test expect '{port}' must be a markdown table string"),
                })?;
                expect.insert(port.to_string(), parse_markdown_table(raw)?);
            }
        }
        for (port, anchored) in doc.tables_with_prefix(TableAnchorKind::Expect, &prefix) {
            expect.insert(port.to_string(), anchored.table.clone());
        }

        match target {
            None => tests.push(TestSpec::FlowTest {
                id,
                read_files: toml
                    .get("read_files")
                    .and_then(|v| v.as_array())
                    .map(|a| a.iter().filter_map(|v| v.as_str()).map(String::from).collect())
                    .unwrap_or_default(),
                match_mode,
                tolerance,
                relative_tolerance,
                params,
                inputs,
                expect,
            }),
            Some(target) => tests.push(TestSpec::StageTest {
                id,
                target,
                match_mode,
                file: toml.get("file").map(item_to_plain_string),
                tolerance,
                relative_tolerance,
                params,
                inputs,
                expect,
            }),
        }
    }
    Ok(tests)
}

fn check_stage_tests(ir: &PipelineIR) -> Result<(), IrError> {
    for test in &ir.tests {
        let TestSpec::StageTest { id, target, tolerance, relative_tolerance, .. } = test else {
            continue;
        };
        if (tolerance.is_some() || relative_tolerance.is_some())
            && matches!(ir.stages.get(target).map(|s| &s.kind), Some(StageKind::SourceFormat { .. }))
        {
            return Err(invalid(
                id,
                "'tolerance' and 'relative_tolerance' are not supported for source.file with format_file",
            ));
        }
    }
    Ok(())
}

impl PipelineIR {
    /// Load the format files whose names have parameters in them. A parameter without a value
    /// leaves the format as it is.
    pub fn with_formats(&self, params: &HashMap<String, String>) -> Result<Cow<'_, Self>, IrError> {
        let mut out = Cow::Borrowed(self);
        for (id, s) in by_name(&self.stages) {
            let Some((path, _)) = s.kind.format_files() else { continue };
            let filled = params.iter().fold(path.to_string(), |p, (name, v)| p.replace(&format!("${{param.{name}}}"), v));
            if filled == path || filled.contains("${") {
                continue;
            }
            let mut loaded = FormatFiles::load(&filled, &self.defaults, id)?;
            if let StageKind::SourceFormat { rows: Some(r), .. } = &s.kind {
                loaded = loaded.with_rows(r, id)?;
            }
            match out.to_mut().stages.get_mut(id).map(|s| &mut s.kind) {
                Some(
                    StageKind::SourceFormat { format, .. }
                    | StageKind::SinkFixed { fixed: FixedOutput { layout: FixedTarget::Format { format, .. }, .. }, .. },
                ) => *format = Arc::new(loaded),
                _ => {}
            }
        }
        for (id, s) in by_name(&self.stages).filter(|(_, s)| s.rules.is_none()) {
            // Rules for a table whose name has a parameter in it, by the name that comes out.
            let StageKind::SourceDb { connection, table: Some(t), .. } = &s.kind else { continue };
            let filled = with_params(t, params);
            if filled == *t || filled.contains("${") {
                continue;
            }
            if let Some(r) = rules_for(&Asset::table(connection, &filled), &self.defaults).map_err(|m| invalid(id, &m))? {
                if let Some(s) = out.to_mut().stages.get_mut(id) {
                    s.rules = Some(Arc::new(r));
                }
            }
        }
        if let Cow::Owned(ir) = &out {
            check_ports(&ir.stages)?;
            check_rules(ir)?;
        }
        Ok(out)
    }

    /// Check again what depends on the columns, after more of them became known.
    pub fn check_columns(&self) -> Result<(), IrError> {
        check_fsm_columns(self)?;
        check_contracts(self)
    }

    /// The node, or node and port, that a name in the pipeline's file stands for.
    pub fn actual_ref<'a>(&'a self, reference: &'a str) -> &'a str {
        self.aliases.get(reference).map_or(reference, String::as_str)
    }

    /// The names of the outputs that can be looked at in place of the node `reference`; empty when it
    /// has one without a name.
    pub fn named_outputs(&self, reference: &str) -> Vec<String> {
        let base = stage_root(reference);
        let of_subflow = format!("{base}.");
        let given: Vec<String> = self.aliases.keys().filter(|k| k.starts_with(&of_subflow)).cloned().collect();
        if !given.is_empty() {
            return given;
        }
        let ports: Vec<&str> = match self.stages.get(base).map(|s| &s.kind) {
            Some(StageKind::TransformMap { outputs, .. }) => outputs.iter().map(|o| o.port.as_str()).collect(),
            Some(StageKind::TransformWaterfall { .. }) => vec!["allocations", "demand_residuals", "supply_residuals"],
            Some(StageKind::SourceFixed { records, .. }) => records.iter().filter(|r| r.layout.is_some()).map(|r| r.name.as_str()).collect(),
            Some(StageKind::SourceFormat { format, .. }) if format.has_kinds() => format.outputs.iter().map(|o| o.name.as_str()).collect(),
            _ => Vec::new(),
        };
        ports.iter().map(|p| format!("{base}.{p}")).collect()
    }

    /// Whether any node reads the rows that `stage` rejects.
    pub fn rejects_are_read(&self, stage: &str) -> bool {
        let (port, table) = (format!("{stage}.reject"), format!("{stage}_reject"));
        self.stages.values().any(|s| {
            s.kind.inputs().iter().any(|(_, i)| *i == port)
                || matches!(&s.kind, StageKind::TransformSql { sql, .. } if sql.contains(&table))
        })
    }
}

fn topo_sort(stages: &HashMap<String, StageNode>) -> Result<Vec<String>, IrError> {
    let mut in_deg: HashMap<String, usize> = stages.keys().map(|k| (k.clone(), 0)).collect();
    let mut dependents: HashMap<String, Vec<String>> = HashMap::new();

    for (id, node) in stages {
        for dep in &node.dependencies {
            if !stages.contains_key(dep) {
                return Err(IrError::UnknownStageDependency {
                    stage: id.clone(),
                    dependency: dep.clone(),
                });
            }
            *in_deg.get_mut(id).unwrap() += 1;
            dependents.entry(dep.clone()).or_default().push(id.clone());
        }
    }

    let mut ready: Vec<String> = in_deg
        .iter()
        .filter(|(_, &deg)| deg == 0)
        .map(|(k, _)| k.clone())
        .collect();
    ready.sort();
    let mut queue: VecDeque<String> = ready.into();

    let mut order = Vec::with_capacity(stages.len());
    while let Some(id) = queue.pop_front() {
        order.push(id.clone());
        if let Some(nexts) = dependents.get(&id) {
            let mut newly_ready = Vec::new();
            for n in nexts {
                let d = in_deg.get_mut(n).unwrap();
                *d -= 1;
                if *d == 0 {
                    newly_ready.push(n.clone());
                }
            }
            newly_ready.sort();
            queue.extend(newly_ready);
        }
    }

    if order.len() != stages.len() {
        let mut remaining: Vec<String> = in_deg
            .into_iter()
            .filter(|(_, deg)| *deg > 0)
            .map(|(k, _)| k)
            .collect();
        remaining.sort();
        return Err(IrError::CycleDetected { stages: remaining });
    }

    Ok(order)
}

/// Convert `stage.port` references into valid SQL table identifiers (`stage_port`).
pub fn normalize_table_ref(reference: &str) -> String {
    reference.replace('.', "_")
}

fn stage_root(reference: &str) -> &str {
    reference.split('.').next().unwrap_or(reference)
}

fn req_str(doc: &toml_edit::DocumentMut, key: &str, ctx: &str) -> Result<String, IrError> {
    doc.get(key)
        .and_then(|v| v.as_str())
        .map(String::from)
        .ok_or_else(|| IrError::InvalidConfig {
            stage: ctx.to_string(),
            message: format!("missing required string key '{key}'"),
        })
}

/// An optional setting with a fixed set of values. A typo must not silently select the default.
pub(crate) fn one_of(
    item: Option<&Item>,
    key: &str,
    allowed: &[&str],
    ctx: &str,
) -> Result<Option<String>, IrError> {
    let Some(item) = item else { return Ok(None) };
    let value = item.as_str().map(|s| s.trim().to_ascii_lowercase());
    match value {
        Some(v) if allowed.contains(&v.as_str()) => Ok(Some(v)),
        _ => Err(IrError::InvalidConfig {
            stage: ctx.to_string(),
            message: format!("{key} = {} is not one of: {}", item.to_string().trim(), allowed.join(", ")),
        }),
    }
}

fn item_to_plain_string(item: &Item) -> String {
    if let Some(s) = item.as_str() {
        s.to_string()
    } else if let Some(i) = item.as_integer() {
        i.to_string()
    } else if let Some(b) = item.as_bool() {
        b.to_string()
    } else {
        item.to_string().trim().to_string()
    }
}

/// The layer of each variable: behind those of the variables before it that it names. A name counts
/// wherever it stands, also in a text; one layer more does no harm.
fn layers(stage_vars: &[(String, String)]) -> Vec<usize> {
    let name = |n: &str| n.trim_matches('"').to_lowercase();
    let mut known: HashMap<String, usize> = HashMap::new();
    let mut out = Vec::with_capacity(stage_vars.len());
    for (var, expr) in stage_vars {
        let expr = expr.to_lowercase();
        let words = expr.split(|c: char| !c.is_alphanumeric() && c != '_' && c != '$');
        let layer = words.filter_map(|w| known.get(w)).map(|l| l + 1).max().unwrap_or(0);
        // A name that is not one word is not found above, so everything behind it waits for it.
        let plain = name(var).chars().all(|c| c.is_alphanumeric() || c == '_' || c == '$');
        let layer = if plain { layer } else { out.iter().max().map_or(0, |l| l + 1) };
        known.insert(name(var), layer);
        out.push(layer);
    }
    out
}

fn build_classify_sql(
    input_ref: &str,
    stage_vars: &[(String, String)],
    outputs: &[MapOutput],
) -> String {
    let mut sql = String::new();
    let from_table = if stage_vars.is_empty() {
        input_ref.to_string()
    } else {
        sql.push_str("WITH ");
        let mut prev = input_ref.to_string();
        let layers = layers(stage_vars);
        // Variables that do not use each other share a layer: planning many layers takes long.
        for i in 0..=layers.iter().copied().max().unwrap_or(0) {
            let cte_name = format!("_sv_{i}");
            if i > 0 {
                sql.push_str(", ");
            }
            let own = stage_vars.iter().zip(&layers).filter(|(_, l)| **l == i);
            let own: Vec<String> = own.map(|((name, expr), _)| format!("({expr}) AS {name}")).collect();
            sql.push_str(&format!("{cte_name} AS (SELECT *, {} FROM {prev})", own.join(", ")));
            prev = cte_name;
        }
        if !layers.is_sorted() {
            // The columns keep the order in which the variables are written.
            let names: Vec<&str> = stage_vars.iter().map(|(n, _)| n.as_str()).collect();
            let names = names.join(", ");
            sql.push_str(&format!(", _sv AS (SELECT * EXCEPT ({names}), {names} FROM {prev})"));
            prev = "_sv".to_string();
        }
        sql.push(' ');
        prev
    };

    let mut branches = Vec::new();
    let mut otherwise_idx: Option<usize> = None;
    for (idx, out) in outputs.iter().enumerate() {
        if out.otherwise {
            otherwise_idx = Some(idx);
        } else if let Some(w) = &out.when {
            branches.push(format!("WHEN COALESCE(({w}), false) THEN CAST({idx} AS BIGINT)"));
        } else {
            branches.push(format!("WHEN true THEN CAST({idx} AS BIGINT)"));
        }
    }
    let fallback = otherwise_idx.map(|i| i as i64).unwrap_or(255);
    let port_expr = if branches.is_empty() {
        format!("CAST({fallback} AS BIGINT)")
    } else {
        format!("CASE {} ELSE CAST({fallback} AS BIGINT) END", branches.join(" "))
    };

    sql.push_str(&format!("SELECT *, ({port_expr}) AS _port_id FROM {from_table}"));
    sql
}

fn extract_join_keys_for_alias(sql: &str, alias: &str) -> Vec<String> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\s*=\s*([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)")
            .expect("valid join eq regex")
    });
    let mut keys = Vec::new();
    for caps in re.captures_iter(sql) {
        if &caps[1] == alias && !keys.contains(&caps[2].to_string()) {
            keys.push(caps[2].to_string());
        } else if &caps[3] == alias && !keys.contains(&caps[4].to_string()) {
            keys.push(caps[4].to_string());
        }
    }
    keys
}

fn parse_str_array(item: Option<&Item>) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(arr) = item.and_then(|v| v.as_array()) {
        for v in arr.iter() {
            if let Some(s) = v.as_str() {
                out.push(s.to_string());
            }
        }
    }
    out
}

fn item_as_subtable(item: &Item) -> Option<Table> {
    item.as_table()
        .cloned()
        .or_else(|| item.as_inline_table().map(|t| t.clone().into_table()))
}

fn parse_preflight(item: Option<&Item>) -> Option<PreflightConfig> {
    let tbl = item_as_subtable(item?)?;
    let require_done_file = tbl
        .get("require_done_file")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let min_rows = tbl
        .get("min_rows")
        .and_then(|v| v.as_integer())
        .and_then(|n| if n >= 0 { Some(n as u64) } else { None });
    let header_trailer = tbl
        .get("header_trailer")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    Some(PreflightConfig {
        require_done_file,
        min_rows,
        header_trailer,
    })
}

fn parse_circuit_breaker(item: Option<&Item>) -> Option<CircuitBreakerConfig> {
    let tbl = item_as_subtable(item?)?;
    let parse_f64 = |v: &Item| -> Option<f64> {
        v.as_float()
            .or_else(|| v.as_integer().map(|i| i as f64))
            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
    };
    let max_reject_rate = tbl.get("max_reject_rate").and_then(parse_f64);
    let max_row_drop_pct = tbl.get("max_row_drop_pct").and_then(parse_f64);
    Some(CircuitBreakerConfig {
        max_reject_rate,
        max_row_drop_pct,
    })
}

fn parse_fsm_transitions(
    stage_id: &str,
    md: &MarkdownTable,
) -> Result<Vec<FsmTransitionIr>, IrError> {
    let st_idx = md.col_index("state").ok_or_else(|| IrError::InvalidConfig {
        stage: stage_id.to_string(),
        message: "FSM Transitions table missing 'state' column".to_string(),
    })?;
    let when_idx = md.col_index("when").ok_or_else(|| IrError::InvalidConfig {
        stage: stage_id.to_string(),
        message: "FSM Transitions table missing 'when' column".to_string(),
    })?;
    let target_idx = md.col_index("target");
    let legacy_next_idx = md.col_index("next_state");
    let legacy_pool_idx = md.col_index("pool");
    if target_idx.is_none() && legacy_next_idx.is_none() {
        return Err(IrError::InvalidConfig {
            stage: stage_id.to_string(),
            message: "FSM Transitions table missing 'target' column".to_string(),
        });
    }
    let delta_idx = md.col_index("score_delta").or_else(|| md.col_index("delta"));
    let reason_idx = md.col_index("reason");

    let mut out = Vec::with_capacity(md.rows.len());
    for (r, row) in md.rows.iter().enumerate() {
        let state = row[st_idx].clone().unwrap_or_default().trim().to_string();
        let when = row[when_idx]
            .clone()
            .unwrap_or_else(|| "OTHERWISE".to_string())
            .trim()
            .to_string();
        let target = if let Some(ti) = target_idx {
            row.get(ti)
                .and_then(|v| v.clone())
                .unwrap_or_default()
                .trim()
                .to_string()
        } else {
            let ns = legacy_next_idx
                .and_then(|i| row.get(i))
                .and_then(|v| v.clone())
                .unwrap_or_default()
                .trim()
                .to_string();
            let p = legacy_pool_idx
                .and_then(|i| row.get(i))
                .and_then(|v| v.clone())
                .unwrap_or_default()
                .trim()
                .to_string();
            if ns.eq_ignore_ascii_case("END") && !p.is_empty() {
                p
            } else {
                ns
            }
        };
        if state.is_empty() || target.is_empty() {
            return Err(IrError::InvalidConfig {
                stage: stage_id.to_string(),
                message: format!("FSM row {} has empty state or target", r + 1),
            });
        }
        let delta_raw = delta_idx
            .and_then(|i| row.get(i))
            .and_then(|v| v.clone())
            .unwrap_or_else(|| "0".to_string());
        let score_delta: i64 = if delta_raw.trim().is_empty() {
            0
        } else {
            delta_raw
                .trim()
                .replace('+', "")
                .parse::<i64>()
                .map_err(|_| IrError::InvalidConfig {
                    stage: stage_id.to_string(),
                    message: format!("FSM row {} invalid score_delta '{delta_raw}'", r + 1),
                })?
        };
        let reason = reason_idx
            .and_then(|i| row.get(i))
            .and_then(|v| v.clone())
            .unwrap_or_default()
            .trim()
            .to_string();
        out.push(FsmTransitionIr {
            state,
            when,
            target,
            score_delta,
            reason,
        });
    }
    if out.is_empty() {
        return Err(IrError::InvalidConfig {
            stage: stage_id.to_string(),
            message: "FSM Transitions table cannot be empty".to_string(),
        });
    }
    Ok(out)
}

fn validate_fsm_graph(
    stage_id: &str,
    initial_state: &str,
    pools: &[String],
    transitions: &[FsmTransitionIr],
) -> Result<(), IrError> {
    let mut adj: HashMap<&str, Vec<&str>> = HashMap::new();
    for tr in transitions {
        adj.entry(tr.state.as_str())
            .or_default()
            .push(tr.target.as_str());
    }
    let pool_set: HashSet<&str> = pools.iter().map(|s| s.as_str()).collect();

    if !adj.contains_key(initial_state) {
        return Err(IrError::InvalidConfig {
            stage: stage_id.to_string(),
            message: format!("FSM initial_state '{initial_state}' has no outgoing transitions"),
        });
    }

    for &p in &pool_set {
        if adj.contains_key(p) {
            return Err(IrError::InvalidConfig {
                stage: stage_id.to_string(),
                message: format!("FSM terminal pool '{p}' cannot have outgoing transitions"),
            });
        }
    }

    let is_terminal = |target: &str| -> bool {
        if !pool_set.is_empty() {
            pool_set.contains(target)
        } else {
            !adj.contains_key(target)
                && (target.eq_ignore_ascii_case("END")
                    || target.to_ascii_uppercase().starts_with("POOL_"))
        }
    };

    for tr in transitions {
        if !is_terminal(&tr.target) && !adj.contains_key(tr.target.as_str()) {
            return Err(IrError::InvalidConfig {
                stage: stage_id.to_string(),
                message: format!(
                    "FSM transition '{}' -> '{}' targets unknown state '{}' (declare it in 'pools = [...]' or add outgoing rules)",
                    tr.state, tr.when, tr.target
                ),
            });
        }
        crate::fsm::parse_pred(&tr.when).map_err(|reason| IrError::InvalidConfig {
            stage: stage_id.to_string(),
            message: crate::fsm::format_when_error(&tr.state, &tr.when, &reason),
        })?;
    }

    // 3-color DFS cycle detection (0=unvisited, 1=visiting, 2=done).
    let mut color: HashMap<&str, u8> = HashMap::new();
    fn dfs<'a, F>(
        node: &'a str,
        adj: &HashMap<&'a str, Vec<&'a str>>,
        is_terminal: &F,
        color: &mut HashMap<&'a str, u8>,
    ) -> Option<Vec<String>>
    where
        F: Fn(&str) -> bool,
    {
        color.insert(node, 1);
        if let Some(nexts) = adj.get(node) {
            for &nxt in nexts {
                if is_terminal(nxt) {
                    continue;
                }
                match color.get(nxt).copied().unwrap_or(0) {
                    1 => return Some(vec![node.to_string(), nxt.to_string()]),
                    0 => {
                        if let Some(mut c) = dfs(nxt, adj, is_terminal, color) {
                            c.insert(0, node.to_string());
                            return Some(c);
                        }
                    }
                    _ => {}
                }
            }
        }
        color.insert(node, 2);
        None
    }

    let mut nodes: Vec<&str> = adj.keys().copied().collect();
    nodes.sort();
    for n in nodes {
        if color.get(n).copied().unwrap_or(0) == 0 {
            if let Some(cycle) = dfs(n, &adj, &is_terminal, &mut color) {
                return Err(IrError::InvalidConfig {
                    stage: stage_id.to_string(),
                    message: format!("FSM state cycle detected: {}", cycle.join(" -> ")),
                });
            }
        }
    }

    Ok(())
}

/// Check FSM transition predicates against upstream columns when the input schema is known at compile time.
fn check_fsm_columns(ir: &PipelineIR) -> Result<(), IrError> {
    if !ir.stages.values().any(|s| matches!(s.kind, StageKind::TransformFsm { .. })) {
        return Ok(());
    }
    let known = known_stage_columns(ir);
    for id in &ir.topo_order {
        let Some(node) = ir.stages.get(id) else {
            continue;
        };
        let StageKind::TransformFsm { input, transitions, .. } = &node.kind else {
            continue;
        };
        let Some(cols) = known.get(input.as_str()) else {
            continue;
        };
        for tr in transitions {
            let Ok(pred) = crate::fsm::parse_pred(&tr.when) else {
                continue;
            };
            let mut refs = Vec::new();
            pred.referenced_columns(&mut refs);
            for col in refs {
                if !cols.contains(col) {
                    let mut names: Vec<&str> = cols.iter().map(String::as_str).collect();
                    names.sort();
                    let hint = match names.iter().find(|n| n.eq_ignore_ascii_case(col)) {
                        Some(close) => format!("did you mean '{close}'?"),
                        None => format!("it has: {}", names.join(", ")),
                    };
                    return Err(invalid(
                        id,
                        &format!(
                            "FSM state '{}' invalid when '{}': input '{}' has no column '{col}'; {hint}",
                            tr.state, tr.when, input
                        ),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Contracts must be readable, and name nodes and columns that exist, before a run starts; so must
/// the columns in trailers.
fn check_contracts(ir: &PipelineIR) -> Result<(), IrError> {
    let mut known = None;
    if ir.stages.values().any(|s| matches!(s.kind, StageKind::TransformSql { .. } | StageKind::TransformMap { .. })) {
        let lineage = crate::lineage::lineage(ir);
        for (id, node) in by_name(&ir.stages) {
            match &node.kind {
                StageKind::TransformSql { inputs, compiled_sql, .. } => {
                    if let Some((column, has)) = lineage.unknown_in_sql(inputs, compiled_sql).into_iter().next() {
                        return Err(invalid(id, &format!("the SQL uses the column '{column}', which its tables do not have; they have: {}", has.join(", "))));
                    }
                }
                // A mapping, a condition, a variable or a function of the pipeline that names a column
                // the input does not have would only fail when rows arrive.
                StageKind::TransformMap { input, outputs, .. } => {
                    let inputs = HashMap::from([(normalize_table_ref(input), input.clone())]);
                    for o in outputs {
                        // The variables are columns that the node makes itself.
                        let found = lineage.unknown_in_sql(&inputs, &o.compiled_sql).into_iter().find(|(c, _)| c != "_port_id");
                        if let Some((column, has)) = found {
                            let has: Vec<&str> = has.iter().map(String::as_str).filter(|c| *c != "_port_id").collect();
                            let m = format!("output '{}' uses the column '{column}', which '{input}' does not have; it has: {}", o.port, has.join(", "));
                            return Err(invalid(id, &m));
                        }
                    }
                }
                _ => {}
            }
        }
    }
    for (id, node) in by_name(&ir.stages) {
        let Some(input) = node.kind.sink_input() else { continue };
        for col in node.frame.sums() {
            let Some(cols) = known.get_or_insert_with(|| known_stage_columns(ir)).get(input) else { break };
            if !cols.iter().any(|c| c.eq_ignore_ascii_case(col)) {
                let mut names: Vec<&str> = cols.iter().map(String::as_str).collect();
                names.sort();
                return Err(invalid(id, &format!("trailer: '{input}' has no column '{col}'; it has: {}", names.join(", "))));
            }
        }
    }
    for (id, node) in by_name(&ir.stages) {
        let (input, keys) = match &node.kind {
            StageKind::SinkCall { input, keys, .. } => (input, keys.as_slice()),
            StageKind::SourceTree { input: Some(input), .. } => (input, &[][..]),
            _ => continue,
        };
        let Some(cols) = known.get_or_insert_with(|| known_stage_columns(ir)).get(input) else { continue };
        for col in keys.iter().cloned().chain(row_columns(node)) {
            if !cols.contains(&col) {
                let mut names: Vec<&str> = cols.iter().map(String::as_str).collect();
                names.sort();
                return Err(invalid(id, &format!("'{input}' has no column '{col}'; it has: {}", names.join(", "))));
            }
        }
    }
    for test in &ir.tests {
        let TestSpec::ContractTest { id, assertion, .. } = test else { continue };
        let contract = crate::contract::parse_contract(assertion).map_err(|e| invalid(id, &format!("contract: {e}")))?;
        for t in contract.terms() {
            let root = t.stage.split('.').next().unwrap_or(&t.stage);
            let Some(node) = ir.stages.get(root) else {
                return Err(invalid(id, &format!("contract refers to unknown stage '{}'", t.stage)));
            };
            let crate::contract::ContractMetric::Sum { group_by, amount } = &t.metric else { continue };
            // A sink has the columns that it reads.
            let from = match &node.kind {
                StageKind::SinkCsv { input, .. }
                | StageKind::SinkFixed { input, .. }
                | StageKind::SinkTree { input, .. }
                | StageKind::SinkCall { input, .. }
                | StageKind::SinkParquet { input, .. }
                | StageKind::SinkExcel { input, .. } => input,
                _ => &t.stage,
            };
            let Some(cols) = known.get_or_insert_with(|| known_stage_columns(ir)).get(from.as_str()) else { continue };
            for col in group_by.iter().chain([amount]) {
                if !cols.iter().any(|c| c.eq_ignore_ascii_case(col)) {
                    let mut names: Vec<&str> = cols.iter().map(String::as_str).collect();
                    names.sort();
                    return Err(invalid(
                        id,
                        &format!("contract: '{}' has no column '{col}'; it has: {}", t.stage, names.join(", ")),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Exact output column sets for stages whose schema is fully determined at compile time.
/// Stages with columns that only a run can tell, such as a source without `[schema]`, are omitted, so
/// that compile-time checks never raise false positives.
pub(crate) fn known_stage_columns(ir: &PipelineIR) -> HashMap<String, HashSet<String>> {
    crate::lineage::lineage(ir).known_columns()
}

fn dedup(items: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for x in items {
        if seen.insert(x.clone()) {
            out.push(x);
        }
    }
    out
}
