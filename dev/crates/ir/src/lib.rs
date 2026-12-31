pub mod calendar;
pub mod compiler;
pub mod contract;
pub mod dataset;
pub mod dates;
pub mod defaults;
pub mod dictionary;
pub mod excel;
pub mod fixed;
pub mod format;
pub mod fsm;
pub mod output;
pub mod fn_inline;
pub mod frame;
pub mod housekeeping;
pub mod kafka;
pub mod lineage;
pub mod lint;
pub mod params;
pub mod patterns;
pub mod per_row;
pub mod pii;
pub mod pieces;
pub mod remote;
pub mod rules;
pub mod schema;
pub mod schema_file;
mod settings;
mod floats;
pub mod sql_columns;
pub mod sql_names;
pub mod subflow;
pub mod tree;
pub mod unfinished;

pub use compiler::{
    CHANGE_COLUMNS,
    KeyPart,
    compile_outline, compile_pipeline, compile_ready_nodes, normalize_table_ref, parse_nonneg_decimal, parse_nonneg_f64, runs_after_writing, AggregateResult,
    CircuitBreakerConfig, FlowInput, InputCheck, FsmTransitionIr, JoinContractIr, JoinKey, JoinStep, LookupRangeIr, LookupStep, MapOutput, MappingRow, MatchMode, PipelineIR, PreflightConfig, StageKind, StageNode, TestSpec,
    UnmappedPolicy, WaterfallPassIr,
};
pub use dataset::{dataset_nodes, DatasetNode, DatasetNodes, DatasetSettings, DatasetUse};
pub use defaults::{canonical, project_of, ProjectDefaults, RELEASES};
pub use fn_inline::{inline_functions, FnDef};
pub use lint::{lint_pipeline, LintDiagnostic, LintSeverity};
pub use kafka::{load_kafka_servers, KafkaAuth, KafkaServer, SchemaRegistry};
pub use params::{
    checked_value, state_dir, DbKind,
    date_text, expand_text, expand_uri_template, fill_params, load_connections, load_param_set, param_set_values, param_text, resolve_params, Connection, ParamDef, ParamFrom, ParamSource, ParamValue,
    ResolvedParams,
};
pub use per_row::{row_columns, row_pieces, RowPiece};
pub use pii::{analyze_pii_lineage, PiiLineageReport, RIGHT_SUFFIX};
pub use remote::{load_file_servers, FileCommand, FileServer, FileServerKind, HttpAuth, Pages, RemoteFile, Sent, SOAP_11, SOAP_12};
pub use sql_names::fill_names;
pub use subflow::SubflowCall;
pub use schema::{parse_column_spec, parse_double, ColumnSpec, FieldType};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum IrError {
    /// Marked by a person or by the program that wrote the file.
    #[error("unfinished, so it cannot run yet. Still to be done:\n{}\nWhen a line is done, delete its setting 'unfinished'", list.join("\n"))]
    Unfinished { list: Vec<String> },

    #[error(transparent)]
    PipeMd(#[from] pipemd::PipeMdError),

    #[error("I/O error reading '{path}': {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("config parse error in '{path}': {message}")]
    ConfigParse { path: String, message: String },

    #[error("forbidden floating-point type '{raw}'; use decimal(p, s) for amounts and double for rates")]
    ForbiddenFloatType { raw: String },

    #[error("invalid type '{raw}'; use string, int, boolean, date, timestamp or decimal(p, s)")]
    InvalidType { raw: String },

    #[error("invalid schema for column '{column}': {message}")]
    InvalidSchema { column: String, message: String },

    #[error("parameter set '{set}' has cyclic extends involving '{env}'")]
    ParamCycle { set: String, env: String },

    #[error("parameter set '{set}' missing environment table '[{env}]'")]
    MissingParamEnv { set: String, env: String },

    #[error("missing required parameter '{name}'")]
    MissingRequiredParam { name: String },

    #[error("unknown parameter '{name}' (this pipeline has: {known})")]
    UnknownParam { name: String, known: String },

    #[error("unknown placeholder '{placeholder}'")]
    UnknownPlaceholder { placeholder: String },

    #[error("placeholder '{placeholder}': {message}")]
    InvalidPlaceholder { placeholder: String, message: String },

    #[error("missing secret '{key}' (expected env var '{env_var}')")]
    MissingSecret { key: String, env_var: String },

    #[error("path traversal detected in resolved URI '{uri}'")]
    PathTraversal { uri: String },

    #[error("inline function expansion exceeded max depth {max}")]
    FnInlineDepthExceeded { max: usize },

    #[error("function '{name}' expected {expected} arguments, got {got}")]
    FnArityMismatch {
        name: String,
        expected: usize,
        got: usize,
    },

    #[error("unclosed function call near '{snippet}'")]
    UnclosedFnCall { snippet: String },

    #[error("duplicate stage id '{id}'")]
    DuplicateStage { id: String },

    #[error("unsupported stage type '{stage_type}' in stage '{stage}'")]
    UnsupportedStageType { stage: String, stage_type: String },

    #[error("invalid config in '{stage}': {message}")]
    InvalidConfig { stage: String, message: String },

    #[error("parameter '{name}' = '{value}' must be {wanted}")]
    InvalidParam { name: String, value: String, wanted: String },

    #[error("stage '{stage}' depends on unknown stage '{dependency}'")]
    UnknownStageDependency { stage: String, dependency: String },

    #[error("cycle detected among stages: {stages:?}")]
    CycleDetected { stages: Vec<String> },
}

#[cfg(test)]
mod tests {
    use super::*;
    use pipemd::parse_pipe_md;
    use std::collections::HashMap;
    use std::path::Path;

    #[test]
    fn parses_schema_shorthand_and_bans_float() {
        let c = parse_column_spec("cust_id", "string! pii", true).unwrap();
        assert_eq!(c.field_type, FieldType::String);
        assert!(!c.nullable);
        assert!(c.pii);

        let d = parse_column_spec("amount", "decimal(18, 2)?", false).unwrap();
        assert_eq!(
            d.field_type,
            FieldType::Decimal {
                precision: 18,
                scale: 2
            }
        );
        assert!(d.nullable);
        assert!(!d.pii);

        let err = parse_column_spec("bad", "float", false).unwrap_err();
        assert!(matches!(err, IrError::ForbiddenFloatType { .. }));
    }

    #[test]
    fn inlines_custom_fn_outside_quotes() {
        let mut fns = HashMap::new();
        fns.insert(
            "add_fee".to_string(),
            FnDef {
                name: "add_fee".to_string(),
                params: vec![
                    ("amt".to_string(), FieldType::Decimal { precision: 18, scale: 2 }),
                    ("fee".to_string(), FieldType::Decimal { precision: 18, scale: 2 }),
                ],
                returns: FieldType::Decimal { precision: 18, scale: 2 },
                body: "amt + fee".to_string(),
            },
        );
        let out = inline_functions("add_fee(x, 10) + 'add_fee(a, b)'", &fns).unwrap();
        assert_eq!(out, "((x) + (10)) + 'add_fee(a, b)'");
    }

    #[test]
    fn rejects_path_traversal() {
        let mut r = ResolvedParams::default();
        r.env.insert("raw_dir".to_string(), "data/../../etc".to_string());
        let err = expand_uri_template("${env.raw_dir}/passwd", &r).unwrap_err();
        assert!(matches!(err, IrError::PathTraversal { .. }));
    }

    #[test]
    fn dates_in_a_path_are_compact_unless_a_pattern_is_written() {
        let param = |name: &str, param_type| ParamDef { name: name.into(), param_type, required: true, default: None, from: None };
        let defs = [param("biz_date", FieldType::Date), param("region", FieldType::String)];
        let with = |day: &str| {
            let given = HashMap::from([("biz_date".to_string(), day.to_string()), ("region".to_string(), "HK".to_string())]);
            resolve_params(Path::new("."), &[], &defs, "dev", &given, None)
        };
        for day in ["2026-12-21", "20261221"] {
            let r = with(day).unwrap();
            // SQL and the records keep one way to write a day.
            assert_eq!(r.params["biz_date"].value, "2026-12-21");
            let fill = |t: &str| expand_uri_template(t, &r);
            assert_eq!(fill("in/txn_${param.region}_${param.biz_date}.csv").unwrap(), "in/txn_HK_20261221.csv");
            assert_eq!(fill("${param.biz_date:yyyy-MM-dd}/${param.biz_date:yyyyMM}*.csv").unwrap(), "2026-12-21/202612*.csv");
            assert_eq!(fill("${sys.prev_biz_date}|${sys.prev_biz_date:yyMMdd}").unwrap(), "20261218|261218");
            assert!(fill("${param.region:yyyy}").unwrap_err().to_string().contains("not a date"));
            assert!(fill("${param.biz_date:YYYY}").unwrap_err().to_string().contains("use yyyy"));
            assert!(fill("${param.none:yyyy}").unwrap_err().to_string().contains("unknown placeholder"));
        }
        for bad in ["2026-1-5", "20261301", "2026122", "261221"] {
            assert!(with(bad).unwrap_err().to_string().contains("20261222"), "{bad}");
        }
    }

    #[test]
    fn runtime_empty_string_does_not_fallback_to_default() {
        let defs = vec![ParamDef {
            name: "note".to_string(),
            param_type: FieldType::String,
            required: false,
            default: Some("fallback".to_string()),
            from: None,
        }];
        let mut rt = HashMap::new();
        rt.insert("note".to_string(), "".to_string());

        let r = resolve_params(Path::new("."), &[], &defs, "dev", &rt, None).unwrap();
        assert_eq!(r.params["note"].value, "");
        assert_eq!(r.params["note"].source, ParamSource::Runtime);

        let r_omitted = resolve_params(Path::new("."), &[], &defs, "dev", &HashMap::new(), None).unwrap();
        assert_eq!(r_omitted.params["note"].value, "fallback");
        assert_eq!(r_omitted.params["note"].source, ParamSource::Default);
    }

    /// A map that names a column its input does not have is refused before any row arrives:
    /// in a mapping, a condition, a variable or a function of the pipeline. What cannot be told
    /// is let through.
    #[test]
    fn a_map_names_columns_that_its_input_has() {
        let pipe = |schema: &str, var: &str, when: &str, expr: &str, body: &str, unmapped: &str| {
            format!(
                "~~~~toml pipeline\nid = \"m\"\n\n[params]\nfloor = {{ type = \"int\", default = \"10\" }}\n~~~~\n\n\
                 ~~~~toml fn\nname = \"grade\"\nparams = [{{ name = \"score\", type = \"int64\" }}]\nreturns = \"string\"\nbody = \"{body}\"\n~~~~\n\n\
                 ~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = \"a.parquet\"\n{schema}~~~~\n\n\
                 ~~~~toml node\nid = \"calc\"\ntype = \"transform.map\"\ninput = \"src\"\n\n[stage_vars]\nsv_twice = \"{var}\"\nsv_more = \"sv_twice + 1\"\n\n\
                 [outputs.main]\nwhen = \"{when}\"\n{unmapped}\n[outputs.rest]\notherwise = true\n~~~~\n\n\
                 #### Mapping: `calc.main`\n\n| target | type | expr |\n| --- | --- | --- |\n| id | string | id |\n| g | string | {expr} |\n| more | int | sv_more |\n\n\
                 #### Mapping: `calc.rest`\n\n| target | type | expr |\n| --- | --- | --- |\n| id | string | id |\n\n\
                 ~~~~toml node\nid = \"out\"\ntype = \"sink.file\"\ninput = \"calc.main\"\nuri = \"o.csv\"\n~~~~\n"
            )
        };
        let schema = "[schema]\nid = \"string\"\nTotal_Score = \"int\"\n";
        let (var, when, expr, body) = ("total_score * 2", "total_score >= $floor AND sv_twice > 0", "grade(total_score)", "CASE WHEN score >= 700 THEN 'A' ELSE 'B' END");
        let check = |md: String| compile_pipeline(&parse_pipe_md(&md).unwrap(), &ProjectDefaults::default()).map(|_| ()).map_err(|e| e.to_string());
        for unmapped in ["", "unmapped = \"passthrough\""] {
            check(pipe(schema, var, when, expr, body, unmapped)).unwrap();
            let wrong = [
                pipe(schema, "total_scoreX * 2", when, expr, body, unmapped),
                pipe(schema, var, "total_scoreX >= $floor", expr, body, unmapped),
                pipe(schema, var, when, "grade(total_scoreX)", body, unmapped),
                pipe(schema, var, when, expr, "CASE WHEN score >= 700 AND total_scoreX > 0 THEN 'A' ELSE 'B' END", unmapped),
            ];
            for md in wrong {
                let e = check(md).unwrap_err();
                assert!(e.contains("calc") && e.contains("total_scoreX") && e.contains("Total_Score") && !e.contains("_port_id"), "{e}");
            }
            // Nobody knows the columns of a Parquet file without a schema, so nothing is said.
            check(pipe("", "total_scoreX * 2", when, expr, body, unmapped)).unwrap();
        }
    }

    /// A person who puts one mistake right must not be shown another one by chance.
    #[test]
    fn of_several_mistakes_the_same_one_is_reported_every_time() {
        let mut md = "~~~~toml pipeline\nid = \"e\"\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = \"a.csv\"\n[schema]\nk = \"string\"\n~~~~\n".to_string();
        for n in ["wrong_c", "wrong_a", "wrong_b"] {
            md += &format!("\n~~~~toml node\nid = \"{n}\"\ntype = \"transform.sql\"\nsql = \"SELECT nope_{n} FROM s\"\n[inputs]\ns = \"src\"\n~~~~\n");
        }
        md += "\n~~~~toml node\nid = \"out\"\ntype = \"sink.file\"\ninput = \"wrong_a\"\nuri = \"o.csv\"\n~~~~\n";
        let doc = parse_pipe_md(&md).unwrap();
        for _ in 0..30 {
            let e = compile_pipeline(&doc, &ProjectDefaults::default()).unwrap_err().to_string();
            assert!(e.contains("wrong_a") && e.contains("nope_wrong_a"), "{e}");
        }
    }

    #[test]
    fn an_environment_is_a_name_and_no_path() {
        for env in ["dev", "prod-hk", "uat_2", "v1.2", ""] {
            assert!(resolve_params(Path::new("."), &[], &[], env, &HashMap::new(), None).is_ok(), "{env}");
        }
        for env in ["../other", "..", "a/b", "a\\b", "/tmp/x", ".hidden", "a b"] {
            let e = resolve_params(Path::new("."), &[], &[], env, &HashMap::new(), None).unwrap_err().to_string();
            assert!(e.contains("cannot be the name of an environment"), "{env}: {e}");
        }
    }

    #[test]
    fn detects_dag_cycles() {
        let md = r#"+++
id = "cyc"
+++
~~~~toml node
id = "a"
type = "transform.sql"
sql = "SELECT * FROM x"
[inputs]
x = "b"
~~~~
~~~~toml node
id = "b"
type = "transform.sql"
sql = "SELECT * FROM y"
[inputs]
y = "a"
~~~~
"#;
        let doc = parse_pipe_md(md).unwrap();
        let err = compile_pipeline(&doc, &ProjectDefaults::default()).unwrap_err();
        assert!(matches!(err, IrError::CycleDetected { .. }));
    }

    #[test]
    fn lint_catches_float_cast_3vl_time_and_currency_sum() {
        let md = r#"~~~~toml pipeline
id = "lint_test"
deterministic = true
~~~~

~~~~toml node
id = "src"
type = "source.file"
format = "csv"
uri = "data/in.csv"
[schema]
cust_id = "string! pii"
amount = "decimal(18, 2)?"
~~~~

~~~~toml node
id = "tr"
type = "transform.sql"
sql = "SELECT cust_id, amount, SUM(CAST(amount AS DOUBLE)) AS total, CURRENT_DATE AS dt FROM src GROUP BY cust_id, amount"
[inputs]
src = "src"
~~~~

~~~~toml node
id = "mp"
type = "transform.map"
input = "tr"
[outputs.ok]
when = "amount > 0"
unmapped = "drop"
~~~~

#### Mapping: `mp.ok`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `total` | `decimal(18, 2)` | `total` | sum |

~~~~toml node
id = "snk"
type = "sink.file"
format = "parquet"
input = "mp.ok"
uri = "out/x.parquet"
~~~~
"#;
        let doc = parse_pipe_md(md).unwrap();
        let ir = compile_pipeline(&doc, &ProjectDefaults::default()).unwrap();
        let diags = lint_pipeline(&ir);
        let codes: Vec<&str> = diags.iter().map(|d| d.code.as_str()).collect();
        assert!(codes.contains(&"FS-LINT-001"), "missing 001: {diags:?}");
        assert!(codes.contains(&"FS-LINT-002"), "missing 002: {diags:?}");
        assert!(codes.contains(&"FS-LINT-003"), "missing 003: {diags:?}");
        assert!(codes.contains(&"FS-LINT-004"), "missing 004: {diags:?}");
        assert!(codes.contains(&"FS-LINT-005"), "missing 005: {diags:?}");
    }

    /// FS-LINT-004 of `data/a_<date>.csv` with these files, declared columns and one step that adds up.
    fn warns_of_currencies(headers: &[&str], columns: &str, step: &str) -> bool {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("data")).unwrap();
        for (i, h) in headers.iter().enumerate() {
            std::fs::write(dir.path().join(format!("data/a_2026122{i}.csv")), format!("{h}\n")).unwrap();
        }
        let md = format!(
            "~~~~toml pipeline\nid = \"t\"\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"data/a_${{param.biz_date}}.csv\"\n[schema]\nk = \"string!\"\n{columns}\n~~~~\n\n\
             ~~~~toml node\nid = \"cut\"\ntype = \"transform.sql\"\nsql = \"SELECT * FROM s\"\n[inputs]\ns = \"src\"\n~~~~\n\n\
             ~~~~toml node\nid = \"add\"\n{step}\n~~~~\n\n~~~~toml node\nid = \"snk\"\ntype = \"sink.file\"\ninput = \"add\"\nuri = \"b.csv\"\n~~~~\n"
        );
        let defaults = ProjectDefaults { root: dir.path().to_path_buf(), ..ProjectDefaults::default() };
        let ir = compile_pipeline(&parse_pipe_md(&md).unwrap(), &defaults).unwrap();
        lint_pipeline(&ir).iter().any(|d| d.code == "FS-LINT-004")
    }

    #[test]
    fn adding_up_amounts_warns_unless_no_currency_can_be_mixed() {
        let sql = |what: &str| format!("type = \"transform.sql\"\nsql = \"SELECT k, SUM({what}) AS total FROM s GROUP BY k\"\n[inputs]\ns = \"cut\"");
        let agg = |what: &str| format!("type = \"transform.aggregate\"\ninput = \"cut\"\ngroup_by = [\"k\"]\n[results]\ntotal = \"sum({what})\"");
        let amount = "amount = \"decimal(18, 2)!\"";
        for step in [sql("amount"), agg("amount")] {
            assert!(!warns_of_currencies(&["k,amount", "k,amount"], amount, &step), "no file has a currency: {step}");
            assert!(warns_of_currencies(&[], amount, &step), "no file to look at: {step}");
            for c in ["currency", "CCY", "txn_ccy", "cur", "\u{8ca8}\u{5e63}"] {
                assert!(warns_of_currencies(&["k,amount", &format!("k,amount,{c}")], amount, &step), "{c} only in one file: {step}");
            }
            assert!(warns_of_currencies(&["k,amount"], &format!("{amount}\ncurrency = \"string?\""), &step), "declared: {step}");
        }
        let both = "amount = \"decimal(18, 2)!\"\namount_hkd = \"decimal(18, 2)!\"\ncurrency = \"string!\"";
        let file = ["k,amount,amount_hkd,currency"];
        for (what, warns) in [("amount_hkd", false), ("amount", true)] {
            assert_eq!(warns_of_currencies(&file, both, &sql(what)), warns, "{what}");
            assert_eq!(warns_of_currencies(&file, both, &agg(what)), warns, "{what}");
        }
        assert!(warns_of_currencies(&file, both, &sql("amount_hkd + amount")));
        // A name that only looks like a currency does not keep the amounts apart.
        let other = agg("amount").replace("[\"k\"]", "[\"current_state\"]");
        assert!(warns_of_currencies(&["k,amount,currency,current_state"], &format!("{both}\ncurrent_state = \"string!\""), &other));
    }

    #[test]
    fn pii_lineage_propagates_and_clears_on_mask() {
        let md = r#"~~~~toml pipeline
id = "pii_test"
~~~~

~~~~toml node
id = "src"
type = "source.file"
format = "csv"
uri = "data/in.csv"
[schema]
cust_id = "string! pii"
amount = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "tr"
type = "transform.sql"
sql = "SELECT cust_id, amount FROM main"
[inputs]
main = "src"
~~~~

~~~~toml node
id = "mp"
type = "transform.map"
input = "tr"
[outputs.raw_port]
when = "amount > 0"
unmapped = "drop"
[outputs.safe_port]
otherwise = true
unmapped = "drop"
~~~~

#### Mapping: `mp.raw_port`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `customer_ref` | `string` | `cust_id` | tainted |

#### Mapping: `mp.safe_port`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `customer_ref` | `string` | `mask_pii(cust_id)` | masked |
"#;
        let doc = parse_pipe_md(md).unwrap();
        let ir = compile_pipeline(&doc, &ProjectDefaults::default()).unwrap();
        let report = analyze_pii_lineage(&ir);
        assert!(report.enabled);
        assert!(report.pii_sources.contains("src"));
        assert!(report.columns_for("src").contains("cust_id"));
        assert!(report.columns_for("tr").contains("cust_id"));
        assert!(report.columns_for("mp.raw_port").contains("customer_ref"));
        assert!(!report.columns_for("mp.safe_port").contains("customer_ref"));
        assert!(!report.stage_pii.contains_key("mp_raw_port"));
    }

    #[test]
    fn pii_policy_tokenize_clears_raw_taint_and_marks_protected() {
        let md = r#"~~~~toml pipeline
id = "pii_tok_test"
~~~~

~~~~toml node
id = "src"
type = "source.file"
format = "csv"
uri = "data/in.csv"
[schema]
cust_id = "string! pii"
[on_parse_error]
route_to = "snk_src_rej"
~~~~

~~~~toml node
id = "mp"
type = "transform.map"
input = "src"
[outputs.valid]
when = "cust_id IS NOT NULL"
unmapped = "drop"
[outputs.reject]
otherwise = true
unmapped = "drop"
pii_policy = "tokenize"
~~~~

#### Mapping: `mp.valid`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `cust_id` | `string` | `cust_id` | raw |

#### Mapping: `mp.reject`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `cust_id` | `string` | `cust_id` | tok |

~~~~toml node
id = "snk_rej"
type = "sink.file"
format = "parquet"
input = "mp.reject"
uri = "out/rej.parquet"
~~~~

~~~~toml node
id = "snk_src_rej"
type = "sink.file"
format = "parquet"
input = "src.reject"
uri = "out/src_rej.parquet"
~~~~
"#;
        let doc = parse_pipe_md(md).unwrap();
        let ir = compile_pipeline(&doc, &ProjectDefaults::default()).unwrap();
        let report = analyze_pii_lineage(&ir);
        assert!(report.columns_for("mp.valid").contains("cust_id"));
        assert!(report.columns_for("mp.reject").is_empty());
        assert_eq!(report.protection_for("mp.reject"), Some("tokenize"));
        assert!(report.columns_for("snk_rej").is_empty());
        assert_eq!(report.protection_for("snk_rej"), Some("tokenize"));
        assert!(report.columns_for("snk_src_rej").contains("_raw_line"));
        assert!(!report.columns_for("snk_src_rej").contains("cust_id"));
    }

    #[test]
    fn fsm_validates_cycles_dangling_states_and_missing_otherwise() {
        let cycle_md = r#"~~~~toml pipeline
id = "fsm_cyc"
~~~~
~~~~toml node
id = "src"
type = "source.file"
format = "csv"
uri = "a.csv"
~~~~
~~~~toml node
id = "f1"
type = "transform.fsm"
input = "src"
pools = ["POOL_OK"]
~~~~
#### Transitions: `f1`
| state | when | target | score_delta |
| :--- | :--- | :--- | ---: |
| `START` | `age < 25` | `B` | 10 |
| `B` | `OTHERWISE` | `START` | 0 |
"#;
        let err = compile_pipeline(&parse_pipe_md(cycle_md).unwrap(), &ProjectDefaults::default())
            .unwrap_err();
        assert!(err.to_string().contains("cycle"), "unexpected err: {err}");

        let dangling_md = r#"~~~~toml pipeline
id = "fsm_dang"
~~~~
~~~~toml node
id = "src"
type = "source.file"
format = "csv"
uri = "a.csv"
~~~~
~~~~toml node
id = "f1"
type = "transform.fsm"
input = "src"
pools = ["POOL_OK"]
~~~~
#### Transitions: `f1`
| state | when | target | score_delta |
| :--- | :--- | :--- | ---: |
| `START` | `OTHERWISE` | `NO_SUCH_STATE` | 0 |
"#;
        let err2 =
            compile_pipeline(&parse_pipe_md(dangling_md).unwrap(), &ProjectDefaults::default())
                .unwrap_err();
        assert!(
            err2.to_string().contains("unknown state"),
            "unexpected err2: {err2}"
        );

        let typo_pool_md = r#"~~~~toml pipeline
id = "fsm_typo"
~~~~
~~~~toml node
id = "src"
type = "source.file"
format = "csv"
uri = "a.csv"
~~~~
~~~~toml node
id = "f1"
type = "transform.fsm"
input = "src"
pools = ["POOL_OK"]
~~~~
#### Transitions: `f1`
| state | when | target | score_delta |
| :--- | :--- | :--- | ---: |
| `START` | `OTHERWISE` | `POOL_OKK` | 0 |
"#;
        let err3 =
            compile_pipeline(&parse_pipe_md(typo_pool_md).unwrap(), &ProjectDefaults::default())
                .unwrap_err();
        assert!(
            err3.to_string().contains("unknown state"),
            "unexpected err3: {err3}"
        );

        let no_ow_md = r#"~~~~toml pipeline
id = "fsm_ow"
~~~~
~~~~toml node
id = "src"
type = "source.file"
format = "csv"
uri = "a.csv"
~~~~
~~~~toml node
id = "f1"
type = "transform.fsm"
input = "src"
pools = ["POOL_OK"]
~~~~
#### Transitions: `f1`
| state | when | target | score_delta |
| :--- | :--- | :--- | ---: |
| `START` | `age < 25` | `POOL_OK` | 10 |
"#;
        let ir =
            compile_pipeline(&parse_pipe_md(no_ow_md).unwrap(), &ProjectDefaults::default())
                .unwrap();
        let diags = lint_pipeline(&ir);
        assert!(diags.iter().any(|d| d.code == "FS-LINT-006"));
    }

    #[test]
    fn fsm_validates_when_syntax_and_known_input_columns_at_compile_time() {
        let with_schema = |when: &str| {
            format!(
                "~~~~toml pipeline\nid = \"fsm_val\"\n~~~~\n\
                 ~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"a.csv\"\n\
                 [schema]\nover3 = \"int\"\nover6 = \"int\"\na = \"int\"\nb = \"int\"\nflag = \"boolean\"\nt = \"string\"\n~~~~\n\
                 ~~~~toml node\nid = \"fsm_node\"\ntype = \"transform.fsm\"\ninput = \"src\"\npools = [\"POOL_OK\"]\n~~~~\n\
                 #### Transitions: `fsm_node`\n\
                 | state | when | target | score_delta |\n\
                 | :--- | :--- | :--- | ---: |\n\
                 | `START` | `{when}` | `POOL_OK` | 0 |\n\
                 | `START` | `OTHERWISE` | `POOL_OK` | 0 |\n"
            )
        };

        for (bad_when, detail) in [
            ("over3 = over6", "over6"),
            ("a + b > 1", "+ b > 1"),
            ("t LIKE 'A%'", "LIKE"),
            ("t < 'B'", "string comparison"),
            ("flag > false", "boolean comparison"),
            ("flag < true", "boolean comparison"),
            ("t = 'unclosed", "unclosed"),
        ] {
            let err = compile_pipeline(
                &parse_pipe_md(&with_schema(bad_when)).unwrap(),
                &ProjectDefaults::default(),
            )
            .unwrap_err()
            .to_string();
            assert!(
                err.contains("fsm_node")
                    && err.contains("START")
                    && err.contains(bad_when)
                    && err.contains(detail)
                    && err.contains("allowed:")
                    && err.contains("transform.map"),
                "{bad_when}: {err}"
            );
        }

        // Unknown column caught when input schema is known, with case hint when close.
        let err_missing = compile_pipeline(
            &parse_pipe_md(&with_schema("missing_col > 1")).unwrap(),
            &ProjectDefaults::default(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_missing.contains("fsm_node")
                && err_missing.contains("START")
                && err_missing.contains("missing_col > 1")
                && err_missing.contains("no column 'missing_col'"),
            "{err_missing}"
        );

        let err_case = compile_pipeline(
            &parse_pipe_md(&with_schema("OVER3 > 1")).unwrap(),
            &ProjectDefaults::default(),
        )
        .unwrap_err()
        .to_string();
        assert!(err_case.contains("did you mean 'over3'"), "{err_case}");

        // Valid boolean, quoted text, unquoted IN, and $score all compile cleanly.
        for ok_when in [
            "flag = true AND $score >= 0",
            "flag != false OR flag <> true",
            "t = 'a<=b'",
            "t = 'O''K'",
            "t IN ('x, y', 'O''K')",
            "t IN (A, B)",
            "TRUE",
        ] {
            compile_pipeline(
                &parse_pipe_md(&with_schema(ok_when)).unwrap(),
                &ProjectDefaults::default(),
            )
            .unwrap_or_else(|e| panic!("{ok_when}: {e}"));
        }

        // Unknown column is caught after transform.map (whose output columns are known).
        let after_map = r#"~~~~toml pipeline
id = "fsm_map"
~~~~
~~~~toml node
id = "src"
type = "source.file"
format = "csv"
uri = "a.csv"
~~~~
~~~~toml node
id = "m"
type = "transform.map"
input = "src"
[outputs.out]
otherwise = true
unmapped = "drop"
~~~~
#### Mapping: `m.out`
| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `diff` | `int` | `a - b` | |
~~~~toml node
id = "f"
type = "transform.fsm"
input = "m.out"
pools = ["POOL_OK"]
~~~~
#### Transitions: `f`
| state | when | target | score_delta |
| :--- | :--- | :--- | ---: |
| `START` | `a > 0` | `POOL_OK` | 0 |
| `START` | `OTHERWISE` | `POOL_OK` | 0 |
"#;
        let err_map = compile_pipeline(
            &parse_pipe_md(after_map).unwrap(),
            &ProjectDefaults::default(),
        )
        .unwrap_err()
        .to_string();
        assert!(err_map.contains("no column 'a'") && err_map.contains("diff"), "{err_map}");
    }

    #[test]
    fn multi_input_join_and_lookup_compile_inherit_and_track_pii() {
        let md = r#"~~~~toml pipeline
id = "multi_ir"
~~~~
~~~~toml node
id = "txn"
type = "source.file"
format = "csv"
uri = "txn.csv"
[schema]
acct_no = "string! pii"
ccy = "string!"
biz_date = "date!"
~~~~
~~~~toml node
id = "acct"
type = "source.file"
format = "csv"
uri = "acct.csv"
[schema]
acct_no = "string!"
cust_id = "string! pii"
~~~~
~~~~toml node
id = "cust"
type = "source.file"
format = "csv"
uri = "cust.csv"
[schema]
cust_id = "string!"
name = "string! pii"
valid_from = "date!"
~~~~
~~~~toml node
id = "j"
type = "transform.join"
left = "txn"
right = "acct"
keys = ["acct_no"]
how = "left"
trim_keys = true
on_duplicate = "keep_all"
select = ["cust_id"]

[[more]]
right = "cust"
select = ["name"]
~~~~
~~~~toml node
id = "k"
type = "transform.lookup"
main = "txn"
ref = "acct"
keys = ["acct_no"]
on_miss = "reject"
trim_keys = true
select = ["cust_id"]

[[more]]
ref = "cust"
select = ["name"]
[more.range]
value = "biz_date"
from = "valid_from"
~~~~
"#;
        let ir = compile_pipeline(&parse_pipe_md(md).unwrap(), &ProjectDefaults::default()).unwrap();

        let j = &ir.stages["j"];
        assert_eq!(j.kind.inputs(), vec![(Some("left"), "txn"), (Some("right"), "acct"), (Some("right2"), "cust")]);
        assert!(j.dependencies.contains(&"cust".to_string()));
        if let StageKind::TransformJoin { left, steps } = &j.kind {
            assert_eq!(left, "txn");
            assert_eq!(steps.len(), 2);
            assert_eq!(steps[0].alias, "right");
            assert_eq!(steps[1].alias, "right2");
            assert_eq!(steps[1].keys, steps[0].keys);
            assert_eq!(steps[1].how, "left");
            assert!(steps[1].trim_keys);
            // Non-inherited settings reset to defaults.
            assert_eq!(steps[1].on_duplicate, "fail_job");
            assert_eq!(steps[1].select, vec!["name"]);
        } else {
            panic!("expected TransformJoin");
        }

        let k = &ir.stages["k"];
        assert_eq!(k.kind.inputs(), vec![(Some("main"), "txn"), (Some("ref"), "acct"), (Some("ref2"), "cust")]);
        if let StageKind::TransformLookup { main, steps } = &k.kind {
            assert_eq!(main, "txn");
            assert_eq!(steps.len(), 2);
            // Block with its own [more.range] and no keys still inherits keys from the node.
            assert_eq!(steps[1].keys, steps[0].keys);
            assert_eq!(steps[1].on_miss, "reject");
            assert!(steps[1].trim_keys);
            assert!(steps[0].range.is_none());
            assert!(steps[1].range.is_some());
        } else {
            panic!("expected TransformLookup");
        }

        let pii = analyze_pii_lineage(&ir);
        assert!(pii.columns_for("j").contains("acct_no"));
        assert!(pii.columns_for("j").contains("cust_id"));
        assert!(pii.columns_for("j").contains("name"));
        assert!(pii.columns_for("k").contains("name"));
        // Reject port carries only main's PII.
        assert!(pii.columns_for("k.reject").contains("acct_no"));
        assert!(!pii.columns_for("k.reject").contains("cust_id"));
        assert!(!pii.columns_for("k.reject").contains("name"));

        // Invalid [[more]] configs report the block number or list error.
        let compile_err = |extra: &str| {
            let bad = format!(
                "~~~~toml pipeline\nid = \"bad\"\n~~~~\n\
                 ~~~~toml node\nid = \"a\"\ntype = \"source.file\"\nuri = \"a.csv\"\n~~~~\n\
                 ~~~~toml node\nid = \"b\"\ntype = \"source.file\"\nuri = \"b.csv\"\n~~~~\n\
                 ~~~~toml node\nid = \"j\"\ntype = \"transform.join\"\nleft = \"a\"\nright = \"b\"\nkeys = [\"id\"]\n{extra}\n~~~~\n"
            );
            compile_pipeline(&parse_pipe_md(&bad).unwrap(), &ProjectDefaults::default())
                .unwrap_err()
                .to_string()
        };
        assert!(compile_err("more = \"bad\"").contains("list of tables"));
        let e = compile_err("[[more]]\nright = \"b\"\nbogus = 1");
        assert!(e.contains("[[more]] 1:") && e.contains("unknown setting 'bogus'"), "{e}");
        let e = compile_err("[[more]]\nright = \"\"");
        assert!(e.contains("[[more]] 1:") && e.contains("not filled in"), "{e}");
    }

    #[test]
    fn a_list_of_inputs_for_sql_is_refused() {
        let text = "~~~~toml pipeline\nid = \"p\"\nversion = \"1.0.0\"\n~~~~\n\n~~~~toml node\nid = \"q\"\ntype = \"transform.sql\"\ninputs = [\"src\"]\nsql = \"SELECT 1\"\n~~~~\n";
        let err = compile_pipeline(&pipemd::parse_pipe_md(text).unwrap(), &ProjectDefaults::default()).unwrap_err().to_string();
        assert!(err.contains("write [inputs]"), "{err}");
    }
}
