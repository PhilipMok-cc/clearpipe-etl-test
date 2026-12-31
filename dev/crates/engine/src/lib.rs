mod cleaner;
mod codes;
mod joins;
mod key_index;
mod memory;
mod moments;
mod order;
pub mod bench;
pub mod convert;
pub mod dictionary;
pub mod log;
pub mod progress;
mod regexp;
mod tree_get;
mod relational;
pub mod query;
pub mod runner;
pub mod stop;
pub mod store;
pub mod testing;
mod testing_types;
pub mod udf;

pub use bench::{
    run_fsm_vs_longtable_benchmark, run_synthetic_benchmark, run_waterfall_benchmark, BenchReport,
    FsmBenchReport, WaterfallBenchReport,
};
pub use runner::{
    checked_days, checked_runs, Checked, CheckedDay, CheckedRun, NodeTime,
    check_expressions, observed, output_types, resolve_stand_ins, run_records, RunRecord, Used, dataset_days, DatasetDay, DatasetPlaces, find_key, list_key_maps, KeyMapInfo, list_sent, sent_from, settle_sent, SentAs, SentRow, SentTo,
    bind_sql_params, build_session_context, check_env, check_format_folder, check_rules_file, check_rules_folder, check_formats, param_texts, peek_pipeline_stage, read_source, source_overview, Overview, OverviewColumn, SuggestedCheck, OVERVIEW_ROWS, run_pipeline, source_columns, table_columns,
    run_pipeline_until, run_pipeline_with_config, try_format, EngineConfig, PeekResult, Personal, RunSummary, SinkOutputSummary, Trial, TrialOptions, TrialOutput, TrialRow, weight, Weight,
};
pub use memory::{cpu_time, leave_memory, memory_to_spare, most_memory_used, MOST_MEMORY};
pub use query::query_files;
pub use runner::{dimension, look, with_remembered};
pub use progress::{Progress, Snapshot};
pub use store::{StageData, StageStore, StageWriter};
pub use testing::{result_of_test, run_pipeline_tests, tables_for_test, testable, TestOutcome, TestStatus, TestTable};
pub use udf::{
    is_true, is_valid_hkid, norm_cdf, norm_inv, register_builtin_udfs, round_decimal_half_even,
    round_decimal_half_up, token_key, token_key_is_built_in, trunc_decimal, TOKEN_KEY,
};

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    #[test]
    fn round_decimal_modes() {
        // HALF_EVEN: 2.5 -> 2 (even), 3.5 -> 4 (even), -2.5 -> -2, 2.51 -> 3
        assert_eq!(round_decimal_half_even(250, 2, 0), 200);
        assert_eq!(round_decimal_half_even(350, 2, 0), 400);
        assert_eq!(round_decimal_half_even(-250, 2, 0), -200);
        assert_eq!(round_decimal_half_even(251, 2, 0), 300);
        // HALF_UP: 2.5 -> 3, -2.5 -> -3, 2.49 -> 2
        assert_eq!(round_decimal_half_up(250, 2, 0), 300);
        assert_eq!(round_decimal_half_up(-250, 2, 0), -300);
        assert_eq!(round_decimal_half_up(249, 2, 0), 200);
        // TRUNC_DEC: 2.99 -> 2, -2.99 -> -2
        assert_eq!(trunc_decimal(299, 2, 0), 200);
        assert_eq!(trunc_decimal(-299, 2, 0), -200);
    }

    #[tokio::test]
    async fn datastage_compat_udfs_work() {
        let ctx = SessionContext::new();
        register_builtin_udfs(&ctx);
        let df = ctx
            .sql("SELECT NULLTOEMPTY(CAST(NULL AS VARCHAR)) AS e, NULLTOZERO(CAST(NULL AS BIGINT)) AS z, DS_FIELD('a|b|c', '|', 2) AS f, ISVALID('date', '2026-12-23') AS d_ok, ISVALID('decimal', '12.34') AS dec_ok")
            .await
            .unwrap();
        let b = df.collect().await.unwrap();
        assert_eq!(convert::format_cell(b[0].column(0), 0), "");
        assert_eq!(convert::format_cell(b[0].column(1), 0), "0");
        assert_eq!(convert::format_cell(b[0].column(2), 0), "b");
        assert_eq!(convert::format_cell(b[0].column(3), 0), "true");
        assert_eq!(convert::format_cell(b[0].column(4), 0), "true");

        let df2 = ctx
            .sql("SELECT MASK_PII('C10099') AS m, TOKENIZE_PII('C10099') AS t, DS_LEFT('ABCDEF', 3) AS l, DS_RIGHT('ABCDEF', 2) AS r, PADSTRING('42', 5, '0') AS p, CHECK_HKID('A123456(3)') AS h_ok, CHECK_HKID('A123456(9)') AS h_bad")
            .await
            .unwrap();
        let b2 = df2.collect().await.unwrap();
        assert_eq!(convert::format_cell(b2[0].column(0), 0), "C****9");
        assert!(convert::format_cell(b2[0].column(1), 0).starts_with("tok_"));
        assert_eq!(convert::format_cell(b2[0].column(2), 0), "ABC");
        assert_eq!(convert::format_cell(b2[0].column(3), 0), "EF");
        assert_eq!(convert::format_cell(b2[0].column(4), 0), "42000");
        assert_eq!(convert::format_cell(b2[0].column(5), 0), "true");
        assert_eq!(convert::format_cell(b2[0].column(6), 0), "false");
    }

    #[tokio::test]
    async fn peek_masks_pii_columns_irreversibly() {
        let md = std::fs::read_to_string("../../../demo/pipelines/bank_eod_phase1.pipe.md")
            .expect("phase1 pipeline exists");
        let doc = pipemd::parse_pipe_md(&md).expect("parse ok");
        let defaults = ir::ProjectDefaults::default();
        let pipeline = ir::compile_pipeline(&doc, &defaults).expect("compile ok");
        let mut rt = std::collections::HashMap::new();
        rt.insert("biz_date".to_string(), "2026-12-23".to_string());
        let mut resolved = ir::resolve_params(
            std::path::Path::new("../../../demo"),
            &pipeline.param_sets,
            &pipeline.params,
            "dev",
            &rt,
            None,
        )
        .expect("resolve ok");
        let data_dir = ir::canonical(&std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo/data")).unwrap();
        resolved
            .env
            .insert("raw_dir".to_string(), data_dir.to_string_lossy().to_string());
        let peek = peek_pipeline_stage(&pipeline, &resolved, &EngineConfig::default(), "tr_map.valid", 10)
            .await
            .expect("peek ok");
        // The node by its own name shows the good rows, although more were rejected.
        let whole = peek_pipeline_stage(&pipeline, &resolved, &EngineConfig::default(), "tr_map", 10).await.expect("peek ok");
        assert_eq!((&whole.stage_id, &whole.rows), (&peek.stage_id, &peek.rows));
        assert_eq!(whole.outputs, ["tr_map.valid", "tr_map.reject"]);
        assert!(peek.masked_columns.contains(&"cust_id".to_string()));
        let cust_idx = peek.columns.iter().position(|c| c == "cust_id").unwrap();
        assert!(!peek.rows.is_empty());
        for row in &peek.rows {
            assert_ne!(row[cust_idx], "C100");
            assert_ne!(row[cust_idx], "C200");
            assert!(row[cust_idx].contains('*'), "expected masked value, got {}", row[cust_idx]);
        }
    }

    #[tokio::test]
    async fn executes_demo_pipeline_tests() {
        let md = std::fs::read_to_string("../../../demo/pipelines/demo_txn_enrich.pipe.md")
            .expect("demo pipeline exists");
        let doc = pipemd::parse_pipe_md(&md).expect("parse ok");
        let defaults = ir::ProjectDefaults::default();
        let pipeline = ir::compile_pipeline(&doc, &defaults).expect("compile ok");
        let outcomes = run_pipeline_tests(&pipeline).await.expect("tests run");
        assert!(!outcomes.is_empty());
        for o in &outcomes {
            assert!(
                matches!(o.status, TestStatus::Passed | TestStatus::Skipped(_)),
                "test {} failed: {:?}",
                o.id,
                o.status
            );
        }
    }
}
