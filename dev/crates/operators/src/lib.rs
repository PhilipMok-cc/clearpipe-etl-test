pub mod audit;
pub mod blocks;
pub mod cardinality;
pub mod commit;
pub mod csv_kinds;
pub mod dedup;
pub mod fsm;
pub mod maintenance;
pub mod multi_sink;
pub mod owner;
pub mod pii;
pub mod preflight;
pub mod range_lookup;
pub mod scd2;
pub mod source_reject;
pub mod text_file;
pub mod waterfall;

pub use audit::{
    collect_audit_stats, evaluate_contract, parse_contract, verify_contracts, ContractCheck,
    Contract, ContractMetric, ContractOutcome, ContractTerm, StageAuditStats,
};
pub use cardinality::{
    prepare_build_side, AdaptiveJoinStrategy, BuildPrepResult, Cardinality, ViolationPolicy,
};
pub use commit::{
    discard_staging, prepare_staging_path, publish_staging_barrier, release_staging,
    staging_folder, sweep_staging, write_signed_audit_bundle, AuditBundleContract,
    AuditBundleInput, AuditBundleParam, AuditBundleTable, StagingArtifact,
};
pub use csv_kinds::{stream_csv_kinds, text_column, CsvCarry, CsvCheck, CsvKind, CsvKindsSpec};
pub use dedup::execute_dedup;
pub use fsm::{execute_decision_fsm, FsmConfig, FsmTransitionSpec};
pub use maintenance::{compact_parquet_dir, vacuum_staging_runs, CompactReport, VacuumReport};
pub use multi_sink::split_batch_by_port_id;
pub use pii::{apply_pii_to_batches, mask_pii_value, shape_of, tokenize_pii_value, PiiTransformMode};
pub use preflight::{
    check_circuit_breaker, check_min_rows, check_preflight, CircuitBreakerSpec, PreflightSpec,
};
pub use range_lookup::{
    build_composite_key, execute_range_lookup, has_null_key, MissPolicy, OverlapPolicy, RangeIndex,
    RangeLookupConfig, RangeMode,
};
pub use scd2::{
    active_as_of, execute_scd2, execute_scd2_from, max_surrogate_key, parse_naive_date_to_days, Scd2Config, Scd2Output,
    MAX_EFF_TO_DAYS,
};
pub use source_reject::{
    add_to_rows, parse_value, read_csv_with_reject, stream_csv, CsvFormat, ParsedCell, RowBuilder, BatchStep, CsvReadSpec, CsvRejectOutput, Stepped, RejectRows, RowSink,
    SourceCounts, SOURCE_BATCH_ROWS,
};
pub use waterfall::{
    continue_alloc_seq, execute_waterfall, WaterfallConfig, WaterfallParts, WaterfallPlanner, WaterfallMode, WaterfallOrderSpec, WaterfallOutput,
    WaterfallPassSpec,
};

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        Array, Decimal128Array, Int64Array, RecordBatch, StringArray, UInt8Array,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use ir::parse_column_spec;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[test]
    fn source_reject_routes_bad_csv_row() {
        let dir = tempfile::tempdir().unwrap();
        let csv_path = dir.path().join("dirty.csv");
        std::fs::write(
            &csv_path,
            "txn_id,amount\nT001,100.00\nT002,BAD_AMT\nT003,25.50\n",
        )
        .unwrap();

        let schema = vec![
            parse_column_spec("txn_id", "string!", false).unwrap(),
            parse_column_spec("amount", "decimal(18, 2)!", false).unwrap(),
        ];
        let out = read_csv_with_reject(&csv_path, true, &schema).unwrap();
        assert_eq!(out.raw_rows, 3);
        assert_eq!(out.valid_rows, 2);
        assert_eq!(out.reject_rows, 1);
        assert_eq!(out.valid_batch.num_rows(), 2);
        assert_eq!(out.reject_batch.num_rows(), 1);
    }

    #[test]
    fn range_lookup_interval_and_overlap_guard() {
        let main_schema = Arc::new(Schema::new(vec![
            Field::new("ccy", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
        ]));
        let main_batch = RecordBatch::try_new(
            main_schema,
            vec![
                Arc::new(StringArray::from(vec!["USD", "USD", "JPY"])),
                Arc::new(Int64Array::from(vec![15, 20, 10])),
            ],
        )
        .unwrap();

        let ref_schema = Arc::new(Schema::new(vec![
            Field::new("ccy", DataType::Utf8, false),
            Field::new("f", DataType::Int64, false),
            Field::new("t", DataType::Int64, false),
            Field::new("rate", DataType::Int64, false),
        ]));
        let ref_batch = RecordBatch::try_new(
            ref_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["USD", "USD"])),
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(Int64Array::from(vec![20, 30])),
                Arc::new(Int64Array::from(vec![778, 780])),
            ],
        )
        .unwrap();

        let cfg = RangeLookupConfig {
            eq_keys: vec!["ccy".to_string()],
            mode: RangeMode::Interval,
            probe_col: "ts".to_string(),
            range_from: "f".to_string(),
            range_to: Some("t".to_string()),
            inclusive_to: false, // [10, 20) and [20, 30) do NOT overlap
            non_overlapping: true,
            on_overlap: OverlapPolicy::FailJob,
            on_miss: MissPolicy::Reject,
            select: vec!["rate".to_string()],
        };

        let (matched, rejected) = execute_range_lookup(&[main_batch], &[ref_batch], &cfg).unwrap();
        assert_eq!(matched[0].num_rows(), 2);
        let rates = matched[0]
            .column_by_name("rate")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(rates.value(0), 778);
        assert_eq!(rates.value(1), 780);
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0].num_rows(), 1);

        // Verify overlap detection triggers FailJob.
        let bad_ref = RecordBatch::try_new(
            ref_schema,
            vec![
                Arc::new(StringArray::from(vec!["USD", "USD"])),
                Arc::new(Int64Array::from(vec![10, 15])),
                Arc::new(Int64Array::from(vec![25, 30])),
                Arc::new(Int64Array::from(vec![778, 780])),
            ],
        )
        .unwrap();
        let main_single = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("ccy", DataType::Utf8, false),
                Field::new("ts", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["USD"])),
                Arc::new(Int64Array::from(vec![15])),
            ],
        )
        .unwrap();
        assert!(execute_range_lookup(&[main_single], &[bad_ref], &cfg).is_err());
    }

    #[test]
    fn cardinality_detects_duplicates_and_take_first() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("cust_id", DataType::Utf8, false),
            Field::new("tier", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["C1", "C1", "C2"])),
                Arc::new(StringArray::from(vec!["GOLD", "SILVER", "PLAT"])),
            ],
        )
        .unwrap();
        assert!(prepare_build_side(
            &[batch.clone()],
            &["cust_id".to_string()],
            Cardinality::ManyToOne,
            ViolationPolicy::FailJob,
            1024 * 1024,
        )
        .is_err());

        let deduped = prepare_build_side(
            &[batch],
            &["cust_id".to_string()],
            Cardinality::ManyToOne,
            ViolationPolicy::TakeFirst,
            1024 * 1024,
        )
        .unwrap();
        assert_eq!(deduped.duplicates_found, 1);
        assert_eq!(deduped.rows, 2);
        assert_eq!(deduped.strategy, AdaptiveJoinStrategy::Broadcast);
    }

    #[test]
    fn multi_sink_splits_by_port_id_in_one_pass() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("_port_id", DataType::UInt8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(UInt8Array::from(vec![0, 1, 0, 1])),
            ],
        )
        .unwrap();
        let parts = split_batch_by_port_id(&batch, 1, 2).unwrap();
        assert_eq!(parts[0].as_ref().unwrap().num_rows(), 2);
        assert_eq!(parts[1].as_ref().unwrap().num_rows(), 2);
    }

    #[test]
    fn audit_reconciliation_and_staging_commit() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("currency", DataType::Utf8, false),
            Field::new("amount", DataType::Decimal128(18, 2), false),
        ]));
        let src = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["HKD", "USD"])),
                Arc::new(
                    Decimal128Array::from(vec![50000, 10000])
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
            ],
        )
        .unwrap();
        let valid = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["HKD"])),
                Arc::new(
                    Decimal128Array::from(vec![50000])
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
            ],
        )
        .unwrap();
        let reject = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["USD"])),
                Arc::new(
                    Decimal128Array::from(vec![10000])
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
            ],
        )
        .unwrap();

        let mut audits = HashMap::new();
        audits.insert(
            "src".to_string(),
            collect_audit_stats(&[src], Some("currency"), Some("amount"), 2),
        );
        audits.insert(
            "snk_valid".to_string(),
            collect_audit_stats(&[valid], Some("currency"), Some("amount"), 2),
        );
        audits.insert(
            "snk_reject".to_string(),
            collect_audit_stats(&[reject], Some("currency"), Some("amount"), 2),
        );

        let checks = vec![
            ContractCheck {
                id: "c_rows".to_string(),
                assertion: "src.RAW_COUNT() == snk_valid.COUNT() + snk_reject.COUNT()".to_string(),
                tolerance: None,
                on_fail: "fail_job".to_string(),
            },
            ContractCheck {
                id: "c_amt".to_string(),
                assertion: "src.PARSED.GROUP_BY(currency).SUM(amount) == COALESCE(snk_valid.GROUP_BY(currency).SUM(amount), 0) + COALESCE(snk_reject.GROUP_BY(currency).SUM(amount), 0)".to_string(),
                tolerance: Some("0.00".to_string()),
                on_fail: "fail_job".to_string(),
            },
        ];
        let outcomes = verify_contracts(&checks, &audits).unwrap();
        assert!(outcomes.iter().all(|o| o.passed), "{outcomes:?}");

        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("valid.parquet");
        let staging = prepare_staging_path(target.to_str().unwrap(), "run1", 1).unwrap();
        std::fs::write(&staging, b"parquet-bytes").unwrap();
        let published = publish_staging_barrier(
            &[StagingArtifact {
                stage_id: "snk_valid".to_string(),
                target_uri: target.to_str().unwrap().to_string(),
                staging_path: staging,
                rows: 1,
            }],
            "run1",
            1,
        )
        .unwrap();
        assert!(published[0].exists());
        assert!(dir.path().join("_manifest.json").exists());

        let bundle_path = write_signed_audit_bundle(
            dir.path(),
            &AuditBundleInput {
                pipeline_id: "p1".to_string(),
                pipeline_version: "1.0.0".to_string(),
                run_id: "run1".to_string(),
                attempt_id: 1,
                epoch: 1,
                git_commit: "abc1234".to_string(),
                binary_version: "0.1.0".to_string(),
                params: vec![AuditBundleParam {
                    name: "biz_date".to_string(),
                    value: "2026-12-23".to_string(),
                    source: "runtime".to_string(),
                }],
                artifacts: vec![StagingArtifact {
                    stage_id: "snk_valid".to_string(),
                    target_uri: target.to_str().unwrap().to_string(),
                    staging_path: target,
                    rows: 1,
                }],
                tables: Vec::new(),
                contracts: vec![AuditBundleContract {
                    id: "c_rows".to_string(),
                    passed: true,
                    message: "ok".to_string(),
                }],
                inputs: serde_json::Value::Null,
                pii_tainted_stages: HashMap::new(),
            },
        )
        .unwrap();
        let raw = std::fs::read_to_string(bundle_path).unwrap();
        assert!(raw.contains("bundle_signature"));
    }

    #[test]
    fn pii_mask_and_deterministic_tokenize() {
        assert_eq!(mask_pii_value("C10099"), "C****9");
        assert_eq!(mask_pii_value("A123456(7)"), "A******)");
        assert_eq!(mask_pii_value("AB"), "***");
        // A wrong cut stays visible: the length, spaces and broken characters.
        for (raw, seen) in [("陳大文", "陳**"), ("HK-0012 ", "H*-**** "), ("陳大\u{fffd}", "陳*\u{fffd}"), ("  x1", "  x*"), ("", "")] {
            assert_eq!(shape_of(raw), seen);
        }

        let t1 = tokenize_pii_value("C10099", "k1");
        let t2 = tokenize_pii_value("C10099", "k1");
        let t3 = tokenize_pii_value("C10099", "k2");
        assert!(t1.starts_with("tok_"));
        assert_eq!(t1.len(), 16);
        assert_eq!(t1, t2);
        assert_ne!(t1, t3);

        let schema = Arc::new(Schema::new(vec![
            Field::new("cust_id", DataType::Utf8, true),
            Field::new("amt", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![Some("C10099"), None])),
                Arc::new(Int64Array::from(vec![10, 20])),
            ],
        )
        .unwrap();
        let mut pii = std::collections::HashSet::new();
        pii.insert("cust_id".to_string());
        let masked = apply_pii_to_batches(&[batch], &pii, PiiTransformMode::Mask, "").unwrap();
        let col = masked[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "C****9");
        assert!(col.is_null(1));
    }

    #[test]
    fn scd2_active_historical_split_and_dedup() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("cust_id", DataType::Utf8, false),
            Field::new("tier", DataType::Utf8, false),
            Field::new("seq", DataType::Int64, false),
        ]));
        let inc = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["C1", "C1", "C2"])),
                Arc::new(StringArray::from(vec!["GOLD", "PLAT", "RETAIL"])),
                Arc::new(Int64Array::from(vec![1, 2, 1])),
            ],
        )
        .unwrap();
        let deduped = execute_dedup(
            &[inc],
            &["cust_id".to_string()],
            &[("seq".to_string(), false)],
            true,
        )
        .unwrap();
        assert_eq!(deduped[0].num_rows(), 2);

        let cfg_day1 = Scd2Config {
            business_keys: vec!["cust_id".to_string()],
            tracked_cols: vec!["tier".to_string()],
            eff_from_col: "eff_from".to_string(),
            eff_to_col: "eff_to".to_string(),
            is_current_col: "is_current".to_string(),
            surrogate_key_col: "sk_id".to_string(),
            biz_date_days: parse_naive_date_to_days("2026-12-22").unwrap(),
        };
        let out1 = execute_scd2(&deduped, &[], &cfg_day1).unwrap();
        assert_eq!(out1.inserted, 2);
        assert!(out1.expired_batch.is_none());

        // Day 2: C1 changes PLAT -> PRIVATE, C2 unchanged, C3 inserted.
        let day2 = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("cust_id", DataType::Utf8, false),
                Field::new("tier", DataType::Utf8, false),
                Field::new("seq", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["C1", "C2", "C3"])),
                Arc::new(StringArray::from(vec!["PRIVATE", "RETAIL", "PREMIER"])),
                Arc::new(Int64Array::from(vec![3, 1, 1])),
            ],
        )
        .unwrap();
        let cfg_day2 = Scd2Config {
            biz_date_days: parse_naive_date_to_days("2026-12-23").unwrap(),
            ..cfg_day1
        };
        let out2 = execute_scd2(&[day2], &[out1.active_batch], &cfg_day2).unwrap();
        assert_eq!(out2.inserted, 1);
        assert_eq!(out2.updated, 1);
        assert_eq!(out2.unchanged, 1);
        assert_eq!(out2.active_batch.num_rows(), 3);
        assert_eq!(out2.expired_batch.as_ref().unwrap().num_rows(), 1);
    }

    #[test]
    fn preflight_circuit_breaker_and_vacuum() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("in.csv");
        std::fs::write(&f, "a\n1\n").unwrap();
        assert!(check_preflight(
            f.to_str().unwrap(),
            &PreflightSpec {
                require_done_file: true,
                min_rows: None,
            },
        )
        .is_err());
        std::fs::write(dir.path().join("in.csv.done"), "").unwrap();
        assert!(check_preflight(
            f.to_str().unwrap(),
            &PreflightSpec {
                require_done_file: true,
                min_rows: None,
            },
        )
        .is_ok());

        assert!(check_circuit_breaker(
            "snk",
            5,
            5,
            10,
            &CircuitBreakerSpec {
                max_reject_rate: Some(0.20),
                max_row_drop_pct: None,
            },
        )
        .is_err());

        for name in ["r1", "r2", "r3", "r4"] {
            std::fs::create_dir_all(dir.path().join("_runs").join(name)).unwrap();
        }
        let vac = vacuum_staging_runs(dir.path(), 2).unwrap();
        assert_eq!(vac.kept_dirs, 2);
        assert_eq!(vac.removed_dirs, 2);
    }

    #[test]
    fn decision_fsm_path_dependent_age_income_dti_and_knockout() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("app_id", DataType::Utf8, false),
            Field::new("age", DataType::Int64, false),
            Field::new("income", DataType::Decimal128(18, 2), false),
            Field::new("dti", DataType::Decimal128(18, 4), false),
            Field::new("delinq", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["A1", "A2", "A3", "A4"])),
                // A1 & A2 both age=40, same dti=0.42, different income -> different pools!
                Arc::new(Int64Array::from(vec![40, 40, 40, 17])),
                Arc::new(
                    Decimal128Array::from(vec![9_000_000, 4_000_000, 4_000_000, 9_000_000])
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
                Arc::new(
                    Decimal128Array::from(vec![4200, 4200, 2500, 1000])
                        .with_precision_and_scale(18, 4)
                        .unwrap(),
                ),
                Arc::new(Int64Array::from(vec![0, 0, 0, 0])),
            ],
        )
        .unwrap();

        let tr = |state: &str, when: &str, target: &str, score_delta: i64| {
            FsmTransitionSpec {
                state: state.to_string(),
                when: when.to_string(),
                target: target.to_string(),
                score_delta,
                reason: String::new(),
            }
        };
        let cfg = FsmConfig {
            initial_state: "START".to_string(),
            pools: vec![
                "POOL_PLATINUM".to_string(),
                "POOL_STANDARD".to_string(),
                "POOL_REVIEW".to_string(),
                "POOL_DECLINE".to_string(),
            ],
            base_score: 450,
            pool_col: "pool".to_string(),
            score_col: "score".to_string(),
            path_col: "_decision_path".to_string(),
            reasons_col: None,
            max_steps: 32,
            transitions: vec![
                tr("START", "age < 18 OR delinq >= 2", "POOL_DECLINE", 0),
                tr("START", "age >= 35 AND age < 55", "PRIME_INC", 65),
                tr("START", "OTHERWISE", "POOL_REVIEW", 0),
                tr("PRIME_INC", "income >= 80000", "AFFLUENT_DTI", 130),
                tr("PRIME_INC", "OTHERWISE", "STD_DTI", 80),
                tr("AFFLUENT_DTI", "dti < 0.50 AND $score >= 600", "POOL_PLATINUM", 90),
                tr("AFFLUENT_DTI", "OTHERWISE", "POOL_REVIEW", -20),
                tr("STD_DTI", "dti < 0.35", "POOL_STANDARD", 60),
                tr("STD_DTI", "OTHERWISE", "POOL_REVIEW", -20),
            ],
        };

        let out = execute_decision_fsm(&[batch], &cfg).unwrap();
        assert!(out[0].column_by_name("_reasons").is_none());
        let pools = out[0]
            .column_by_name("pool")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let scores = out[0]
            .column_by_name("score")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let paths = out[0]
            .column_by_name("_decision_path")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        assert_eq!(pools.value(0), "POOL_PLATINUM");
        assert_eq!(scores.value(0), 450 + 65 + 130 + 90);
        assert_eq!(paths.value(0), "START -> PRIME_INC -> AFFLUENT_DTI -> POOL_PLATINUM");

        assert_eq!(pools.value(1), "POOL_REVIEW");
        assert_eq!(paths.value(1), "START -> PRIME_INC -> STD_DTI -> POOL_REVIEW");

        assert_eq!(pools.value(2), "POOL_STANDARD");
        assert_eq!(pools.value(3), "POOL_DECLINE");
        assert_eq!(paths.value(3), "START -> POOL_DECLINE"); // knocked out in 1 step!
    }

    #[test]
    fn waterfall_multipass_collateral_priority_haircut_cap_and_prorata_conservation() {
        // Two independent collateral groups:
        // Group 1: C1 (avail 100.00) + C2 (avail 100.00) covering E1 (100.00), E2 (60.00), E3 (60.00)
        //   Pass 1 (lien_rank="1", priority by rw_saving DESC):
        //     - C1 -> E1: eff=0.8000, cap=50.00 => covers 50.00, uses 62.50 of C1 (rem C1=37.50, rem E1=50.00)
        //     - C1 -> E2: eff=1.0000, no cap    => covers 37.50, uses 37.50 of C1 (rem C1=0.00, rem E2=22.50)
        //   Pass 2 (lien_rank="2", pro_rata water-filling from C2=100.00 to E1(rem 50), E2(rem 22.50), E3(rem 60)):
        //     - Equal weights (1:1:1) on 100.00:
        //       Round 1: shares 33.34, 33.33, 33.33 => E2 caps at 22.50 (10.83 overflow stays in C2!)
        //       Round 2: C2 rem 10.83 split 1:1 between E1 & E3 => 5.42 & 5.41 => E1 total 38.76, E3 total 38.74, C2 rem 0.00!
        // Group 2 (disjoint): C9 (50.00) -> E9 (80.00) => covers 50.00, E9 rem 30.00, C9 rem 0.00
        let supply_schema = Arc::new(Schema::new(vec![
            Field::new("col_id", DataType::Utf8, false),
            Field::new("avail_amt", DataType::Decimal128(18, 2), false),
        ]));
        let supply_batch = RecordBatch::try_new(
            supply_schema,
            vec![
                Arc::new(StringArray::from(vec!["C1", "C2", "C9"])),
                Arc::new(
                    Decimal128Array::from(vec![100_00_i128, 100_00, 50_00])
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
            ],
        )
        .unwrap();

        let demand_schema = Arc::new(Schema::new(vec![
            Field::new("exp_id", DataType::Utf8, false),
            Field::new("exp_amt", DataType::Decimal128(18, 2), false),
        ]));
        let demand_batch = RecordBatch::try_new(
            demand_schema,
            vec![
                Arc::new(StringArray::from(vec!["E1", "E2", "E3", "E9"])),
                Arc::new(
                    Decimal128Array::from(vec![100_00_i128, 60_00, 60_00, 80_00])
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
            ],
        )
        .unwrap();

        let link_schema = Arc::new(Schema::new(vec![
            Field::new("col_id", DataType::Utf8, false),
            Field::new("exp_id", DataType::Utf8, false),
            Field::new("lien_rank", DataType::Utf8, false),
            Field::new("rw_saving", DataType::Int64, false),
            Field::new("efficiency", DataType::Utf8, false),
            Field::new("link_cap", DataType::Utf8, true),
            Field::new("weight", DataType::Utf8, true),
        ]));
        let link_batch = RecordBatch::try_new(
            link_schema,
            vec![
                Arc::new(StringArray::from(vec!["C1", "C1", "C2", "C2", "C2", "C9"])),
                Arc::new(StringArray::from(vec!["E1", "E2", "E1", "E2", "E3", "E9"])),
                Arc::new(StringArray::from(vec!["1", "1", "2", "2", "2", "1"])),
                Arc::new(Int64Array::from(vec![100, 50, 10, 10, 10, 100])),
                Arc::new(StringArray::from(vec![
                    "0.8000", "1.0000", "1.0000", "1.0000", "1.0000", "1.0000",
                ])),
                Arc::new(StringArray::from(vec![
                    Some("50.00"),
                    None,
                    None,
                    None,
                    None,
                    None,
                ])),
                Arc::new(StringArray::from(vec![
                    None,
                    None,
                    Some("1.0000"),
                    Some("1.0000"),
                    Some("1.0000"),
                    None,
                ])),
            ],
        )
        .unwrap();

        let cfg = WaterfallConfig {
            max_threads: None,
            supply_key: "col_id".into(),
            supply_amt: "avail_amt".into(),
            demand_key: "exp_id".into(),
            demand_amt: "exp_amt".into(),
            link_supply_key: "col_id".into(),
            link_demand_key: "exp_id".into(),
            link_cap_col: Some("link_cap".into()),
            link_eff_col: Some("efficiency".into()),
            link_weight_col: Some("weight".into()),
            link_pass_col: Some("lien_rank".into()),
            scale: 2,
            passes: vec![
                WaterfallPassSpec {
                    name: "tier1_first_charge".into(),
                    mode: WaterfallMode::Priority,
                    filter_value: Some("1".into()),
                    order_by: vec![WaterfallOrderSpec {
                        col: "rw_saving".into(),
                        desc: true,
                    }],
                    max_rounds: 32,
                },
                WaterfallPassSpec {
                    name: "tier2_prorata".into(),
                    mode: WaterfallMode::ProRata,
                    filter_value: Some("2".into()),
                    order_by: Vec::new(),
                    max_rounds: 16,
                },
            ],
        };

        let out = execute_waterfall(&[supply_batch], &[demand_batch], &[link_batch], &cfg).unwrap();
        let alloc = &out.allocations[0];
        let d_res = &out.demand_residuals[0];
        let s_res = &out.supply_residuals[0];

        assert_eq!(alloc.num_rows(), 6);

        // Verify two distinct connected component groups (`GRP_E1` and `GRP_E9`).
        let d_gids = d_res
            .column_by_name("group_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let d_keys = d_res
            .column_by_name("exp_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let d_orig = d_res
            .column_by_name("orig_amt")
            .unwrap()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let d_cov = d_res
            .column_by_name("covered_amt")
            .unwrap()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let d_rem = d_res
            .column_by_name("remaining_amt")
            .unwrap()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();

        let mut d_map: HashMap<&str, (&str, i128, i128, i128)> = HashMap::new();
        for i in 0..d_res.num_rows() {
            assert_eq!(d_cov.value(i) + d_rem.value(i), d_orig.value(i));
            d_map.insert(
                d_keys.value(i),
                (d_gids.value(i), d_orig.value(i), d_cov.value(i), d_rem.value(i)),
            );
        }
        assert_eq!(d_map["E1"].0, "GRP_E1");
        assert_eq!(d_map["E2"].0, "GRP_E1");
        assert_eq!(d_map["E3"].0, "GRP_E1");
        assert_eq!(d_map["E9"].0, "GRP_E9");

        // Exact cent checks:
        assert_eq!(d_map["E1"].2, 88_76); // 50.00 (tier1) + 38.76 (tier2 water-fill)
        assert_eq!(d_map["E2"].2, 60_00); // 37.50 (tier1) + 22.50 (tier2 capped) -> fully covered!
        assert_eq!(d_map["E2"].3, 0);
        assert_eq!(d_map["E3"].2, 38_74); // 38.74 (tier2 water-fill)
        assert_eq!(d_map["E9"].2, 50_00);
        assert_eq!(d_map["E9"].3, 30_00);

        // Verify 100% supply conservation to the exact cent.
        let s_orig = s_res
            .column_by_name("orig_amt")
            .unwrap()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let s_used = s_res
            .column_by_name("used_amt")
            .unwrap()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let s_rem = s_res
            .column_by_name("remaining_amt")
            .unwrap()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        for i in 0..s_res.num_rows() {
            assert_eq!(s_used.value(i) + s_rem.value(i), s_orig.value(i));
            assert_eq!(s_rem.value(i), 0); // all 3 collaterals completely allocated!
        }
    }
}
