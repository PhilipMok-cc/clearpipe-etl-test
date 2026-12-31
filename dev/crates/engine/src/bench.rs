use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;
use datafusion::arrow::array::{
    Array, Decimal128Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::MemTable;
use datafusion::prelude::ParquetReadOptions;
use operators::{
    collect_audit_stats, execute_decision_fsm, execute_range_lookup, execute_waterfall,
    prepare_build_side, split_batch_by_port_id, AdaptiveJoinStrategy, Cardinality, FsmConfig,
    FsmTransitionSpec, MissPolicy, OverlapPolicy, RangeLookupConfig, RangeMode, ViolationPolicy,
    WaterfallConfig, WaterfallMode, WaterfallOrderSpec, WaterfallPassSpec,
};

use crate::runner::{build_session_context, EngineConfig};

#[derive(Debug, Clone)]
pub struct BenchReport {
    pub rows: usize,
    pub input_mb: f64,
    pub elapsed_ms: u128,
    pub rows_per_sec: f64,
    pub mb_per_sec: f64,
    pub join_strategy: AdaptiveJoinStrategy,
    pub valid_rows: u64,
    pub reject_rows: u64,
    pub reconciled: bool,
}

/// Generate synthetic banking Parquet files and benchmark the full Phase 1 pipeline:
/// Parquet Scan -> Cardinality Join -> Range Lookup -> Single-Scan Valid/Reject Split -> Parquet Sink -> Reconciliation.
pub async fn run_synthetic_benchmark(
    work_dir: &Path,
    rows: usize,
    mem_limit_mb: usize,
) -> Result<BenchReport> {
    fs::create_dir_all(work_dir)?;
    let txn_path = work_dir.join("txn.parquet");
    let cust_path = work_dir.join("cust.parquet");
    let fx_path = work_dir.join("fx.parquet");
    let out_valid = work_dir.join("valid.parquet");
    let out_reject = work_dir.join("reject.parquet");

    let gen_ctx = build_session_context(&EngineConfig {
        memory_limit_mb: mem_limit_mb,
        ..Default::default()
    })?;

    // 1. Generate 50,000 customer rows.
    let cust_rows = 50_000usize;
    let cust_ids: Vec<String> = (0..cust_rows).map(|i| format!("C{i:06}")).collect();
    let cust_tiers: Vec<&str> = (0..cust_rows)
        .map(|i| if i % 5 == 0 { "PREMIER" } else { "RETAIL" })
        .collect();
    let cust_schema = Arc::new(Schema::new(vec![
        Field::new("cust_id", DataType::Utf8, false),
        Field::new("cust_tier", DataType::Utf8, false),
    ]));
    let cust_batch = RecordBatch::try_new(
        cust_schema.clone(),
        vec![
            Arc::new(StringArray::from(cust_ids)),
            Arc::new(StringArray::from(cust_tiers)),
        ],
    )?;
    gen_ctx
        .read_batch(cust_batch)?
        .write_parquet(
            cust_path.to_str().unwrap(),
            DataFrameWriteOptions::new(),
            None,
        )
        .await?;

    // 2. Generate 200 non-overlapping FX interval rows across 4 currencies.
    let ccys = ["HKD", "USD", "CNY", "JPY"];
    let base_ts = 1_766_448_000_000_000i64; // 2025-12-23 00:00:00 UTC in micros
    let day_us = 86_400_000_000i64;
    let mut fx_ccy = Vec::new();
    let mut fx_from = Vec::new();
    let mut fx_to = Vec::new();
    let mut fx_rate = Vec::new();
    for (ci, ccy) in ccys.iter().enumerate() {
        for d in 0..50i64 {
            fx_ccy.push(*ccy);
            fx_from.push(base_ts + d * day_us);
            fx_to.push(base_ts + (d + 1) * day_us);
            let r = match ci {
                0 => 1_000_000i128,
                1 => 7_780_000i128 + (d as i128) * 100,
                2 => 1_080_000i128 + (d as i128) * 50,
                _ => 52_000i128,
            };
            fx_rate.push(r);
        }
    }
    let fx_schema = Arc::new(Schema::new(vec![
        Field::new("currency", DataType::Utf8, false),
        Field::new("eff_from", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("eff_to", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("fx_rate", DataType::Decimal128(18, 6), false),
    ]));
    let fx_batch = RecordBatch::try_new(
        fx_schema,
        vec![
            Arc::new(StringArray::from(fx_ccy)),
            Arc::new(TimestampMicrosecondArray::from(fx_from)),
            Arc::new(TimestampMicrosecondArray::from(fx_to)),
            Arc::new(Decimal128Array::from(fx_rate).with_precision_and_scale(18, 6)?),
        ],
    )?;
    gen_ctx
        .read_batch(fx_batch)?
        .write_parquet(
            fx_path.to_str().unwrap(),
            DataFrameWriteOptions::new(),
            None,
        )
        .await?;

    // 3. Generate `rows` synthetic transaction rows in 250K-row chunks.
    let chunk_size = 250_000usize;
    let txn_schema = Arc::new(Schema::new(vec![
        Field::new("txn_id", DataType::Int64, false),
        Field::new("cust_id", DataType::Utf8, false),
        Field::new("amount", DataType::Decimal128(18, 2), false),
        Field::new("currency", DataType::Utf8, false),
        Field::new("txn_ts", DataType::Timestamp(TimeUnit::Microsecond, None), false),
    ]));
    let mut txn_chunks = Vec::new();
    let mut created = 0usize;
    while created < rows {
        let n = chunk_size.min(rows - created);
        let mut ids = Vec::with_capacity(n);
        let mut cids = Vec::with_capacity(n);
        let mut amts = Vec::with_capacity(n);
        let mut ccy_v = Vec::with_capacity(n);
        let mut ts_v = Vec::with_capacity(n);
        for j in 0..n {
            let g = created + j;
            ids.push(g as i64);
            cids.push(format!("C{:06}", g % cust_rows));
            let raw_amt = if g % 25 == 0 { -1000i128 } else { ((g % 100_000) as i128 + 100) * 100 };
            amts.push(raw_amt);
            ccy_v.push(ccys[g % 4]);
            ts_v.push(base_ts + ((g as i64) % 50) * day_us + 36_000_000_000);
        }
        txn_chunks.push(RecordBatch::try_new(
            Arc::clone(&txn_schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(cids)),
                Arc::new(Decimal128Array::from(amts).with_precision_and_scale(18, 2)?),
                Arc::new(StringArray::from(ccy_v)),
                Arc::new(TimestampMicrosecondArray::from(ts_v)),
            ],
        )?);
        created += n;
    }
    let mem = MemTable::try_new(txn_schema, vec![txn_chunks])?;
    gen_ctx.register_table("_gen_txn", Arc::new(mem))?;
    gen_ctx
        .table("_gen_txn")
        .await?
        .write_parquet(
            txn_path.to_str().unwrap(),
            DataFrameWriteOptions::new(),
            None,
        )
        .await?;

    let input_bytes = dir_or_file_size(&txn_path) + dir_or_file_size(&cust_path) + dir_or_file_size(&fx_path);
    let input_mb = input_bytes as f64 / (1024.0 * 1024.0);

    // 4. Time the full Phase 1 execution under FairSpillPool(mem_limit_mb).
    let started = Instant::now();
    let cfg = EngineConfig {
        memory_limit_mb: mem_limit_mb,
        ..Default::default()
    };
    let ctx = build_session_context(&cfg)?;
    ctx.register_parquet("src_txn", txn_path.to_str().unwrap(), ParquetReadOptions::default()).await?;
    ctx.register_parquet("lkp_cust", cust_path.to_str().unwrap(), ParquetReadOptions::default()).await?;
    ctx.register_parquet("dim_fx", fx_path.to_str().unwrap(), ParquetReadOptions::default()).await?;

    // Build-First cardinality check.
    let cust_batches = ctx.table("lkp_cust").await?.collect().await?;
    let prep = prepare_build_side(
        &cust_batches,
        &["cust_id".to_string()],
        Cardinality::ManyToOne,
        ViolationPolicy::FailJob,
        cfg.broadcast_threshold_mb * 1024 * 1024,
    )?;

    // Join.
    let joined_batches = ctx
        .sql("SELECT t.txn_id, t.cust_id, t.amount, t.currency, t.txn_ts, COALESCE(c.cust_tier, 'UNKNOWN') AS cust_tier FROM src_txn t LEFT JOIN lkp_cust c ON t.cust_id = c.cust_id")
        .await?
        .collect()
        .await?;

    // Range Lookup.
    let fx_batches = ctx.table("dim_fx").await?.collect().await?;
    let (ranged, _) = execute_range_lookup(
        &joined_batches,
        &fx_batches,
        &RangeLookupConfig {
            eq_keys: vec!["currency".to_string()],
            mode: RangeMode::Interval,
            probe_col: "txn_ts".to_string(),
            range_from: "eff_from".to_string(),
            range_to: Some("eff_to".to_string()),
            inclusive_to: false,
            non_overlapping: true,
            on_overlap: OverlapPolicy::FailJob,
            on_miss: MissPolicy::NullFill,
            select: vec!["fx_rate".to_string()],
        },
    )?;
    let ranged_schema = ranged[0].schema();
    ctx.register_table("_ranged", Arc::new(MemTable::try_new(ranged_schema, vec![ranged])?))?;

    // Single-Scan valid/reject classification + split.
    let classified = ctx
        .sql("SELECT *, ROUND_HALF_UP(amount * fx_rate, 2) AS amt_hkd, CASE WHEN amount > 0 AND currency IN ('HKD','USD','CNY') THEN CAST(0 AS BIGINT) ELSE CAST(1 AS BIGINT) END AS _port_id FROM _ranged")
        .await?
        .collect()
        .await?;
    let port_idx = classified[0].schema().index_of("_port_id")?;
    let mut valid_b = Vec::new();
    let mut reject_b = Vec::new();
    for b in &classified {
        let parts = split_batch_by_port_id(b, port_idx, 2)?;
        if let Some(v) = parts[0].clone() {
            valid_b.push(v);
        }
        if let Some(r) = parts[1].clone() {
            reject_b.push(r);
        }
    }

    let valid_st = collect_audit_stats(&valid_b, Some("currency"), Some("amount"), 2);
    let reject_st = collect_audit_stats(&reject_b, Some("currency"), Some("amount"), 2);
    let reconciled = valid_st.row_count + reject_st.row_count == rows as u64;

    if let Some(first) = valid_b.first() {
        let sc = first.schema();
        ctx.register_table("_out_valid", Arc::new(MemTable::try_new(sc, vec![valid_b])?))?;
        ctx.table("_out_valid")
            .await?
            .write_parquet(out_valid.to_str().unwrap(), DataFrameWriteOptions::new(), None)
            .await?;
    }
    if let Some(first) = reject_b.first() {
        let sc = first.schema();
        ctx.register_table("_out_reject", Arc::new(MemTable::try_new(sc, vec![reject_b])?))?;
        ctx.table("_out_reject")
            .await?
            .write_parquet(out_reject.to_str().unwrap(), DataFrameWriteOptions::new(), None)
            .await?;
    }

    let elapsed = started.elapsed();
    let secs = elapsed.as_secs_f64().max(0.000_001);

    Ok(BenchReport {
        rows,
        input_mb,
        elapsed_ms: elapsed.as_millis(),
        rows_per_sec: rows as f64 / secs,
        mb_per_sec: input_mb / secs,
        join_strategy: prep.strategy,
        valid_rows: valid_st.row_count,
        reject_rows: reject_st.row_count,
        reconciled,
    })
}

fn dir_or_file_size(p: &Path) -> u64 {
    if p.is_file() {
        return fs::metadata(p).map(|m| m.len()).unwrap_or(0);
    }
    let mut total = 0;
    if let Ok(rd) = fs::read_dir(p) {
        for e in rd.flatten() {
            total += dir_or_file_size(&e.path());
        }
    }
    total
}

#[derive(Debug, Clone)]
pub struct FsmBenchReport {
    pub rows: usize,
    pub fsm_elapsed_ms: u128,
    pub fsm_rows_per_sec: f64,
    pub longtable_elapsed_ms: u128,
    pub longtable_rows_per_sec: f64,
    pub speedup: f64,
    pub fsm_pools: HashMap<String, usize>,
}

/// Side-by-side benchmark comparing:
/// - Method A: Native single-pass `execute_decision_fsm` (zero Unpivot, zero `GROUP BY`)
/// - Method B: Long-table `UNION ALL` Unpivot (4x rows) -> `execute_range_lookup` -> SQL `GROUP BY`
pub async fn run_fsm_vs_longtable_benchmark(
    rows: usize,
    mem_limit_mb: usize,
) -> Result<FsmBenchReport> {
    let batch_size = 65_536usize;
    let wide_schema = Arc::new(Schema::new(vec![
        Field::new("app_id", DataType::Int64, false),
        Field::new("age", DataType::Int64, false),
        Field::new("monthly_income_hkd", DataType::Decimal128(18, 2), false),
        Field::new("dti_ratio", DataType::Decimal128(18, 4), false),
        Field::new("delinq_12m_cnt", DataType::Int64, false),
    ]));

    let mut wide_batches = Vec::new();
    let mut remaining = rows;
    let mut next_id = 0i64;
    while remaining > 0 {
        let n = remaining.min(batch_size);
        let mut ids = Vec::with_capacity(n);
        let mut ages = Vec::with_capacity(n);
        let mut incs = Vec::with_capacity(n);
        let mut dtis = Vec::with_capacity(n);
        let mut delinqs = Vec::with_capacity(n);
        for i in 0..n {
            let k = (next_id + i as i64) as usize;
            ids.push(next_id + i as i64);
            ages.push(16 + (k % 55) as i64);
            incs.push(((12_000 + (k % 120) * 1_000) as i128) * 100);
            dtis.push((1_000 + (k % 7_500)) as i128);
            delinqs.push((k % 10 == 0) as i64 * (1 + (k % 2) as i64));
        }
        next_id += n as i64;
        remaining -= n;
        wide_batches.push(RecordBatch::try_new(
            wide_schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(ages)),
                Arc::new(Decimal128Array::from(incs).with_precision_and_scale(18, 2)?),
                Arc::new(Decimal128Array::from(dtis).with_precision_and_scale(18, 4)?),
                Arc::new(Int64Array::from(delinqs)),
            ],
        )?);
    }

    // Method A: Native single-pass DecisionFsmExec.
    let tr = |state: &str, when: &str, target: &str, score_delta: i64| {
        FsmTransitionSpec {
            state: state.to_string(),
            when: when.to_string(),
            target: target.to_string(),
            score_delta,
            reason: String::new(),
        }
    };
    let fsm_cfg = FsmConfig {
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
            tr("START", "age < 18 OR delinq_12m_cnt >= 2", "POOL_DECLINE", 0),
            tr("START", "age < 25", "YOUNG_INC", 20),
            tr("START", "age < 55", "PRIME_INC", 65),
            tr("START", "OTHERWISE", "SENIOR_INC", 50),
            tr("YOUNG_INC", "monthly_income_hkd >= 30000", "STD_DTI", 70),
            tr("YOUNG_INC", "OTHERWISE", "POOL_REVIEW", 20),
            tr("PRIME_INC", "monthly_income_hkd >= 80000", "AFFLUENT_DTI", 130),
            tr("PRIME_INC", "monthly_income_hkd >= 30000", "STD_DTI", 80),
            tr("PRIME_INC", "OTHERWISE", "POOL_REVIEW", 20),
            tr("SENIOR_INC", "monthly_income_hkd >= 50000", "AFFLUENT_DTI", 95),
            tr("SENIOR_INC", "OTHERWISE", "STD_DTI", 55),
            tr("AFFLUENT_DTI", "dti_ratio < 0.50", "POOL_PLATINUM", 90),
            tr("AFFLUENT_DTI", "OTHERWISE", "POOL_REVIEW", -20),
            tr("STD_DTI", "dti_ratio < 0.35", "POOL_STANDARD", 60),
            tr("STD_DTI", "OTHERWISE", "POOL_REVIEW", -20),
        ],
    };

    let t_fsm = Instant::now();
    let fsm_out = execute_decision_fsm(&wide_batches, &fsm_cfg)?;
    let fsm_elapsed = t_fsm.elapsed();
    let mut fsm_pools: HashMap<String, usize> = HashMap::new();
    for b in &fsm_out {
        let pcol = b
            .column_by_name("pool")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for r in 0..pcol.len() {
            *fsm_pools.entry(pcol.value(r).to_string()).or_insert(0) += 1;
        }
    }
    drop(fsm_out);

    // Method B: Long-table UNION ALL Unpivot -> range lookup -> SQL GROUP BY.
    let bins_schema = Arc::new(Schema::new(vec![
        Field::new("feature_name", DataType::Utf8, false),
        Field::new("min_val", DataType::Decimal128(18, 4), false),
        Field::new("max_val", DataType::Decimal128(18, 4), false),
        Field::new("points", DataType::Int64, false),
    ]));
    let bins_batch = RecordBatch::try_new(
        bins_schema,
        vec![
            Arc::new(StringArray::from(vec![
                "age", "age", "age", "age",
                "monthly_income_hkd", "monthly_income_hkd", "monthly_income_hkd", "monthly_income_hkd",
                "dti_ratio", "dti_ratio", "dti_ratio", "dti_ratio",
                "delinq_12m_cnt", "delinq_12m_cnt", "delinq_12m_cnt",
            ])),
            Arc::new(
                Decimal128Array::from(vec![
                    0, 250_000, 350_000, 550_000,
                    0, 150_000_000, 350_000_000, 800_000_000,
                    0, 3_000, 5_000, 7_000,
                    0, 10_000, 20_000,
                ])
                .with_precision_and_scale(18, 4)?,
            ),
            Arc::new(
                Decimal128Array::from(vec![
                    250_000, 350_000, 550_000, 2_000_000,
                    150_000_000, 350_000_000, 800_000_000, 10_000_000_000,
                    3_000, 5_000, 7_000, 100_000,
                    10_000, 20_000, 990_000,
                ])
                .with_precision_and_scale(18, 4)?,
            ),
            Arc::new(Int64Array::from(vec![
                20, 45, 65, 50,
                15, 55, 95, 130,
                90, 45, -20, -80,
                60, -30, -120,
            ])),
        ],
    )?;

    let ctx = crate::runner::build_session_context(&crate::runner::EngineConfig {
        memory_limit_mb: mem_limit_mb,
        ..Default::default()
    })?;
    ctx.register_table("apps", Arc::new(MemTable::try_new(wide_schema, vec![wide_batches])?))?;

    let t_long = Instant::now();
    let long_batches = ctx
        .sql(
            "SELECT app_id, 'age' AS feature_name, CAST(age AS DECIMAL(18, 4)) AS feature_val FROM apps \
             UNION ALL SELECT app_id, 'monthly_income_hkd', CAST(monthly_income_hkd AS DECIMAL(18, 4)) FROM apps \
             UNION ALL SELECT app_id, 'dti_ratio', CAST(dti_ratio AS DECIMAL(18, 4)) FROM apps \
             UNION ALL SELECT app_id, 'delinq_12m_cnt', CAST(delinq_12m_cnt AS DECIMAL(18, 4)) FROM apps",
        )
        .await?
        .collect()
        .await?;
    let (matched, _) = execute_range_lookup(
        &long_batches,
        &[bins_batch],
        &RangeLookupConfig {
            eq_keys: vec!["feature_name".to_string()],
            mode: RangeMode::Interval,
            probe_col: "feature_val".to_string(),
            range_from: "min_val".to_string(),
            range_to: Some("max_val".to_string()),
            inclusive_to: false,
            non_overlapping: true,
            on_overlap: OverlapPolicy::FailJob,
            on_miss: MissPolicy::NullFill,
            select: vec!["points".to_string()],
        },
    )?;
    let m_schema = matched[0].schema();
    ctx.register_table("scored_long", Arc::new(MemTable::try_new(m_schema, vec![matched])?))?;
    let _agg = ctx
        .sql("SELECT app_id, 450 + SUM(COALESCE(points, 0)) AS total_score FROM scored_long GROUP BY app_id")
        .await?
        .collect()
        .await?;
    let long_elapsed = t_long.elapsed();

    let fsm_secs = fsm_elapsed.as_secs_f64().max(0.000_001);
    let long_secs = long_elapsed.as_secs_f64().max(0.000_001);

    Ok(FsmBenchReport {
        rows,
        fsm_elapsed_ms: fsm_elapsed.as_millis(),
        fsm_rows_per_sec: rows as f64 / fsm_secs,
        longtable_elapsed_ms: long_elapsed.as_millis(),
        longtable_rows_per_sec: rows as f64 / long_secs,
        speedup: long_secs / fsm_secs,
        fsm_pools,
    })
}

#[derive(Debug, Clone)]
pub struct WaterfallBenchReport {
    pub groups: usize,
    pub supplies: usize,
    pub demands: usize,
    pub links: usize,
    pub alloc_rows: usize,
    pub elapsed_ms: u128,
    pub links_per_sec: f64,
    pub groups_per_sec: f64,
    pub conserved: bool,
}

/// Benchmark multi-pass banking collateral allocation (`transform.waterfall`):
/// Each group has 2 collaterals x 3 loans x 5 pledge links (Pass 1 priority w/ haircut+cap,
/// Pass 2 pro-rata water-filling w/ overflow + exact cent conservation).
/// Default `groups = 200_000` => 400K collaterals, 600K loans, 1,000,000 pledge links.
pub fn run_waterfall_benchmark(groups: usize) -> Result<WaterfallBenchReport> {
    let n_supplies = groups * 2;
    let n_demands = groups * 3;
    let n_links = groups * 5;

    let mut s_keys = Vec::with_capacity(n_supplies);
    let mut s_amts = Vec::with_capacity(n_supplies);
    for g in 0..groups {
        s_keys.push(format!("C{g:07}_1"));
        s_amts.push(100_000_00_i128);
        s_keys.push(format!("C{g:07}_2"));
        s_amts.push(100_000_00_i128);
    }
    let supply_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("col_id", DataType::Utf8, false),
            Field::new("avail_amt", DataType::Decimal128(18, 2), false),
        ])),
        vec![
            Arc::new(StringArray::from(s_keys)),
            Arc::new(Decimal128Array::from(s_amts).with_precision_and_scale(18, 2)?),
        ],
    )?;

    let mut d_keys = Vec::with_capacity(n_demands);
    let mut d_amts = Vec::with_capacity(n_demands);
    for g in 0..groups {
        d_keys.push(format!("L{g:07}_1"));
        d_amts.push(100_000_00_i128);
        d_keys.push(format!("L{g:07}_2"));
        d_amts.push(60_000_00_i128);
        d_keys.push(format!("L{g:07}_3"));
        d_amts.push(60_000_00_i128);
    }
    let demand_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("exp_id", DataType::Utf8, false),
            Field::new("exp_amt", DataType::Decimal128(18, 2), false),
        ])),
        vec![
            Arc::new(StringArray::from(d_keys)),
            Arc::new(Decimal128Array::from(d_amts).with_precision_and_scale(18, 2)?),
        ],
    )?;

    let mut l_sk = Vec::with_capacity(n_links);
    let mut l_dk = Vec::with_capacity(n_links);
    let mut l_rank = Vec::with_capacity(n_links);
    let mut l_rw = Vec::with_capacity(n_links);
    let mut l_eff = Vec::with_capacity(n_links);
    let mut l_cap = Vec::with_capacity(n_links);
    let mut l_wt = Vec::with_capacity(n_links);

    for g in 0..groups {
        let c1 = format!("C{g:07}_1");
        let c2 = format!("C{g:07}_2");
        let e1 = format!("L{g:07}_1");
        let e2 = format!("L{g:07}_2");
        let e3 = format!("L{g:07}_3");

        // Tier 1: C1 -> E1 (haircut 0.80, cap 50k), C1 -> E2 (eff 1.00)
        l_sk.push(c1.clone());
        l_dk.push(e1.clone());
        l_rank.push("1");
        l_rw.push(100i64);
        l_eff.push(8_000i128);
        l_cap.push(Some(50_000_00i128));
        l_wt.push(None);

        l_sk.push(c1);
        l_dk.push(e2.clone());
        l_rank.push("1");
        l_rw.push(50i64);
        l_eff.push(10_000i128);
        l_cap.push(None);
        l_wt.push(None);

        // Tier 2: C2 -> E1, E2, E3 (pro-rata water-filling)
        for ek in [e1, e2, e3] {
            l_sk.push(c2.clone());
            l_dk.push(ek);
            l_rank.push("2");
            l_rw.push(20i64);
            l_eff.push(10_000i128);
            l_cap.push(None);
            l_wt.push(Some(10_000i128));
        }
    }

    let link_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("col_id", DataType::Utf8, false),
            Field::new("exp_id", DataType::Utf8, false),
            Field::new("lien_rank", DataType::Utf8, false),
            Field::new("rw_saving", DataType::Int64, false),
            Field::new("efficiency", DataType::Decimal128(18, 4), false),
            Field::new("link_cap", DataType::Decimal128(18, 2), true),
            Field::new("weight", DataType::Decimal128(18, 4), true),
        ])),
        vec![
            Arc::new(StringArray::from(l_sk)),
            Arc::new(StringArray::from(l_dk)),
            Arc::new(StringArray::from(l_rank)),
            Arc::new(Int64Array::from(l_rw)),
            Arc::new(Decimal128Array::from(l_eff).with_precision_and_scale(18, 4)?),
            Arc::new(Decimal128Array::from(l_cap).with_precision_and_scale(18, 2)?),
            Arc::new(Decimal128Array::from(l_wt).with_precision_and_scale(18, 4)?),
        ],
    )?;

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
                name: "tier2_second_charge".into(),
                mode: WaterfallMode::ProRata,
                filter_value: Some("2".into()),
                order_by: Vec::new(),
                max_rounds: 16,
            },
        ],
    };

    let t0 = Instant::now();
    let out = execute_waterfall(&[supply_batch], &[demand_batch], &[link_batch], &cfg)?;
    let elapsed = t0.elapsed();

    let alloc_rows = out.allocations.iter().map(|b| b.num_rows()).sum();

    // Verify 100% cent-exact conservation across every supply & demand row.
    let mut conserved = true;
    for b in &out.demand_residuals {
        let orig = b.column_by_name("orig_amt").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
        let cov = b.column_by_name("covered_amt").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
        let rem = b.column_by_name("remaining_amt").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
        for i in 0..b.num_rows() {
            if cov.value(i) + rem.value(i) != orig.value(i) {
                conserved = false;
                break;
            }
        }
    }
    for b in &out.supply_residuals {
        let orig = b.column_by_name("orig_amt").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
        let used = b.column_by_name("used_amt").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
        let rem = b.column_by_name("remaining_amt").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
        for i in 0..b.num_rows() {
            if used.value(i) + rem.value(i) != orig.value(i) {
                conserved = false;
                break;
            }
        }
    }

    let secs = elapsed.as_secs_f64().max(0.000_001);
    Ok(WaterfallBenchReport {
        groups,
        supplies: n_supplies,
        demands: n_demands,
        links: n_links,
        alloc_rows,
        elapsed_ms: elapsed.as_millis(),
        links_per_sec: n_links as f64 / secs,
        groups_per_sec: groups as f64 / secs,
        conserved,
    })
}
