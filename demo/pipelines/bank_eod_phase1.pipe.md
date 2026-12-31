# Phase 1 Bank EOD Batch Pipeline: Error-Proofing Source Reject, Interval FX Rate, Single-Scan Map and Reconciliation Gate

## 1. Pipeline Overview and Data Flow

This is a `.pipe.md` living document verifying the full enterprise-grade ETL Operator for **ClearPipe Phase 1**:
- **Deterministic Output**: `deterministic = true` ensures consistent output every time you rerun.
- **Row-Level Source Reject**: `src_txn` enables `on_parse_error.route_to = "snk_src_reject"`, so malformed amount rows do not interrupt the entire batch, using `_source_file`, `_source_row`, `_raw_line`, and `_reject_reason` for split isolation.
- **Build-First Join Cardinality Contract**: `tr_join_cust` enforces `many_to_one` validation on the customer master file to prevent silent Row Amplification.
- **Native Interval Range Lookup**: `lkp_fx` performs O(M) overlap checks and O(log M) binary searches on the `[eff_from, eff_to)` effective intervals of `sample_fx.csv` without needing Cartesian product SQL.
- **Single-Scan Transform Map**: `tr_map` completes `_port_id` classification and slicing in a single scan, supporting `ROUND_HALF_UP` and the DataStage-compatible function `NullToEmpty`.
- **Production Reconciliation Gate + Two-Phase Staging**: Before all Sinks publish `_manifest.json` via `two_phase_staging`, verify **record count conservation** and **amount conservation by currency** (`tolerance = "0.00"`).

### 1.1 Data Flow Diagram (DAG)

```mermaid
flowchart LR
    src_txn["src_txn<br/>(source.file + reject)"]
    lkp_cust["lkp_cust<br/>(source.file)"]
    src_fx["src_fx<br/>(source.file)"]
    tr_fx_typed["tr_fx_typed<br/>(transform.sql)"]
    tr_join_cust["tr_join_cust<br/>(transform.sql + contract)"]
    lkp_fx["lkp_fx<br/>(transform.lookup)"]
    tr_map["tr_map<br/>(transform.map single-scan)"]
    snk_valid["snk_valid<br/>(sink.file + staging)"]
    snk_reject["snk_reject<br/>(sink.file + staging)"]
    snk_src_reject["snk_src_reject<br/>(sink.file + staging)"]

    src_txn --> tr_join_cust
    lkp_cust --> tr_join_cust
    src_txn -.->|parse error| snk_src_reject
    src_fx --> tr_fx_typed
    tr_join_cust --> lkp_fx
    tr_fx_typed --> lkp_fx
    lkp_fx --> tr_map
    tr_map -->|valid| snk_valid
    tr_map -->|reject| snk_reject
```

### 1.2 Pipeline Configuration and Parameters

~~~~toml pipeline
id = "bank_eod_phase1"
version = "0.2.0"
owner = "dwh-core-team"
deterministic = true
param_sets = ["ps_dwh_storage"]
tags = ["phase1", "banking", "reconciliation", "staging"]

[params]
biz_date   = { type = "date", default = "${sys.today_biz_date}" }
min_amount = { type = "decimal(18, 2)", default = "0.01" }
~~~~

---

## 2. Custom Functions

### 2.1 Customer Risk Tiering (`calc_risk_tier`)

> **Purpose**: Inline expansion into DataFusion SIMD during compilation for zero extra call overhead ｜ **Caller**: `tr_map.valid`

~~~~toml fn
name = "calc_risk_tier"
params = [
  { name = "tier", type = "string" },
  { name = "amt_hkd", type = "decimal(18, 2)" },
  { name = "ccy", type = "string" },
]
returns = "string"
body = '''
  CASE
    WHEN ccy NOT IN ('HKD', 'USD', 'CNY') AND amt_hkd >= 50000 THEN 'HIGH'
    WHEN tier = 'PREMIER' AND amt_hkd < 500000                 THEN 'LOW'
    WHEN amt_hkd >= 1000000                                    THEN 'HIGH'
    ELSE 'MEDIUM'
  END
'''
~~~~

---

## 3. Node Definitions

### 3.1 Read Transaction Details containing dirty data (`src_txn` · `source.file`)

> **Upstream**: External file (`${env.raw_dir}/sample_txn_dirty.csv`) ｜ **Downstream**: `tr_join_cust`, `snk_src_reject` (parse error)

~~~~toml node
id = "src_txn"
type = "source.file"
uri = "${env.raw_dir}/sample_txn_dirty.csv"

[schema]
txn_id   = "string?"
cust_id  = "string! pii"
amount   = "decimal(18, 2)?"
currency = "string?"
txn_ts   = "timestamp!"

[on_parse_error]
route_to = "snk_src_reject"
~~~~

---

### 3.2 Read Customer Master File (`lkp_cust` · `source.file`)

> **Upstream**: External file (`${env.raw_dir}/sample_cust.csv`) ｜ **Downstream**: `tr_join_cust`

~~~~toml node
id = "lkp_cust"
type = "source.file"
uri = "${env.raw_dir}/sample_cust.csv"

[schema]
cust_id   = "string! pii"
cust_tier = "string!"
risk_flag = "boolean!"
~~~~

---

### 3.3 Read Exchange Rate Effective Interval Table (`src_fx` · `source.file`)

> **Upstream**: External file (`${env.raw_dir}/sample_fx.csv`) ｜ **Downstream**: `tr_fx_typed`

~~~~toml node
id = "src_fx"
type = "source.file"
uri = "${env.raw_dir}/sample_fx.csv"

[schema]
currency = "string!"
eff_from = "timestamp!"
eff_to   = "timestamp!"
fx_rate  = "decimal(18, 6)!"
~~~~

---

### 3.4 Exchange Rate Type Normalization (`tr_fx_typed` · `transform.sql`)

> **Upstream**: `src_fx` ｜ **Downstream**: `lkp_fx`

~~~~toml node
id = "tr_fx_typed"
type = "transform.sql"
sql = '''
  SELECT
    currency,
    CAST(eff_from AS TIMESTAMP) AS eff_from,
    CAST(eff_to AS TIMESTAMP) AS eff_to,
    CAST(fx_rate AS DECIMAL(18, 6)) AS fx_rate
  FROM fx
'''

[inputs]
fx = "src_fx"
~~~~

---

### 3.5 Customer Completion and Cardinality Validation (`tr_join_cust` · `transform.sql`)

> **Upstream**: `src_txn`, `lkp_cust` ｜ **Downstream**: `lkp_fx`

~~~~toml node
id = "tr_join_cust"
type = "transform.sql"
sql = '''
  SELECT
    t.txn_id,
    t.cust_id,
    CAST(t.amount AS DECIMAL(18, 2)) AS amount,
    t.currency,
    CAST(t.txn_ts AS TIMESTAMP) AS txn_ts,
    COALESCE(c.cust_tier, 'UNKNOWN') AS cust_tier,
    COALESCE(c.risk_flag, false) AS risk_flag
  FROM main t
  LEFT JOIN c ON t.cust_id = c.cust_id
'''

[inputs]
main = "src_txn"
c = "lkp_cust"

[join_contracts.c]
cardinality = "many_to_one"
on_violation = "fail_job"
keys = ["cust_id"]
~~~~

---

### 3.6 Interval Exchange Rate Lookup (`lkp_fx` · `transform.lookup`)

> **Upstream**: `tr_join_cust` (main), `tr_fx_typed` (ref) ｜ **Downstream**: `tr_map`

~~~~toml node
id = "lkp_fx"
type = "transform.lookup"
main = "tr_join_cust"
ref = "tr_fx_typed"
keys = ["currency"]
select = ["fx_rate"]
on_miss = "null_fill"
[range]
value = "txn_ts"
from = "eff_from"
to = "eff_to"
include_to = false
~~~~

---

### 3.7 Single Scan Transformation and Split (`tr_map` · `transform.map`)

> **Upstream**: `lkp_fx` ｜ **Downstream**: `snk_valid` (valid), `snk_reject` (reject)

~~~~toml node
id = "tr_map"
type = "transform.map"
input = "lkp_fx"
routing = "first_match"

[stage_vars]
sv_amt_hkd = "ROUND_HALF_UP(COALESCE(amount * fx_rate, 0), 2)"

[outputs.valid]
when = "txn_id IS NOT NULL AND amount IS NOT NULL AND currency is NOT NULL AND amount >= $min_amount AND currency IN ('HKD', 'USD', 'CNY') AND fx_rate IS NOT NULL"
unmapped = "drop"

[outputs.reject]
otherwise = true
unmapped = "drop"
~~~~

#### Mapping: `tr_map.valid`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `txn_id` | `string` | `txn_id` | Transaction ID |
| `cust_id` | `string` | `cust_id` | Customer ID (PII) |
| `amount` | `decimal(18, 2)` | `amount` | Original currency amount |
| `currency` | `string` | `currency` | Currency |
| `fx_rate` | `decimal(18, 6)` | `fx_rate` | Matched Interval Exchange Rate |
| `amt_hkd` | `decimal(18, 2)` | `sv_amt_hkd` | Converted HKD Amount (HALF_UP) |
| `txn_ts` | `timestamp` | `txn_ts` | transaction time |
| `cust_tier` | `string` | `cust_tier` | customer tier |
| `risk_tier` | `string` | `calc_risk_tier(cust_tier, sv_amt_hkd, currency)` | risk tier (fn) |

#### Mapping: `tr_map.reject`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `txn_id` | `string` | `nulltoempty(txn_id)` | transaction ID (NullToEmpty) |
| `cust_id` | `string` | `cust_id` | customer ID |
| `amount` | `decimal(18, 2)?` | `amount` | Original currency amount |
| `currency` | `string?` | `currency` | currency |
| `_reject_reason` | `string` | `CASE WHEN txn_id IS NULL OR amount IS NULL OR amount <= 0 THEN 'INVALID_AMOUNT_OR_ID' WHEN currency IS NULL OR currency NOT IN ('HKD','USD','CNY') THEN 'UNSUPPORTED_CURRENCY' WHEN fx_rate IS NULL THEN 'MISSING_FX_RATE' ELSE 'BELOW_MIN_AMT' END` | reject reason |

---

### 3.8 Write valid results table (`snk_valid` · `sink.file`)

> **Upstream**: `tr_map.valid` ｜ **Downstream**: Parquet（`${env.out_dir}/phase1_${param.biz_date}_valid.parquet`，`two_phase_staging`）

~~~~toml node
id = "snk_valid"
type = "sink.file"
input = "tr_map.valid"
uri = "${env.out_dir}/phase1_${param.biz_date}_valid.parquet"
commit_protocol = "two_phase_staging"
~~~~

---

### 3.9 Write business exception isolation table (`snk_reject` · `sink.file`)

> **Upstream**: `tr_map.reject` ｜ **Downstream**: Parquet（`${env.out_dir}/phase1_${param.biz_date}_reject.parquet`，`two_phase_staging`）

~~~~toml node
id = "snk_reject"
type = "sink.file"
input = "tr_map.reject"
uri = "${env.out_dir}/phase1_${param.biz_date}_reject.parquet"
commit_protocol = "two_phase_staging"
~~~~

---

### 3.10 Write file parsing exception table (`snk_src_reject` · `sink.file`)

> **Upstream**: `src_txn.reject` ｜ **Downstream**: Parquet（`${env.out_dir}/phase1_${param.biz_date}_src_reject.parquet`，`two_phase_staging`）

~~~~toml node
id = "snk_src_reject"
type = "sink.file"
input = "src_txn.reject"
uri = "${env.out_dir}/phase1_${param.biz_date}_src_reject.parquet"
commit_protocol = "two_phase_staging"
~~~~

---

### `tra_stage_11` · `transform.sql`

> **Upstream**: (Not connected yet) ｜ **Downstream**: (Not connected yet)

~~~~toml node
id = "tra_stage_11"
type = "transform.sql"
sql = '''
  SELECT *
  FROM main
'''

[inputs]
main = "lkp_fx"
~~~~

---

### `sin_stage_12` · `sink.file`

> **Upstream**: (Not connected) ｜ **Downstream**: CSV output

~~~~toml node
id = "sin_stage_12"
type = "sink.file"
input = "tra_stage_11"
uri = "${env.out_dir}/sin_stage_12.csv"
commit_protocol = "two_phase_staging"
~~~~

## 4. Automated Unit Tests & Reconciliation Contracts (Tests & Contracts)

### 4.1 Test Custom Function (`tc_calc_risk_tier`)

> **Test Objective**: `fn:calc_risk_tier` ｜ **Comparison Mode**: `exact`

~~~~toml test
id = "tc_calc_risk_tier"
target = "fn:calc_risk_tier"
match_mode = "exact"
~~~~

#### Cases: `tc_calc_risk_tier`

| tier | amt_hkd | ccy | expect |
| :--- | ---: | :--- | :--- |
| PREMIER | 100000.00 | HKD | LOW |
| PREMIER | 600000.00 | HKD | MEDIUM |
| RETAIL | 1000000.00 | HKD | HIGH |
| RETAIL | 50000.00 | JPY | HIGH |

---

### 4.2 Test FX Rate Lookup (`tc_lkp_fx`)

> **Test Objective**: `lkp_fx` ｜ **Comparison Mode**: `exact`

~~~~toml test
id = "tc_lkp_fx"
target = "lkp_fx"
match_mode = "exact"
~~~~

#### Input: `tc_lkp_fx.main`

| txn_id | currency | txn_ts |
| :--- | :--- | :--- |
| T001 | HKD | 2026-12-23 10:00:00 |
| T004 | USD | 2026-12-23 10:20:00 |
| T003 | JPY | 2026-12-23 10:10:00 |

#### Input: `tc_lkp_fx.ref`

| currency | eff_from | eff_to | fx_rate |
| :--- | :--- | :--- | ---: |
| HKD | 2026-12-23 00:00:00 | 2026-12-24 00:00:00 | 1.000000 |
| USD | 2026-12-23 00:00:00 | 2026-12-24 00:00:00 | 7.780000 |

#### Expect: `tc_lkp_fx.main`

| txn_id | currency | txn_ts | fx_rate |
| :--- | :--- | :--- | ---: |
| T001 | HKD | 2026-12-23 10:00:00 | 1.000000 |
| T004 | USD | 2026-12-23 10:20:00 | 7.780000 |
| T003 | JPY | 2026-12-23 10:10:00 | NULL |

---

### 4.3 Reconciliation Contract: Row Count Conservation (`cnt_reconcile_rows`)

> **Execution Timing**: Before batch publish Barrier (any discrepancy will block publish)

~~~~toml test
id = "cnt_reconcile_rows"
type = "contract"
assert = "src_txn.RAW_COUNT() == snk_valid.COUNT() + snk_reject.COUNT() + snk_src_reject.COUNT()"
on_fail = "fail_job"
~~~~

---

### 4.4 Reconciliation Contract: Amount Conservation by Currency (`cnt_reconcile_amount`)

> **Execution Timing**: Before batch publish Barrier (precise `i128` fixed-point comparison, allowed error `0.00`)

~~~~toml test
id = "cnt_reconcile_amount"
type = "contract"
assert = "src_txn.PARSED.GROUP_BY(currency).SUM(amount) == snk_valid.GROUP_BY(currency).SUM(amount) + snk_reject.GROUP_BY(currency).SUM(amount)"
tolerance = "0.00"
on_fail = "fail_job"
~~~~
