# Phase 0 Demo pipeline: Daily transaction cleansing and customer risk grading

## 1. Pipeline Overview and Data Flow

This is a `.pipe.md` living document that can be read directly in GitHub / VS Code **Markdown Preview**, and can also be compiled, executed, and offline tested by `clearpipe`:
- **Pipeline configuration**: Defined using standard `~~~~toml pipeline` blocks (replacing hard-to-read `+++` frontmatter).
- **Clear structure**: Each Stage has an independent numbered title, **upstream/downstream associations**, and separator lines.
- **Native tables**: STM Mapping and test Fixtures are native GFM Markdown tables; Preview renders them directly as tables.
- **High-precision amounts**: Intermediate calculations retain high-precision `DECIMAL`; final accounting supports `ROUND_HALF_UP` (default), `ROUND_HALF_EVEN`, and `TRUNC_DEC`.

### 1.1 Data Flow Diagram (DAG)

```mermaid
flowchart LR
    src_txn["src_txn<br/>(source.file)"]
    lkp_cust["lkp_cust<br/>(source.file)"]
    tr_join_cust["tr_join_cust<br/>(transform.sql)"]
    tr_map["tr_map<br/>(transform.map)"]
    snk_valid["snk_valid<br/>(sink.file)"]
    snk_reject["snk_reject<br/>(sink.file)"]

    src_txn --> tr_join_cust
    lkp_cust --> tr_join_cust
    tr_join_cust --> tr_map
    tr_map -->|valid| snk_valid
    tr_map -->|reject| snk_reject
```

### 1.2 Pipeline Configuration and Parameters

~~~~toml pipeline
id = "demo_txn_enrich"
version = "0.1.0"
owner = "dwh-core-team"
param_sets = ["ps_dwh_storage"]
tags = ["demo", "phase0", "banking"]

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

### 3.1 Read transaction details (`src_txn` · `source.file`)

> **Upstream**: External file (`${env.raw_dir}/sample_txn.csv`) ｜ **Downstream**: `tr_join_cust`

~~~~toml node
id = "src_txn"
type = "source.file"
uri = "${env.raw_dir}/sample_txn.csv" # this comment stays when the page changes the line

[schema]
txn_id   = "string?"
cust_id  = "string! pii"
amount   = "decimal(18, 2)?"
currency = "string?"
txn_ts   = "timestamp!"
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

### 3.3 Customer completion and exchange rate mapping (`tr_join_cust` · `transform.sql`)

> **Upstream**: `src_txn`, `lkp_cust` ｜ **Downstream**: `tr_map`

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
    COALESCE(c.risk_flag, false) AS risk_flag,
    CASE
      WHEN t.currency = 'HKD' THEN CAST(1.000000 AS DECIMAL(18, 6))
      WHEN t.currency = 'USD' THEN CAST(7.780000 AS DECIMAL(18, 6))
      WHEN t.currency = 'CNY' THEN CAST(1.080000 AS DECIMAL(18, 6))
      ELSE CAST(1.000000 AS DECIMAL(18, 6))
    END AS fx_rate
  FROM main t
  LEFT JOIN cust c ON t.cust_id = c.cust_id
'''

[inputs]
main = "src_txn"
cust = "lkp_cust"
~~~~

---

### 3.4 Core transformation and split (`tr_map` · `transform.map`)

> **Upstream**: `tr_join_cust` ｜ **Downstream**: `snk_valid` (valid), `snk_reject` (reject)

~~~~toml node
id = "tr_map"
type = "transform.map"
input = "tr_join_cust"
routing = "first_match"

[stage_vars]
sv_amt_hkd = "ROUND_HALF_UP(amount * fx_rate, 2)"

[outputs.valid]
when = "txn_id IS NOT NULL AND amount IS NOT NULL AND amount >= $min_amount AND currency IN ('HKD', 'USD', 'CNY')"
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
| `amt_hkd` | `decimal(18, 2)` | `sv_amt_hkd` | Converted HKD amount |
| `txn_ts` | `timestamp` | `txn_ts` | transaction time |
| `cust_tier` | `string` | `cust_tier` | customer tier |
| `risk_tier` | `string` | `calc_risk_tier(cust_tier, sv_amt_hkd, currency)` | risk tier (fn) |

#### Mapping: `tr_map.reject`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `txn_id` | `string?` | `txn_id` | transaction ID |
| `cust_id` | `string` | `cust_id` | customer ID |
| `amount` | `decimal(18, 2)?` | `amount` | Original currency amount |
| `currency` | `string?` | `currency` | currency |
| `_reject_reason` | `string` | `CASE WHEN txn_id IS NULL OR amount IS NULL OR amount <= 0 THEN 'INVALID_AMOUNT_OR_ID' WHEN currency IS NULL OR currency NOT IN ('HKD','USD','CNY') THEN 'UNSUPPORTED_CURRENCY' ELSE 'BELOW_MIN_AMT' END` | reject reason |

---

### 3.5 Write valid results table (`snk_valid` · `sink.file`)

> **Upstream**: `tr_map.valid` ｜ **Downstream**: Parquet output (`${env.out_dir}/${param.biz_date}_valid.parquet`)

~~~~toml node
id = "snk_valid"
type = "sink.file"
input = "tr_map.valid"
uri = "${env.out_dir}/${param.biz_date}_valid.parquet"
~~~~

---

### 3.6 Write reject isolation table (`snk_reject` · `sink.file`)

> **Upstream**: `tr_map.reject` ｜ **Downstream**: Parquet output (`${env.out_dir}/${param.biz_date}_reject.parquet`)

~~~~toml node
id = "snk_reject"
type = "sink.file"
input = "tr_map.reject"
uri = "${env.out_dir}/${param.biz_date}_reject.parquet"
~~~~

---

## 4. Automated Unit Tests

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

### 4.2 Test transformation and split (`tc_tr_map`)

> **Test Target**: `tr_map` ｜ **Comparison Mode**: `exact`

~~~~toml test
id = "tc_tr_map"
target = "tr_map"
match_mode = "exact"

[params]
min_amount = "0.01"
~~~~

#### Input: `tc_tr_map.main`

| txn_id | cust_id | amount | currency | txn_ts | cust_tier | risk_flag | fx_rate |
| :--- | :--- | ---: | :--- | :--- | :--- | :--- | ---: |
| T001 | C100 | 500.00 | HKD | 2026-12-23 10:00:00 | PREMIER | false | 1.000000 |
| T002 | C999 | -10.00 | HKD | 2026-12-23 10:05:00 | UNKNOWN | false | 1.000000 |
| T003 | C100 | 200.00 | JPY | 2026-12-23 10:10:00 | PREMIER | false | 0.052000 |
| T004 | C100 | NULL | HKD | 2026-12-23 10:15:00 | PREMIER | false | 1.000000 |

#### Expect: `tc_tr_map.valid`

| txn_id | cust_id | amount | currency | amt_hkd | txn_ts | cust_tier | risk_tier |
| :--- | :--- | ---: | :--- | ---: | :--- | :--- | :--- |
| T001 | C100 | 500.00 | HKD | 500.00 | 2026-12-23 10:00:00 | PREMIER | LOW |

#### Expect: `tc_tr_map.reject`

| txn_id | cust_id | amount | currency | _reject_reason |
| :--- | :--- | ---: | :--- | :--- |
| T002 | C999 | -10.00 | HKD | INVALID_AMOUNT_OR_ID |
| T003 | C100 | 200.00 | JPY | UNSUPPORTED_CURRENCY |
| T004 | C100 | NULL | HKD | INVALID_AMOUNT_OR_ID |
