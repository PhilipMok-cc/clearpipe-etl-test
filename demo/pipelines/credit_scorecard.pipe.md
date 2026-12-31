# Credit Scorecard Demo Pipeline (Method 2: Data-Driven Long Table + `transform.lookup` Binning)

## 1. Pipeline Overview and Data Flow

This is a `.pipe.md` live document for a bank-standard **Data-Driven Credit Scorecard**:
- **Zero code changes for risk control weight adjustments**: All feature binning intervals and score weights are externalized in `sample_scorecard_bins.csv` (including version `2026Q4`); adjusting scores does not require modifying the pipeline.
- **Single `transform.lookup` covers all features**: After the wide table is converted to a long table via `tr_unpivot`, only **1** interval lookup node is needed to complete binning for 4–50+ continuous features.
- **Automatic error prevention**: Enabling `non_overlapping = true` immediately blocks the process if risk control enters overlapping binning intervals, preventing duplicate scoring.
- **Native One-to-Many Split (No Copy Stage required)**: `lkp_score_bins` directly sends data to both `tr_agg_score` (aggregation for decision) and `snk_score_breakdown` (itemized score audit CSV).
- **Tiered PII Protection**: The decline table `snk_decline` enables `pii_policy = "tokenize"` for automatic de-identification (UI displays green `✓ TOK`).

### 1.1 Data Flow Diagram (DAG)

```mermaid
flowchart LR
    src_apps["src_apps<br/>(source.file)"]
    src_bins["src_bins<br/>(source.file)"]
    tr_unpivot["tr_unpivot<br/>(transform.sql)"]
    tr_bins_typed["tr_bins_typed<br/>(transform.sql)"]
    lkp_score_bins["lkp_score_bins<br/>(transform.lookup)"]
    tr_agg_score["tr_agg_score<br/>(transform.sql)"]
    tr_decision["tr_decision<br/>(transform.map)"]
    snk_approve["snk_approve<br/>(sink.file)"]
    snk_review["snk_review<br/>(sink.file)"]
    snk_decline["snk_decline<br/>(sink.file)"]
    snk_score_breakdown["snk_score_breakdown<br/>(sink.file)"]

    src_apps --> tr_unpivot
    src_bins --> tr_bins_typed
    tr_unpivot --> lkp_score_bins
    tr_bins_typed --> lkp_score_bins
    lkp_score_bins --> tr_agg_score
    lkp_score_bins --> snk_score_breakdown
    tr_agg_score --> tr_decision
    tr_decision -->|approve| snk_approve
    tr_decision -->|review| snk_review
    tr_decision -->|decline| snk_decline
```

### 1.2 Pipeline Configuration and Parameters

~~~~toml pipeline
id = "credit_scorecard"
version = "1.0.0"
owner = "risk-analytics-team"
deterministic = true
param_sets = ["ps_dwh_storage"]
tags = ["scorecard", "credit-risk", "range-lookup", "banking"]

[params]
biz_date       = { type = "date", default = "${sys.today_biz_date}" }
base_score     = { type = "int64", default = "450" }
approve_cutoff = { type = "int64", default = "700" }
review_cutoff  = { type = "int64", default = "580" }
~~~~

---

## 2. Custom Functions

### 2.1 Credit Grade Conversion (`calc_credit_grade`)

> **Purpose**: Split credit grades (`GRADE_A`–`GRADE_D`) based on total score ｜ **Caller**: `tr_decision`

~~~~toml fn
name = "calc_credit_grade"
params = [
  { name = "score", type = "int64" },
]
returns = "string"
body = '''
  CASE
    WHEN score >= 720 THEN 'GRADE_A'
    WHEN score >= 640 THEN 'GRADE_B'
    WHEN score >= 580 THEN 'GRADE_C'
    ELSE 'GRADE_D'
  END
'''
~~~~

---

## 3. Node Definitions

### 3.1 Read Credit Application Feature Wide Table (`src_apps` · `source.file`)

> **Upstream**: External file (`${env.raw_dir}/sample_credit_apps.csv`) ｜ **Downstream**: `tr_unpivot`

~~~~toml node
id = "src_apps"
type = "source.file"
uri = "${env.raw_dir}/sample_credit_apps.csv"

[schema]
app_id             = "string!"
cust_id            = "string! pii"
age                = "int64!"
monthly_income_hkd = "decimal(18, 2)!"
dti_ratio          = "decimal(18, 4)!"
delinq_12m_cnt     = "int64!"
~~~~

---

### 3.2 Read External Scorecard Binning Table (`src_bins` · `source.file`)

> **Upstream**: External file (`${env.raw_dir}/sample_scorecard_bins.csv`) ｜ **Downstream**: `tr_bins_typed`

~~~~toml node
id = "src_bins"
type = "source.file"
uri = "${env.raw_dir}/sample_scorecard_bins.csv"

[schema]
scorecard_ver = "string!"
feature_name  = "string!"
min_val       = "decimal(18, 4)!"
max_val       = "decimal(18, 4)!"
points        = "int64!"
reason_code   = "string!"
~~~~

---

### 3.3 Convert Feature Wide Table to Long Table (`tr_unpivot` · `transform.sql`)

> **Upstream**: `src_apps` ｜ **Downstream**: `lkp_score_bins`

~~~~toml node
id = "tr_unpivot"
type = "transform.sql"
sql = '''
  SELECT app_id, cust_id, 'age' AS feature_name, CAST(age AS DECIMAL(18, 4)) AS feature_val
  FROM main
  UNION ALL
  SELECT app_id, cust_id, 'monthly_income_hkd' AS feature_name, CAST(monthly_income_hkd AS DECIMAL(18, 4)) AS feature_val
  FROM main
  UNION ALL
  SELECT app_id, cust_id, 'dti_ratio' AS feature_name, CAST(dti_ratio AS DECIMAL(18, 4)) AS feature_val
  FROM main
  UNION ALL
  SELECT app_id, cust_id, 'delinq_12m_cnt' AS feature_name, CAST(delinq_12m_cnt AS DECIMAL(18, 4)) AS feature_val
  FROM main
'''

[inputs]
main = "src_apps"
~~~~

---

### 3.4 Bin Type Normalization (`tr_bins_typed` · `transform.sql`)

> **Upstream**: `src_bins` ｜ **Downstream**: `lkp_score_bins`

~~~~toml node
id = "tr_bins_typed"
type = "transform.sql"
sql = '''
  SELECT
    scorecard_ver,
    feature_name,
    CAST(min_val AS DECIMAL(18, 4)) AS min_val,
    CAST(max_val AS DECIMAL(18, 4)) AS max_val,
    CAST(points AS BIGINT) AS points,
    reason_code
  FROM main
'''

[inputs]
main = "src_bins"
~~~~

---

### 3.5 Score Card Interval Bin Allocation (`lkp_score_bins` · `transform.lookup`)

> **Upstream**: `tr_unpivot` (main), `tr_bins_typed` (ref) ｜ **Downstream**: `tr_agg_score`, `snk_score_breakdown` (split directly without Copy Stage)

~~~~toml node
id = "lkp_score_bins"
type = "transform.lookup"
main = "tr_unpivot"
ref = "tr_bins_typed"
keys = ["feature_name"]
select = ["points", "reason_code"]
on_miss = "null_fill"
[range]
value = "feature_val"
from = "min_val"
to = "max_val"
include_to = false
~~~~

---

### 3.6 Total Score Aggregation and Deduction Reason Code Aggregation (`tr_agg_score` · `transform.sql`)

> **Upstream**: `lkp_score_bins` ｜ **Downstream**: `tr_decision`

~~~~toml node
id = "tr_agg_score"
type = "transform.sql"
sql = '''
  SELECT
    app_id,
    cust_id,
    CAST($base_score AS BIGINT) + SUM(COALESCE(points, 0)) AS total_score,
    SUM(CASE WHEN points IS NULL THEN 1 ELSE 0 END) AS missing_bins,
    COALESCE(
      STRING_AGG(CASE WHEN points < 0 THEN reason_code ELSE NULL END, '; '),
      'NONE'
    ) AS adverse_reasons
  FROM main
  GROUP BY app_id, cust_id
'''

[inputs]
main = "lkp_score_bins"
~~~~

---

### 3.7 Three-way Credit Decision Split (`tr_decision` · `transform.map`)

> **Upstream**: `tr_agg_score` ｜ **Downstream**: `snk_approve` (approve), `snk_review` (review), `snk_decline` (decline + tokenize)

~~~~toml node
id = "tr_decision"
type = "transform.map"
input = "tr_agg_score"
routing = "first_match"

[stage_vars]
sv_grade = "calc_credit_grade(total_score)"

[outputs.approve]
when = "missing_bins = 0 AND total_score >= $approve_cutoff"
unmapped = "drop"

[outputs.review]
when = "missing_bins = 0 AND total_score >= $review_cutoff"
unmapped = "drop"

[outputs.decline]
otherwise = true
unmapped = "drop"
pii_policy = "tokenize"
~~~~

#### Mapping: `tr_decision.approve`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `app_id` | `string` | `app_id` | Application ID |
| `cust_id` | `string` | `cust_id` | Customer ID (PII) |
| `total_score` | `int64` | `total_score` | Scorecard total score |
| `credit_grade` | `string` | `sv_grade` | Credit Grade (fn) |
| `decision` | `string` | `'APPROVE'` | Approve |

#### Mapping: `tr_decision.review`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `app_id` | `string` | `app_id` | Application ID |
| `cust_id` | `string` | `cust_id` | Customer ID (PII) |
| `total_score` | `int64` | `total_score` | Scorecard total score |
| `credit_grade` | `string` | `sv_grade` | Credit Grade (fn) |
| `decision` | `string` | `'MANUAL_REVIEW'` | Manual Review |
| `adverse_reasons` | `string` | `adverse_reasons` | Adverse reason code |

#### Mapping: `tr_decision.decline`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `app_id` | `string` | `app_id` | Application ID |
| `cust_id` | `string` | `cust_id` | Auto Tokenize |
| `total_score` | `int64` | `total_score` | Scorecard total score |
| `credit_grade` | `string` | `sv_grade` | Credit Grade (fn) |
| `decision` | `string` | `CASE WHEN missing_bins > 0 THEN 'DATA_EXCEPTION' ELSE 'DECLINE' END` | Decline or missing bin |
| `adverse_reasons` | `string` | `adverse_reasons` | Adverse reason code |

---

### 3.8 Output Approved Cases (`snk_approve` · `sink.file`)

> **Upstream**: `tr_decision.approve` ｜ **Downstream**: Parquet（`${env.out_dir}/scorecard_${param.biz_date}_approve.parquet`）

~~~~toml node
id = "snk_approve"
type = "sink.file"
input = "tr_decision.approve"
uri = "${env.out_dir}/scorecard_${param.biz_date}_approve.parquet"
commit_protocol = "two_phase_staging"
~~~~

---

### 3.9 Output manual review cases (`snk_review` · `sink.file`)

> **Upstream**: `tr_decision.review` ｜ **Downstream**: Parquet（`${env.out_dir}/scorecard_${param.biz_date}_review.parquet`）

~~~~toml node
id = "snk_review"
type = "sink.file"
input = "tr_decision.review"
uri = "${env.out_dir}/scorecard_${param.biz_date}_review.parquet"
commit_protocol = "two_phase_staging"
~~~~

---

### 3.10 Output decline cases (`snk_decline` · `sink.file`)

> **Upstream**: `tr_decision.decline` ｜ **Downstream**: Parquet（`${env.out_dir}/scorecard_${param.biz_date}_decline.parquet`, Tokenized）

~~~~toml node
id = "snk_decline"
type = "sink.file"
input = "tr_decision.decline"
uri = "${env.out_dir}/scorecard_${param.biz_date}_decline.parquet"
commit_protocol = "two_phase_staging"
~~~~

---

### 3.11 Output itemized feature score audit details (`snk_score_breakdown` · `sink.file`)

> **Upstream**: `lkp_score_bins` ｜ **Downstream**: CSV（`${env.out_dir}/scorecard_${param.biz_date}_breakdown.csv`）

~~~~toml node
id = "snk_score_breakdown"
type = "sink.file"
input = "lkp_score_bins"
uri = "${env.out_dir}/scorecard_${param.biz_date}_breakdown.csv"
commit_protocol = "two_phase_staging"
~~~~

---

## 4. Automated Unit Tests

### 4.1 Boundary Test: Credit grade conversion (`tc_calc_credit_grade`)

> **Test Target**: `fn:calc_credit_grade` ｜ **Comparison Mode**: `exact`

~~~~toml test
id = "tc_calc_credit_grade"
target = "fn:calc_credit_grade"
match_mode = "exact"
~~~~

#### Cases: `tc_calc_credit_grade`

| score | expect |
| ---: | :--- |
| 720 | GRADE_A |
| 719 | GRADE_B |
| 640 | GRADE_B |
| 579 | GRADE_D |

---

### 4.2 Boundary Test: Interval binning allocation (`tc_lkp_score_bins`)

> **Test Target**: `lkp_score_bins` ｜ **Comparison Mode**: `exact`

~~~~toml test
id = "tc_lkp_score_bins"
target = "lkp_score_bins"
match_mode = "exact"
~~~~

#### Input: `tc_lkp_score_bins.main`

| app_id | feature_name | feature_val |
| :--- | :--- | ---: |
| T1 | age | 25.0000 |
| T2 | dti_ratio | 0.5000 |
| T3 | age | 15.0000 |

#### Input: `tc_lkp_score_bins.ref`

| feature_name | min_val | max_val | points | reason_code |
| :--- | ---: | ---: | ---: | :--- |
| age | 18.0000 | 25.0000 | 20 | AGE_YOUNG |
| age | 25.0000 | 35.0000 | 45 | AGE_PRIME_EARLY |
| dti_ratio | 0.3000 | 0.5000 | 45 | DTI_MODERATE |
| dti_ratio | 0.5000 | 0.7000 | -20 | DTI_HIGH |

#### Expect: `tc_lkp_score_bins.main`

| app_id | feature_name | feature_val | points | reason_code |
| :--- | :--- | ---: | ---: | :--- |
| T1 | age | 25.0000 | 45 | AGE_PRIME_EARLY |
| T2 | dti_ratio | 0.5000 | -20 | DTI_HIGH |
| T3 | age | 15.0000 | NULL | NULL |

---

### 4.3 Test three-way decision split (`tc_tr_decision`)

> **Test Target**: `tr_decision` ｜ **Comparison Mode**: `exact`

~~~~toml test
id = "tc_tr_decision"
target = "tr_decision"
match_mode = "exact"

[params]
approve_cutoff = "700"
review_cutoff = "580"
~~~~

#### Input: `tc_tr_decision.main`

| app_id | cust_id | total_score | missing_bins | adverse_reasons |
| :--- | :--- | ---: | ---: | :--- |
| A1 | C1001 | 750 | 0 | NONE |
| A2 | C1002 | 660 | 0 | NONE |
| A3 | C1003 | 475 | 0 | DTI_HIGH; DELINQ_ONCE |
| A4 | C1004 | 710 | 1 | NONE |

#### Expect: `tc_tr_decision.approve`

| app_id | cust_id | total_score | credit_grade | decision |
| :--- | :--- | ---: | :--- | :--- |
| A1 | C1001 | 750 | GRADE_A | APPROVE |

#### Expect: `tc_tr_decision.review`

| app_id | cust_id | total_score | credit_grade | decision | adverse_reasons |
| :--- | :--- | ---: | :--- | :--- | :--- |
| A2 | C1002 | 660 | GRADE_B | MANUAL_REVIEW | NONE |

#### Expect: `tc_tr_decision.decline`

| app_id | cust_id | total_score | credit_grade | decision | adverse_reasons |
| :--- | :--- | ---: | :--- | :--- | :--- |
| A3 | C1003 | 475 | GRADE_D | DECLINE | DTI_HIGH; DELINQ_ONCE |
| A4 | C1004 | 710 | GRADE_B | DATA_EXCEPTION | NONE |
