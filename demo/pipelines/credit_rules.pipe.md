# Credit Scoring Rules (subflow)

Scoring rules shared by batch and online services. Batch is referenced by `pipelines/credit_rules_batch.pipe.md`, and online by `services/credit_score.svc.md`, ensuring consistent results on both sides.

## 1. Pipeline Settings

`[input.apps]` specifies the columns to be provided; `outputs` are the results returned.

~~~~toml pipeline
id = "credit_rules"
version = "1.0.0"
owner = "risk-analytics-team"
param_sets = ["ps_dwh_storage"]
outputs = { result = "tr_decision.result" }

[params]
base_score     = { type = "int64", default = "450" }
approve_cutoff = { type = "int64", default = "700" }
review_cutoff  = { type = "int64", default = "580" }

[input.apps]
app_id             = "string!"
cust_id            = "string! pii"
age                = "int64!"
monthly_income_hkd = "decimal(18, 2)!"
dti_ratio          = "decimal(18, 4)!"
delinq_12m_cnt     = "int64!"
~~~~

## 2. Custom Functions

### 2.1 Credit Grade Conversion (`calc_credit_grade`)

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

## 3. Node Definitions

### 3.1 Read Scorecard Bins Table (`src_bins` · `source.file`)

> **Upstream**: External file (`${env.raw_dir}/sample_scorecard_bins.csv`) ｜ **Downstream**: `lkp_score_bins`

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

### 3.2 Transform Wide Table to Long Table (`tr_unpivot` · `transform.sql`)

> **Upstream**: `apps` (input) ｜ **Downstream**: `lkp_score_bins`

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
main = "apps"
~~~~

### 3.3 Scorecard Interval Bin Allocation (`lkp_score_bins` · `transform.lookup`)

> **Upstream**: `tr_unpivot` (main), `src_bins` (ref) ｜ **Downstream**: `tr_agg_score`

~~~~toml node
id = "lkp_score_bins"
type = "transform.lookup"
main = "tr_unpivot"
ref = "src_bins"
keys = ["feature_name"]
select = ["points", "reason_code"]
on_miss = "null_fill"
[range]
value = "feature_val"
from = "min_val"
to = "max_val"
include_to = false
~~~~

### 3.4 Total Score Aggregation (`tr_agg_score` · `transform.sql`)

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
      STRING_AGG(CASE WHEN points < 0 THEN reason_code ELSE NULL END, '; ' ORDER BY reason_code),
      'NONE'
    ) AS adverse_reasons
  FROM main
  GROUP BY app_id, cust_id
  ORDER BY app_id, cust_id
'''

[inputs]
main = "lkp_score_bins"
~~~~

### 3.5 Credit Decision (`tr_decision` · `transform.map`)

> **Upstream**: `tr_agg_score` ｜ **Downstream**: `outputs.result`

~~~~toml node
id = "tr_decision"
type = "transform.map"
input = "tr_agg_score"

[outputs.result]
otherwise = true
~~~~

#### Mapping: `tr_decision.result`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `app_id` | `string` | `app_id` | Application ID |
| `total_score` | `int64` | `total_score` | Scorecard total score |
| `credit_grade` | `string` | `calc_credit_grade(total_score)` | Credit grade |
| `decision` | `string` | `CASE WHEN missing_bins > 0 THEN 'DATA_EXCEPTION' WHEN total_score >= $approve_cutoff THEN 'APPROVE' WHEN total_score >= $review_cutoff THEN 'MANUAL_REVIEW' ELSE 'DECLINE' END` | Decision |
| `adverse_reasons` | `string` | `adverse_reasons` | Adverse reason code |

## 4. Test

~~~~toml test
id = "tc_decision"
target = "tr_decision"

[params]
approve_cutoff = "700"
review_cutoff = "580"
~~~~

#### Input: `tc_decision.main`

| app_id | total_score | missing_bins | adverse_reasons |
| :--- | ---: | ---: | :--- |
| A1 | 720 | 0 | NONE |
| A2 | 600 | 0 | DTI_HIGH |
| A3 | 720 | 1 | NONE |

#### Expect: `tc_decision.result`

| app_id | total_score | credit_grade | decision | adverse_reasons |
| :--- | ---: | :--- | :--- | :--- |
| A1 | 720 | GRADE_A | APPROVE | NONE |
| A2 | 600 | GRADE_C | MANUAL_REVIEW | DTI_HIGH |
| A3 | 720 | GRADE_A | DATA_EXCEPTION | NONE |

~~~~toml test
id = "cnt_apps"
type = "contract"
assert = "apps.COUNT() == tr_decision.result.COUNT()"
~~~~
