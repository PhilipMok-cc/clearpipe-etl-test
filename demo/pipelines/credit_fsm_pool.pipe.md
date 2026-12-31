# Path-dependent Credit Decision FSM (`transform.fsm` — Native single-pass wide table scan)

## 1. Pipeline Overview and Data Flow

This `.pipe.md` living document demonstrates the **ClearPipe Native Single-pass Scan Decision FSM (`DecisionFsmExec`)**:
- **Zero Unpivot, Zero `GROUP BY`**: Each row in the wide table requires only one state transition pass in L1 Cache, with Knock-out (e.g., `age < 18` or `delinq_12m_cnt >= 2`) **short-circuiting in 1 step**.
- **Conditional Path Dependency**: For example, `FSM001` and `FSM002` **both have `age = 40` and `dti_ratio = 0.42`**, but because of different incomes, they enter different state thresholds and ultimately fall into **`POOL_PLATINUM`** and **`POOL_REVIEW`** respectively!
- **Dual-view Editing (Flow View ↔ Table View)**: Open the **`FSM`** button on `fsm_credit_pool` in the UI to switch between the "**Flowchart State Diagram**" and the "**Standard Decision Table**"; after saving, changes are written back to `#### Transitions:` without loss.
- **Full Audit Trail**: Directly includes `pool`, `score`, and `_decision_path` (e.g., `START -> PRIME_INC -> AFFLUENT_DTI -> POOL_PLATINUM`).

### 1.1 Data Flow Diagram (DAG)

```mermaid
flowchart LR
    src_apps["src_apps<br/>(source.file)"]
    fsm_credit_pool["fsm_credit_pool<br/>(transform.fsm)"]
    tr_route_pool["tr_route_pool<br/>(transform.map)"]
    snk_approved["snk_approved<br/>(sink.file)"]
    snk_review["snk_review<br/>(sink.file)"]
    snk_decline["snk_decline<br/>(sink.file)"]
    snk_audit_trace["snk_audit_trace<br/>(sink.file)"]

    src_apps --> fsm_credit_pool
    fsm_credit_pool --> tr_route_pool
    fsm_credit_pool --> snk_audit_trace
    tr_route_pool -->|approved| snk_approved
    tr_route_pool -->|review| snk_review
    tr_route_pool -->|decline| snk_decline
```

### 1.2 Pipeline Configuration and Parameters

~~~~toml pipeline
id = "credit_fsm_pool"
version = "1.0.0"
owner = "risk-analytics-team"
deterministic = true
param_sets = ["ps_dwh_storage"]
tags = ["fsm", "scorecard", "decision-tree", "banking"]

[params]
biz_date = { type = "date", default = "${sys.today_biz_date}" }
~~~~

---

## 2. Custom Functions

(The core decision logic of this pipeline is executed directly by the native single-pass scan `transform.fsm`.)

---

## 3. Node Definitions

### 3.1 Read Credit Application Wide Table (`src_apps` · `source.file`)

> **Upstream**: External file (`${env.raw_dir}/sample_credit_fsm_apps.csv`) ｜ **Downstream**: `fsm_credit_pool`

~~~~toml node
id = "src_apps"
type = "source.file"
uri = "${env.raw_dir}/sample_credit_fsm_apps.csv"

[schema]
app_id             = "string!"
cust_id            = "string! pii"
age                = "int64!"
monthly_income_hkd = "decimal(18, 2)!"
dti_ratio          = "decimal(18, 4)!"
delinq_12m_cnt     = "int64!"
~~~~

---

### 3.2 Single-row Path-dependent Decision FSM (`fsm_credit_pool` · `transform.fsm`)

> **Upstream**: `src_apps` ｜ **Downstream**: `tr_route_pool`, `snk_audit_trace` (split directly without Copy Stage)

~~~~toml node
id = "fsm_credit_pool"
type = "transform.fsm"
input = "src_apps"
initial_state = "START"
pools = ["POOL_PLATINUM", "POOL_STANDARD", "POOL_REVIEW", "POOL_DECLINE"]
base_score = 450
pool_col = "pool"
score_col = "score"
path_col = "_decision_path"
max_steps = 32
~~~~

#### Transitions: `fsm_credit_pool`

| state | when | target | score_delta |
| :--- | :--- | :--- | :--- |
| `START` | `age < 18 OR delinq_12m_cnt >= 2` | `POOL_DECLINE` | 0 |
| `START` | `age < 25` | `YOUNG_INC` | 20 |
| `START` | `age < 55` | `PRIME_INC` | 65 |
| `START` | `OTHERWISE` | `SENIOR_INC` | 50 |
| `YOUNG_INC` | `monthly_income_hkd >= 30000` | `STD_DTI` | 70 |
| `YOUNG_INC` | `OTHERWISE` | `POOL_REVIEW` | 20 |
| `PRIME_INC` | `monthly_income_hkd >= 80000` | `AFFLUENT_DTI` | 130 |
| `PRIME_INC` | `monthly_income_hkd >= 30000` | `STD_DTI` | 80 |
| `PRIME_INC` | `OTHERWISE` | `PRMIE_OTHER` | 20 |
| `SENIOR_INC` | `monthly_income_hkd >= 50000` | `AFFLUENT_DTI` | 95 |
| `SENIOR_INC` | `OTHERWISE` | `STD_DTI` | 55 |
| `AFFLUENT_DTI` | `dti_ratio < 0.50 AND $score >= 600` | `POOL_PLATINUM` | 90 |
| `AFFLUENT_DTI` | `OTHERWISE` | `POOL_REVIEW` | -20 |
| `STD_DTI` | `dti_ratio < 0.35` | `POOL_STANDARD` | 60 |
| `STD_DTI` | `OTHERWISE` | `POOL_REVIEW` | -20 |
| `PRMIE_OTHER` | `age >= 40` | `POOL_DECLINE` | 0 |
| `PRMIE_OTHER` | `OTHERWISE` | `POOL_REVIEW` | 0 |

---

### 3.3 Output split by Pool (`tr_route_pool` · `transform.map`)

> **Upstream**: `fsm_credit_pool` ｜ **Downstream**: `snk_approved`, `snk_review`, `snk_decline` (already Tokenized)

~~~~toml node
id = "tr_route_pool"
type = "transform.map"
input = "fsm_credit_pool"
routing = "first_match"

[outputs.approved]
when = "pool IN ('POOL_PLATINUM', 'POOL_STANDARD')"
unmapped = "drop"

[outputs.review]
when = "pool = 'POOL_REVIEW'"
unmapped = "drop"

[outputs.decline]
otherwise = true
unmapped = "drop"
pii_policy = "tokenize"
~~~~

#### Mapping: `tr_route_pool.approved`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `app_id` | `string` | `app_id` | Application ID |
| `cust_id` | `string` | `cust_id` | Customer ID (PII) |
| `pool` | `string` | `pool` | Target Pool |
| `score` | `int64` | `score` | Total Score |
| `_decision_path` | `string` | `_decision_path` | Decision Path |

#### Mapping: `tr_route_pool.review`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `app_id` | `string` | `app_id` | Application ID |
| `cust_id` | `string` | `cust_id` | Customer ID (PII) |
| `pool` | `string` | `pool` | Review Pool |
| `score` | `int64` | `score` | Total Score |
| `_decision_path` | `string` | `_decision_path` | Decision Path |

#### Mapping: `tr_route_pool.decline`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `app_id` | `string` | `app_id` | Application ID |
| `cust_id` | `string` | `cust_id` | Auto Tokenize |
| `pool` | `string` | `pool` | Reject Pool |
| `score` | `int64` | `score` | Total Score |
| `_decision_path` | `string` | `_decision_path` | Decision Path |

---

### 3.4 Output Approved Pool (`snk_approved` · `sink.file`)

> **Upstream**: `tr_route_pool.approved` ｜ **Downstream**: Parquet (`${env.out_dir}/fsm_${param.biz_date}_approved.parquet`)

~~~~toml node
id = "snk_approved"
type = "sink.file"
input = "tr_route_pool.approved"
uri = "${env.out_dir}/fsm_${param.biz_date}_approved.parquet"
commit_protocol = "two_phase_staging"
~~~~

---

### 3.5 Output Review Pool (`snk_review` · `sink.file`)

> **Upstream**: `tr_route_pool.review` ｜ **Downstream**: Parquet（`${env.out_dir}/fsm_${param.biz_date}_review.parquet`）

~~~~toml node
id = "snk_review"
type = "sink.file"
input = "tr_route_pool.review"
uri = "${env.out_dir}/fsm_${param.biz_date}_review.parquet"
commit_protocol = "two_phase_staging"
~~~~

---

### 3.6 Output Decline Pool (`snk_decline` · `sink.file`)

> **Upstream**: `tr_route_pool.decline` ｜ **Downstream**: Parquet（`${env.out_dir}/fsm_${param.biz_date}_decline.parquet`, already Tokenized）

~~~~toml node
id = "snk_decline"
type = "sink.file"
input = "tr_route_pool.decline"
uri = "${env.out_dir}/fsm_${param.biz_date}_decline.parquet"
commit_protocol = "two_phase_staging"
~~~~

---

### 3.7 Output Full Decision Path Audit Table (`snk_audit_trace` · `sink.file`)

> **Upstream**: `fsm_credit_pool` ｜ **Downstream**: CSV（`${env.out_dir}/fsm_${param.biz_date}_trace.csv`）

~~~~toml node
id = "snk_audit_trace"
type = "sink.file"
input = "fsm_credit_pool"
uri = "${env.out_dir}/fsm_${param.biz_date}_trace.csv"
commit_protocol = "two_phase_staging"
~~~~

---

## 4. Automated Unit Tests

### 4.1 Test same age but different income and DTI falling into different Pool (`tc_fsm_credit_pool`)

> **Test Target**: `fsm_credit_pool` ｜ **Comparison Mode**: `exact`

~~~~toml test
id = "tc_fsm_credit_pool"
target = "fsm_credit_pool"
match_mode = "exact"
~~~~

#### Input: `tc_fsm_credit_pool.main`

| app_id | cust_id | age | monthly_income_hkd | dti_ratio | delinq_12m_cnt |
| :--- | :--- | ---: | ---: | ---: | ---: |
| F1 | C1 | 40 | 95000.00 | 0.4200 | 0 |
| F2 | C2 | 40 | 42000.00 | 0.4200 | 0 |
| F3 | C3 | 40 | 42000.00 | 0.2500 | 0 |
| F4 | C4 | 17 | 95000.00 | 0.1000 | 0 |

#### Expect: `tc_fsm_credit_pool.main`

| app_id | cust_id | age | monthly_income_hkd | dti_ratio | delinq_12m_cnt | pool | score | _decision_path |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- | ---: | :--- |
| F1 | C1 | 40 | 95000.00 | 0.4200 | 0 | POOL_PLATINUM | 735 | START -> PRIME_INC -> AFFLUENT_DTI -> POOL_PLATINUM |
| F2 | C2 | 40 | 42000.00 | 0.4200 | 0 | POOL_REVIEW | 575 | START -> PRIME_INC -> STD_DTI -> POOL_REVIEW |
| F3 | C3 | 40 | 42000.00 | 0.2500 | 0 | POOL_STANDARD | 655 | START -> PRIME_INC -> STD_DTI -> POOL_STANDARD |
| F4 | C4 | 17 | 95000.00 | 0.1000 | 0 | POOL_DECLINE | 450 | START -> POOL_DECLINE |
