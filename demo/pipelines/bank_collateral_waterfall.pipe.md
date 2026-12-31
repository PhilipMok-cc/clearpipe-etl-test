# Bank Basel CRM Collateral Multi-pass Waterfall pipeline (`transform.waterfall`)

## 1. Pipeline Overview and Data Flow

This `.pipe.md` living document showcases the **ClearPipe Native Pure Rust Collateral Allocation Operator (`transform.waterfall`)**, which completely replaces traditional Oracle PL/SQL Cursor loops:
- **Automated Union-Find**: Automatically clusters cross-collateralized loans and collateral into independent guarantee groups (`GRP_L001`, `GRP_L900`). Groups are completely isolated, while deduction within a group follows strict row-by-row ordering.
- **Multi-Pass Mixed Priority Waterfall**:
  1. **`tier1_first_charge` (`priority`)**: First charge deduction follows a fixed order of `rw_saving DESC, maturity_days ASC` per pair, supporting single-pair **Haircut/FX conversion rate (`efficiency`)** and **single-pair coverage limit (`link_cap`)**.
  2. **`tier2_second_charge` (`pro_rata`)**: Second charge is allocated by weighted proportion. When the loan limit is reached, the overflow automatically enters the next Water-filling round, using the **Largest Remainder Method** to ensure precision down to one cent for conservation.
- **Triple Output (Details + Dual Residuals)**: Generates `.allocations` (allocation details), `.demand_residuals` (uncovered exposure), and `.supply_residuals` (unused collateral balance) in one pass.

### 1.1 Data Flow Diagram (DAG)

```mermaid
flowchart LR
    src_collaterals["src_collaterals<br/>(source.file)"]
    src_exposures["src_exposures<br/>(source.file)"]
    src_pledges["src_pledges<br/>(source.file)"]
    wf_collateral["wf_collateral<br/>(transform.waterfall)"]
    snk_allocations["snk_allocations<br/>(sink.file)"]
    snk_unsecured_exp["snk_unsecured_exp<br/>(sink.file)"]
    snk_unused_col["snk_unused_col<br/>(sink.file)"]

    src_collaterals -->|supply| wf_collateral
    src_exposures -->|demand| wf_collateral
    src_pledges -->|links| wf_collateral
    wf_collateral -->|allocations| snk_allocations
    wf_collateral -->|demand_residuals| snk_unsecured_exp
    wf_collateral -->|supply_residuals| snk_unused_col
```

### 1.2 Pipeline Configuration and Parameters

~~~~toml pipeline
id = "bank_collateral_waterfall"
version = "1.0.0"
owner = "credit-risk-rwa-team"
deterministic = true
param_sets = ["ps_dwh_storage"]
tags = ["waterfall", "collateral", "basel-crm", "banking"]

[params]
biz_date = { type = "date", default = "${sys.today_biz_date}" }
~~~~

---

## 2. Custom Functions

(The core of this pipeline, M:N multi-pass deduction and rounding error conservation, is executed directly by pure Rust fixed-point integers in `transform.waterfall`.)

---

## 3. Node Definitions

### 3.1 Read Collateral Available Balance (`src_collaterals` · `source.file`)

> **Upstream**: External file (`${env.raw_dir}/sample_wf_collaterals.csv`) ｜ **Downstream**: `wf_collateral` (`supply`)

~~~~toml node
id = "src_collaterals"
type = "source.file"
uri = "${env.raw_dir}/sample_wf_collaterals.csv"

[schema]
col_id     = "string!"
cust_group = "string!"
col_type   = "string!"
avail_amt  = "decimal(18, 2)!"
~~~~

---

### 3.2 Read credit exposures (`src_exposures` · `source.file`)

> **Upstream**: External file (`${env.raw_dir}/sample_wf_exposures.csv`) ｜ **Downstream**: `wf_collateral` (`demand`)

~~~~toml node
id = "src_exposures"
type = "source.file"
uri = "${env.raw_dir}/sample_wf_exposures.csv"

[schema]
exp_id        = "string!"
cust_group    = "string!"
facility_type = "string!"
exp_amt       = "decimal(18, 2)!"
~~~~

---

### 3.3 Read valid collateral pairings and priority (`src_pledges` · `source.file`)

> **Upstream**: External file (`${env.raw_dir}/sample_wf_pledges.csv`) ｜ **Downstream**: `wf_collateral` (`links`)

~~~~toml node
id = "src_pledges"
type = "source.file"
uri = "${env.raw_dir}/sample_wf_pledges.csv"

[schema]
col_id        = "string!"
exp_id        = "string!"
lien_rank     = "string!"
rw_saving     = "int64!"
maturity_days = "int64!"
efficiency    = "decimal(18, 4)!"
link_cap      = "decimal(18, 2)?"
weight        = "decimal(18, 4)?"
~~~~

---

### 3.4 Multi-round collateral waterfall allocation engine (`wf_collateral` · `transform.waterfall`)

> **Upstream**: `src_collaterals` (`supply`), `src_exposures` (`demand`), `src_pledges` (`links`) ｜ **Downstream**: `snk_allocations`, `snk_unsecured_exp`, `snk_unused_col`

~~~~toml node
id = "wf_collateral"
type = "transform.waterfall"
supply = "src_collaterals"
demand = "src_exposures"
links = "src_pledges"
supply_key = "col_id"
supply_amt = "avail_amt"
demand_key = "exp_id"
demand_amt = "exp_amt"
link_supply_key = "col_id"
link_demand_key = "exp_id"
link_cap_col = "link_cap"
link_eff_col = "efficiency"
link_weight_col = "weight"
link_pass_col = "lien_rank"
scale = 2

[[passes]]
name = "tier1_first_charge"
mode = "priority"
filter_value = "1"
order_by = ["rw_saving DESC", "maturity_days ASC", "exp_id ASC"]

[[passes]]
name = "tier2_second_charge"
mode = "pro_rata"
filter_value = "2"
max_rounds = 16
~~~~

---

### 3.5 Output collateral allocation audit details (`snk_allocations` · `sink.file`)

> **Upstream**: `wf_collateral.allocations` ｜ **Downstream**: CSV output (`${env.out_dir}/wf_${param.biz_date}_allocations.csv`)

~~~~toml node
id = "snk_allocations"
type = "sink.file"
input = "wf_collateral.allocations"
uri = "${env.out_dir}/wf_${param.biz_date}_allocations.csv"
commit_protocol = "two_phase_staging"
~~~~

---

### 3.6 Output uncovered exposure balance (`snk_unsecured_exp` · `sink.file`)

> **Upstream**: `wf_collateral.demand_residuals` ｜ **Downstream**: CSV output (`${env.out_dir}/wf_${param.biz_date}_unsecured_exp.csv`)

~~~~toml node
id = "snk_unsecured_exp"
type = "sink.file"
input = "wf_collateral.demand_residuals"
uri = "${env.out_dir}/wf_${param.biz_date}_unsecured_exp.csv"
commit_protocol = "two_phase_staging"
~~~~

---

### 3.7 Output remaining available collateral (`snk_unused_col` · `sink.file`)

> **Upstream**: `wf_collateral.supply_residuals` ｜ **Downstream**: CSV output (`${env.out_dir}/wf_${param.biz_date}_unused_col.csv`)

~~~~toml node
id = "snk_unused_col"
type = "sink.file"
input = "wf_collateral.supply_residuals"
uri = "${env.out_dir}/wf_${param.biz_date}_unused_col.csv"
commit_protocol = "two_phase_staging"
~~~~

---

## 4. Automated Unit Testing and Conservation Verification (Tests & Contracts)

### 4.1 Test two rounds of collateral allocation and 1-cent rounding error conservation (`tc_wf_collateral`)

~~~~toml test
id = "tc_wf_collateral"
target = "wf_collateral"
match_mode = "subset"
~~~~

#### Input: `tc_wf_collateral.supply`

| col_id | avail_amt |
| :--- | ---: |
| `COL_CASH` | 100000.00 |
| `COL_PROP` | 100000.00 |
| `COL_SME` | 50000.00 |

#### Input: `tc_wf_collateral.demand`

| exp_id | exp_amt |
| :--- | ---: |
| `L001` | 100000.00 |
| `L002` | 60000.00 |
| `L003` | 60000.00 |
| `L900` | 80000.00 |

#### Input: `tc_wf_collateral.links`

| col_id | exp_id | lien_rank | rw_saving | maturity_days | efficiency | link_cap | weight |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `COL_CASH` | `L001` | `1` | 100 | 180 | 0.8000 | 50000.00 | NULL |
| `COL_CASH` | `L002` | `1` | 50 | 90 | 1.0000 | NULL | NULL |
| `COL_PROP` | `L001` | `2` | 20 | 180 | 1.0000 | NULL | 1.0000 |
| `COL_PROP` | `L002` | `2` | 20 | 90 | 1.0000 | NULL | 1.0000 |
| `COL_PROP` | `L003` | `2` | 20 | 365 | 1.0000 | NULL | 1.0000 |
| `COL_SME` | `L900` | `1` | 100 | 120 | 1.0000 | NULL | NULL |

#### Expect: `tc_wf_collateral.demand_residuals`

| group_id | exp_id | orig_amt | covered_amt | remaining_amt |
| :--- | :--- | ---: | ---: | ---: |
| `GRP_L001` | `L001` | 100000.00 | 88750.01 | 11249.99 |
| `GRP_L001` | `L002` | 60000.00 | 60000.00 | 0.00 |
| `GRP_L001` | `L003` | 60000.00 | 38749.99 | 21250.01 |
| `GRP_L900` | `L900` | 80000.00 | 50000.00 | 30000.00 |

#### Expect: `tc_wf_collateral.supply_residuals`

| group_id | col_id | orig_amt | used_amt | remaining_amt |
| :--- | :--- | ---: | ---: | ---: |
| `GRP_L001` | `COL_CASH` | 100000.00 | 100000.00 | 0.00 |
| `GRP_L001` | `COL_PROP` | 100000.00 | 100000.00 | 0.00 |
| `GRP_L900` | `COL_SME` | 50000.00 | 50000.00 | 0.00 |
