# Phase 2 Bank Customer Master Data Governance Pipeline: Pre-Flight, Deduplication, HKID Validation, PII Tokenization, and SCD2 Layering

## 1. Pipeline Overview and Data Flow

This `.pipe.md` living documentation validates the core capabilities of **ClearPipe Phase 2 (non-Sequencer part)**:
- **Pre-Flight Check**: `src_cust` enforces checking for the existence of the `.done` trigger file.
- **Deduplication**: `dedup_cust` automatically deduplicates by `cust_id` and `upd_seq` to take the latest record.
- **HKID Validation and Graded PII Masking**: `tr_map` calls the built-in `check_hkid(hkid)`; the output end for bad rows enables `pii_policy = "tokenize"`, which automatically performs deterministic Tokenization of `cust_id` and `hkid`.
- **SCD Type 2 Active/History Physical Layering**: `scd2_cust` only compares against the active partition `active.parquet`, automatically generating `sk_id`, `eff_from`, `eff_to`, and `is_current`.
- **Circuit Breaker + Two-Phase Staging + Signed Audit Bundle**: Checks rejection rate thresholds before publish, and atomically outputs `_audit_<run_id>.json` containing a SHA-256 signature.

### 1.1 Data Flow Diagram (DAG)

```mermaid
flowchart LR
    src_cust["src_cust<br/>(source.file)"]
    dedup_cust["dedup_cust<br/>(transform.dedup)"]
    tr_map["tr_map<br/>(transform.map)"]
    scd2_cust["scd2_cust<br/>(transform.scd2)"]
    snk_cust_active["snk_cust_active<br/>(sink.file)"]
    snk_cust_reject["snk_cust_reject<br/>(sink.file)"]

    src_cust --> dedup_cust
    dedup_cust --> tr_map
    tr_map -->|valid| scd2_cust
    scd2_cust --> snk_cust_active
    tr_map -->|reject| snk_cust_reject
```

### 1.2 Pipeline Configuration and Parameters

~~~~toml pipeline
id = "bank_phase2_demo"
version = "0.3.0"
owner = "dwh-governance-team"
deterministic = true
param_sets = ["ps_dwh_storage"]
tags = ["phase2", "banking", "pii", "scd2", "preflight"]

[params]
biz_date = { type = "date", default = "${sys.today_biz_date}" }
~~~~

---

## 2. Custom Functions

(This pipeline directly uses the built-in pure Rust SIMD function `check_hkid`.)

---

## 3. Node Definitions

### 3.1 Read customer files containing duplicate and abnormal HKID (`src_cust` · `source.file`)

> **Upstream**: External files (`${env.raw_dir}/sample_cust_dups.csv` + `.done`) ｜ **Downstream**: `dedup_cust`

~~~~toml node
id = "src_cust"
type = "source.file"
uri = "${env.raw_dir}/sample_cust_dups.csv"
preflight = { require_done_file = true }

[schema]
cust_id   = "string! pii"
cust_tier = "string!"
hkid      = "string! pii"
upd_seq   = "int64!"
~~~~

---

### 3.2 Customer Primary Key Deduplication (`dedup_cust` · `transform.dedup`)

> **Upstream**: `src_cust` ｜ **Downstream**: `tr_map`

~~~~toml node
id = "dedup_cust"
type = "transform.dedup"
input = "src_cust"
keys = ["cust_id"]
order_by = ["upd_seq asc"]
keep = "last"
~~~~

---

### 3.3 HKID Validation and Graded PII Tokenize Split (`tr_map` · `transform.map`)

> **Upstream**: `dedup_cust` ｜ **Downstream**: `scd2_cust` (valid), `snk_cust_reject` (reject + tokenize)

~~~~toml node
id = "tr_map"
type = "transform.map"
input = "dedup_cust"
routing = "first_match"

[outputs.valid]
when = "check_hkid(hkid)"
unmapped = "drop"

[outputs.reject]
otherwise = true
unmapped = "drop"
pii_policy = "tokenize"
~~~~

#### Mapping: `tr_map.valid`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `cust_id` | `string` | `cust_id` | Customer ID (PII) |
| `cust_tier` | `string` | `cust_tier` | customer tier |
| `hkid` | `string` | `hkid` | ID Number (PII) |

#### Mapping: `tr_map.reject`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `cust_id` | `string` | `cust_id` | Auto Tokenize |
| `cust_tier` | `string` | `cust_tier` | customer tier |
| `hkid` | `string` | `hkid` | Auto Tokenize |
| `_reject_reason` | `string` | `'INVALID_HKID'` | Validation failure reason |

---

### 3.4 Customer Master SCD2 Active/History Layering (`scd2_cust` · `transform.scd2`)

> **Upstream**: `tr_map.valid` ｜ **Downstream**: `snk_cust_active`

~~~~toml node
id = "scd2_cust"
type = "transform.scd2"
input = "tr_map.valid"
target_uri = "${env.out_dir}/dim_cust_scd2"
business_keys = ["cust_id"]
tracked_cols = ["cust_tier", "hkid"]
eff_from_col = "eff_from"
eff_to_col = "eff_to"
is_current_col = "is_current"
surrogate_key_col = "sk_id"
biz_date_param = "biz_date"
~~~~

---

### 3.5 Write Active Customer Master (`snk_cust_active` · `sink.file`)

> **Upstream**: `scd2_cust` ｜ **Downstream**: Parquet (`${env.out_dir}/phase2_${param.biz_date}_cust_active.parquet`)

~~~~toml node
id = "snk_cust_active"
type = "sink.file"
input = "scd2_cust"
uri = "${env.out_dir}/phase2_${param.biz_date}_cust_active.parquet"
commit_protocol = "two_phase_staging"
circuit_breaker = { max_reject_rate = 0.80 }
~~~~

---

### 3.6 Write Tokenization Exception Isolation Table (`snk_cust_reject` · `sink.file`)

> **Upstream**: `tr_map.reject` ｜ **Downstream**: Parquet (`${env.out_dir}/phase2_${param.biz_date}_cust_reject.parquet`)

~~~~toml node
id = "snk_cust_reject"
type = "sink.file"
input = "tr_map.reject"
uri = "${env.out_dir}/phase2_${param.biz_date}_cust_reject.parquet"
commit_protocol = "two_phase_staging"
~~~~

## 4. Automated Unit Tests

### 4.1 Test HKID Validation Split (`tc_hkid_map`)

> **Test Target**: `tr_map` ｜ **Comparison Mode**: `exact`

~~~~toml test
id = "tc_hkid_map"
target = "tr_map"
match_mode = "exact"
~~~~

#### Input: `tc_hkid_map.main`

| cust_id | cust_tier | hkid | upd_seq |
| :--- | :--- | :--- | ---: |
| C100 | PREMIER | A123456(3) | 2 |
| C400 | RETAIL | A123456(9) | 1 |

#### Expect: `tc_hkid_map.valid`

| cust_id | cust_tier | hkid |
| :--- | :--- | :--- |
| C100 | PREMIER | A123456(3) |

#### Expect: `tc_hkid_map.reject`

| cust_id | cust_tier | hkid | _reject_reason |
| :--- | :--- | :--- | :--- |
| C400 | RETAIL | A123456(9) | INVALID_HKID |
