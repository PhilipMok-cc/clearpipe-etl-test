# Demo: EOD (`demo_eod`)

## 1. Schedule Settings

Transaction enrichment and customer summary run first; EOD reconciliation starts only after both are complete.

~~~~toml schedule
id = "demo_eod"
calendar = "hkg"
start = "22:00"
previous = "required"
run_on = "local"

[params]
region = "HK"   # Parameters not declared in the pipeline will be automatically skipped
~~~~

## 2. Job Overview

| Job | Type | Upstream Dependency | Condition |
| --- | --- | --- | --- |
| Transaction enrichment | pipeline | None | File ${env.raw_dir}/sample_txn.csv |
| Customer summary | pipeline | None | None |
| EOD reconciliation | pipeline | Transaction enrichment, Customer summary | None |

## 3. Job Definitions

### 3.1 Transaction enrichment (`enrich` · pipeline)

> **Upstream**: None ｜ **Downstream**: EOD reconciliation (`reconcile`)

Starts only when all transaction files are received.

~~~~toml job
id = "enrich"
pipeline = "demo_txn_enrich.pipe.md"
require = { all = [ { file = "${env.raw_dir}/sample_txn.csv" } ] }
~~~~

### 3.2 Customer summary (`summary` · pipeline)

> **Upstream**: None ｜ **Downstream**: EOD reconciliation (`reconcile`)

~~~~toml job
id = "summary"
pipeline = "account_summary.pipe.md"
~~~~

### 3.3 EOD reconciliation (`reconcile` · pipeline)

> **Upstream**: Transaction enrichment (`enrich`), Customer summary (`summary`) ｜ **Downstream**: None

~~~~toml job
id = "reconcile"
pipeline = "bank_eod_phase1.pipe.md"
after = ["enrich", "summary"]
~~~~
