# Daily Customer Aggregation: Join, Lookup, Aggregate, Union Demo

## 1. Pipeline Overview

First, look up exchange rates by transaction time and split records where rates are not found; then add customer level and aggregate, finally adding a total row. Can be executed without a database.

~~~~toml pipeline
id = "account_summary"
version = "1.0.0"
owner = "dwh-core-team"
param_sets = ["ps_dwh_storage"]
tags = ["demo", "join", "lookup", "aggregate", "union"]

[params]
biz_date = { type = "date", default = "${sys.today_biz_date}" }
~~~~

---

## 2. Source

### 2.1 Transaction `src_txn`

~~~~toml node
id = "src_txn"
type = "source.file"
uri = "${env.raw_dir}/sample_txn.csv"

[schema]
txn_id   = "string!"
cust_id  = "string!"
amount   = "decimal(18, 2)?"
currency = "string!"
txn_ts   = "timestamp!"
~~~~

### 2.2 Exchange Rate `src_fx`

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

### 2.3 Customer `src_cust`

~~~~toml node
id = "src_cust"
type = "source.file"
uri = "${env.raw_dir}/sample_cust.csv"

[schema]
cust_id   = "string!"
cust_tier = "string!"
risk_flag = "boolean!"
~~~~

---

## 3. Transformation

### 3.1 Lookup exchange rate by transaction time `lk_fx`

~~~~toml node
id = "lk_fx"
type = "transform.lookup"
main = "src_txn"
ref = "src_fx"
keys = ["currency"]
select = ["fx_rate"]
on_miss = "reject"

[range]
value = "txn_ts"
from = "eff_from"
to = "eff_to"
~~~~

### 3.2 Add customer level `jn_cust`

~~~~toml node
id = "jn_cust"
type = "transform.join"
left = "lk_fx"
right = "src_cust"
how = "left"
keys = ["cust_id"]
select = ["cust_tier"]
~~~~

### 3.3 Aggregate by customer and currency `ag_cust`

~~~~toml node
id = "ag_cust"
type = "transform.aggregate"
input = "jn_cust"
group_by = ["cust_id", "currency"]

[results]
total_amount = "sum(amount)"
txn_count = "count(*)"
~~~~

### 3.4 Total by currency `ag_ccy`

~~~~toml node
id = "ag_ccy"
type = "transform.aggregate"
input = "jn_cust"
group_by = ["currency"]

[results]
total_amount = "sum(amount)"
txn_count = "count(*)"
~~~~

### 3.5 Union details and totals `un_all`

The total row does not have a customer number, so the missing columns are filled with null values.

~~~~toml node
id = "un_all"
type = "transform.union"
inputs = ["ag_cust", "ag_ccy"]
mode = "all"
missing_columns = "null_fill"
~~~~

---

## 4. Output

### 4.1 Summary `snk_summary`

~~~~toml node
id = "snk_summary"
type = "sink.file"
input = "un_all"
uri = "${env.out_dir}/account_summary_${param.biz_date}.csv"
~~~~

### 4.2 Transactions without exchange rate `snk_no_rate`

~~~~toml node
id = "snk_no_rate"
type = "sink.file"
input = "lk_fx.reject"
uri = "${env.out_dir}/account_summary_no_rate_${param.biz_date}.csv"
~~~~

---

## 5. Test

### 5.1 Keep transactions when customer not found, order unchanged (`tc_jn_cust`)

~~~~toml test
id = "tc_jn_cust"
target = "jn_cust"
match_mode = "exact"
~~~~

#### Input: `tc_jn_cust.left`

| txn_id | cust_id |
| :--- | :--- |
| T1 | C2 |
| T2 | C9 |
| T3 | C1 |

#### Input: `tc_jn_cust.right`

| cust_id | cust_tier |
| :--- | :--- |
| C1 | PREMIER |
| C2 | RETAIL |

#### Expect: `tc_jn_cust.out`

| txn_id | cust_id | cust_tier |
| :--- | :--- | :--- |
| T1 | C2 | RETAIL |
| T2 | C9 | NULL |
| T3 | C1 | PREMIER |
