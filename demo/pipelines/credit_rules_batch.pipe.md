# Credit Scoring Batch (referencing shared rules)

Read all applications for the current day, score them using the rules in `pipelines/credit_rules.pipe.md`, then write out the file.

~~~~toml pipeline
id = "credit_rules_batch"
version = "1.0.0"
owner = "risk-analytics-team"
param_sets = ["ps_dwh_storage"]

[params]
biz_date = { type = "date", default = "${sys.today_biz_date}" }
~~~~

### 1. Read Credit Applications (`src_apps` · `source.file`)

> **Upstream**: External file (`${env.raw_dir}/sample_credit_apps.csv`) ｜ **Downstream**: `rules`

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

### 2. Scoring Rules (`rules` · `subflow`)

> **Upstream**: `src_apps` ｜ **Downstream**: `snk_result`

~~~~toml node
id = "rules"
type = "subflow"
pipe = "pipelines/credit_rules.pipe.md"

[inputs]
apps = "src_apps"
~~~~

### 3. Write Results (`snk_result` · `sink.file`)

> **Upstream**: `rules.result` ｜ **Downstream**: `${env.out_dir}/credit_rules_${param.biz_date}.csv`

~~~~toml node
id = "snk_result"
type = "sink.file"
input = "rules.result"
uri = "${env.out_dir}/credit_rules_${param.biz_date}.csv"
~~~~
