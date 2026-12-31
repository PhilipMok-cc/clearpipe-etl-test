# One file per region

Used by the schedule in `docs/ai/schedule-more.md`.

~~~~toml pipeline
id = "guide_region"
param_sets = ["ps_dwh_storage"]

[params]
biz_date = { type = "date", default = "2026-12-22" }
region = { type = "string", default = "HK" }
~~~~

~~~~toml node
id = "src_txn"
type = "source.file"
uri = "${env.raw_dir}/sample_txn.csv"

[schema]
txn_id = "string!"
currency = "string!"
~~~~

~~~~toml node
id = "tr_region"
type = "transform.sql"
sql = "SELECT $region AS region, t.txn_id, t.currency FROM txn t"

[inputs]
txn = "src_txn"
~~~~

~~~~toml node
id = "snk_region"
type = "sink.file"
input = "tr_region"
uri = "${env.out_dir}/guide_region_${param.region}_${param.biz_date}.csv"
~~~~
