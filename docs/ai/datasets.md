# Pass data to another pipeline (dataset) by name

Intermediate files written by one pipeline and read by another use names instead of paths. The system determines where the files are stored, the filename, and the format (Parquet). The source files and files passed to other systems still use `uri`.

## Write

Use `dataset` instead of `uri` in `sink.file`. The pipeline must have the `biz_date` parameter, and the system will save one copy every business day:

````markdown
# Daily customer (`guide_ds_load`)

~~~~toml pipeline
id = "guide_ds_load"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

~~~~toml node
id = "src_cust"
type = "source.file"
uri = "data/sample_cust.csv"

[schema]
cust_id = "string! pii"
cust_tier = "string"
risk_flag = "boolean"
~~~~

~~~~toml node
id = "snk_cust"
type = "sink.file"
input = "src_cust"
dataset = "risk.guide_customer"
~~~~
````

## Read

Use the same name in `source.file`. No need to write `[schema]`: columns, types, and `pii` are known by the writing pipeline, and `validate` will check them.

`````markdown
# Customer count per level (`guide_ds_count`)

~~~~toml pipeline
id = "guide_ds_count"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

~~~~toml node
id = "src_cust"
type = "source.file"
dataset = "risk.guide_customer"
~~~~

~~~~toml node
id = "tr_count"
type = "transform.aggregate"
input = "src_cust"
group_by = ["cust_tier"]

[results]
customers = "count(*)"
~~~~

~~~~toml node
id = "snk_count"
type = "sink.file"
input = "tr_count"
uri = "data/out/guide_ds_count_${param.biz_date}.csv"
~~~~
`````

## Rules

1. The name is "prefix.name", using only lowercase English, numbers, and `_`, for example `risk.customer`. The prefix is used for classification; do not write paths.
2. You cannot write `uri`, `connection`, `format`, or `format_file` at the same time.
3. A dataset is written by only one pipeline.
4. If `date` is not written, it reads the same `biz_date`. For the previous business day, use `date = "previous"`; for a specific date, use `date = "2026-12-22"`; to be determined by a parameter, use `date = "${param.base_date}"`.
5. When executing separately by region, the writing side adds `part = "${param.region}"` to write a copy for each. The reading side reads everything if `part` is not written, and only reads one part if it is written.
6. If the writing pipeline does not have `biz_date`, the dataset will only have one copy, which is overwritten every time.
7. Inside a schedule, a read job must include `after = ["write job id"]`. For a schedule using `date = "previous"`, you must include `previous = "required"`.
8. You cannot write `FROM risk.customer` directly in `transform.sql`. Read it via `source.file` first, then reference it in `[inputs]`.

## View

```bash
clearpipe dataset list
clearpipe query "SELECT * FROM risk.guide_customer WHERE _biz_date = '2026-12-22' LIMIT 20"
```

`_biz_date` and `_part` are derived from the filename. Columns marked as `pii` will be replaced with codes. `query` is read-only and will not modify data.
