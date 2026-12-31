# Data Dictionary: Where each column comes from

```
clearpipe dictionary
```

Scan the entire project `pipelines/` without executing the pipeline to generate two files:

| File | Purpose |
| --- | --- |
| `data_dictionary.md` | Commit to git; when changing a pipeline, you can see which column sources have changed |
| `data_dictionary.xlsx` | For viewing and filtering; contains six pages |

Default location is the project folder; use `--out docs` to place them elsewhere. Both files are regenerated every time; do not edit manually. If the content is incorrect, modify the pipeline and rerun.

You can also view it without files: `clearpipe ui` Build → Data dictionary; the content is the same and you can search for columns.

## What you see

Mainly tables written to the database and output files. Each column contains:

| Column | Content |
| --- | --- |
| Type | Type |
| Description | Description, see next section |
| Comes from | The original source table or file, and the source column. Even if renamed several times or passed through several pipelines, it will trace back to the original |
| How | Intermediate formulas, in sequential order |
| PII | `yes` is personal data; `masked` is already masked or replaced with a code |

Other Excel pages:

| Page | Content |
| --- | --- |
| Sources | Columns of source tables and files |
| Where used | Reverse lookup: which tables and files are affected if a certain source column is changed |
| Datasets | Datasets between pipelines, these are just intermediate stations, so they are kept separately |
| Unclear | Undisclosed parts and reasons |
| Last runs | The actual files and tables read/written, and the number of rows for the last five runs of each pipeline |

## Where to write descriptions

No need to maintain a separate copy. Descriptions are taken from existing locations and will follow columns with unchanged content to downstream:

- Comments after each column in `[schema]` or `[columns]`: `cust_id = "string! pii"  # customer ID`
- `note` in format files
- `note` in Mapping tables

## How to connect pipelines

If one pipeline writes and another pipeline reads the same thing, they will be connected:

- The same dataset name
- The same `connection` and the same table name (case-insensitive)
- Identical file path syntax before parameter substitution, for example, both sides are `${env.out_dir}/cust_${param.biz_date}.parquet`

Different path syntax, for example, one side uses parameters and the other uses `*`; you cannot tell if it is the same file just by looking at the pipeline. After execution, the system will use execution logs to connect them: by seeing which pipeline actually read the file written by the other.

`INSERT … SELECT`, `CREATE TABLE … AS`, and `UPDATE` within `exec.db`, `pre_sql`, and `post_sql` will be analyzed.

## Invisible Areas

The following will be marked as `unclear` with reasons; no guessing will be performed:

- Stored procedures (`CALL`), `MERGE`, and scripts executed via a node's `command`
- Tables written by other systems: tracking stops at that table
- `SELECT *` reading a source without a specified `[schema]`, where that source was not written by this project
- Pipelines with errors will have their names listed, but contents are not included
- A pipeline that is only marked `unfinished` is included, and each thing still to be done is listed here. Its contents may change when it is finished

If the type is unclear, it will be left blank. Most types are calculated from the pipeline; others are taken from the most recent execution.

## Personal Data

For `pii`, marking it once at the first point of ingestion is sufficient. If it is renamed, the formula is changed, or it passes through another pipeline (dataset, file, or table), `lint` will still check it as personal data. Columns in format files synthesized from personal data (`from` or `clean`) are also treated the same, except those masked with `mask_pii(…)`. If one pipeline marks a source column, the dictionary will treat all of them as personal data.

## Execution Logs

After each successful execution, a JSON file is written to `state/<environment>/runs/<pipeline>/`: parameters, which files and tables were read, which were written, columns, and row counts. No data content is included; values for parameter names containing `password`, `secret`, or `token` will be masked. The 200 most recent runs are kept for each pipeline. The audit file (`_audit_….json`) also includes the same read list.
