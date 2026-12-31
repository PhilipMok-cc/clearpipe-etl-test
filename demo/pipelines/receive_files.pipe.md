# Loading files (Shared for multiple formats)

Used by `services/receive_files.svc.md`. The service finds the format file by filename, then passes `file`, `format`, and the `biz_date` from the filename to this pipeline. To add a new file type, simply add a format file to `formats/received/`.

This demonstration writes to a file. In production, replace 3.2 with `sink.db` and write `table = "public.${param.format}"`; use `mode = "merge"` for the master file and `mode = "replace"` for daily details.

## 1. Pipeline Settings

~~~~toml pipeline
id = "receive_files"
version = "1.0.0"
owner = "data-platform"
param_sets = ["ps_dwh_storage"]

[params]
file   = { type = "string", required = true }
format = { type = "string", required = true }
biz_date = { type = "date", required = true }
~~~~

## 3. Node Definitions

### 3.1 Read by format file (`src_file` · `source.file`)

> **Upstream**: External file ｜ **Downstream**: `snk_file`

~~~~toml node
id = "src_file"
type = "source.file"
uri = "${param.file}"
format_file = "formats/received/${param.format}.format.md"
~~~~

### 3.2 Write (`snk_file` · `sink.file`)

> **Upstream**: `src_file` ｜ **Downstream**: `data/out/received/`

~~~~toml node
id = "snk_file"
type = "sink.file"
input = "src_file"
uri = "${env.out_dir}/received/${param.format}_${param.biz_date}.csv"
~~~~
