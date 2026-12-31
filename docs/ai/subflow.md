# subflow: multiple pipelines sharing the same steps

This file is an executable pipeline, which references [data/split_amount.pipe.md](data/split_amount.pipe.md). Both files can be copied. Steps used by only one pipeline should not be made into a subflow.

## Steps

1. Write the subflow and save it as `pipelines/<id>.pipe.md`. It is a regular pipeline file; just add `[input.<name>]` and `outputs` under the `pipeline` section.
2. `clearpipe validate` and `clearpipe test` the subflow file. It cannot be `run` independently because the input is provided by the pipeline that references it.
3. Add a node with `type = "subflow"` to the main pipeline.
4. Execute `validate`, `lint`, `test`, and `run` on the main pipeline.

## Subflow File Header

```toml
id = "split_amount"
outputs = { ok = "tr_split.ok", small = "tr_split.small" }

[params]
min_amount = { type = "decimal(18, 2)", default = "0.01" }

[input.raw]
txn_id = "string!"
amount = "decimal(18, 2)!"
```

- `[input.raw]`: The name of the incoming data and the columns to be used; the type syntax is the same as `[schema]`. Within the file, treat it as a node by writing `input = "raw"`. If the following node has missing columns or different types, execution will stop.
- Old syntax `inputs = ["raw"]` only contains the name and is still available, but is not accepted by online services.
- `outputs`: The left side is the name used externally, and the right side is the node and output name within the file. Anything not written cannot be read externally.
- For expressions, write `amount` directly; do not write `raw.amount`.

## Main Pipeline

~~~~toml pipeline
id = "guide_subflow"

[params]
biz_date = { type = "date", default = "2026-12-22" }
~~~~

~~~~toml node
id = "src_txn"
type = "source.file"
uri = "docs/ai/data/acct_txn.csv"

[schema]
txn_id = "string!"
amount = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "split"
type = "subflow"
pipe = "docs/ai/data/split_amount.pipe.md"

[inputs]
raw = "src_txn"

[params]
min_amount = "60.00"
~~~~

~~~~toml node
id = "snk_ok"
type = "sink.file"
input = "split.ok"
uri = "data/out/guide_sub_ok_${param.biz_date}.csv"
~~~~

~~~~toml node
id = "snk_small"
type = "sink.file"
input = "split.small"
uri = "data/out/guide_sub_small_${param.biz_date}.csv"
~~~~

~~~~toml test
id = "cnt_rows"
type = "contract"
assert = "src_txn.COUNT() == snk_ok.COUNT() + snk_small.COUNT()"
~~~~

## Rules

1. `pipe` starts from the project root directory. Your file should be written as `pipelines/<id>.pipe.md`.
2. To the left of `[inputs]` is the subflow input name, and to the right is the main pipeline node. Every input must be connected.
3. Use `split.ok` to read results. If there is only one output, you can just write `split`.
4. `[params]` can be written as a fixed value or a single parameter like `"$biz_date"`. If not written, the main pipeline will use the parameter with the same name if it exists; otherwise, it will use the subflow default value.
5. The error message `split__tr_split` refers to the `tr_split` inside the file referenced by `split`. This must be changed in the subflow file.
6. For other systems to call the same set of rules in real-time, see [service.md](service.md).
7. If a subflow is modified, all pipelines referencing it will change. Before modifying, use `grep -rl "<subflow_filename>" pipelines` to find them; after modifying, `test` and `run` them one by one.
