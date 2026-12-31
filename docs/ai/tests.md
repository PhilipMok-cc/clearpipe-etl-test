# Test and reconciliation

`clearpipe test <file or folder>` only tests using small tables within the documentation and does not read real files. `clearpipe run` is required to execute reconciliation.

## Test a node

```
~~~~toml test
id = "tc_map"
target = "tr_map"
~~~~
```

Followed by tables, with titles `` #### Input: `<test id>.<input name>` `` and `` #### Expect: `<test id>.<output name>` ``. See the complete example in [flow.md](flow.md).

| target type | Input name | Expect name |
| --- | --- | --- |
| `transform.map` | `main` | name of each output |
| `transform.sql` | name to the left of `[inputs]` | `out` |
| `transform.join` | `left`, `right`; `[[more]]` are `right2`, `right3`… | `out` |
| `transform.lookup` | `main`, `ref`; `[[more]]` are `ref2`, `ref3`… | `out`, `reject` |
| `transform.change_capture` | `before`, `after` | `out` |
| `transform.union` | id of each upstream node, replace `.` with `_` | `out` |
| `transform.aggregate`, `transform.pivot`, `transform.unpivot`, `transform.surrogate_key`, `transform.fsm` | `main` | `out` |
| `transform.waterfall` | `supply`, `demand`, `links` | `allocations`, `demand_residuals`, `supply_residuals` |

`source.file` with `format_file` can be tested by writing `file = "filename"`, see [formats.md](formats.md). Other `source.*`, `sink.*`, `transform.dedup`, and `transform.scd2` cannot be tested this way; please use `clearpipe debug … --peek`.

Rules:

1. Input only needs the columns used by the node.
2. Expect must list all output columns. To only verify specific columns, add `match_mode = "subset"`; the number of rows must remain the same.
3. The order of rows does not affect the result.
4. The `reject` for `transform.lookup` includes all columns of the main file plus `_reject_reason`.
5. The decimal places of the amount must match the type: for `decimal(18, 2)`, write `5.00`, do not write `5`.
6. If the type is not apparent (e.g., all null values), the header can include the type, such as `| amount decimal(18, 2) |`.
7. To specify parameters, add `[params]` at the end of the configuration section, for example `min_amount = "0.01"`. Nodes using `$biz_date` must specify the date here.

## Test Custom Functions

`target = "fn:<function_name>"`, the table title is `` #### Cases: `<test id>` ``, and columns are the function parameters plus `expect`. Example: `pipelines/demo_txn_enrich.pipe.md`. Functions are written in a `~~~~toml fn` block; see [formats.md](formats.md) for syntax. They can also be written within the pipeline file for use by the pipeline's `expr` and SQL.

## Test Entire Pipeline

`type = "flow"` replaces all `source.*` with tables and runs from start to finish. It does not write files or connect to a database, and it will also execute reconciliation contracts (`on_fail = "warn"` is not treated as a failure).

```
~~~~toml test
id = "tc_flow"
type = "flow"
tolerance = "0.01"          # Optional; use relative_tolerance for relative error
[params]                    # Optional
biz_date = "2025-12-31"
~~~~
#### Input: `tc_flow.src_txn`
| txn_id | amount |
| :--- | ---: |
| T1 | 100.00 |
#### Expect: `tc_flow.snk_out`
| txn_id | amount |
| :--- | ---: |
| T1 | 100.00 |
```
- Every used source must have an `Input` (bad rows use `source.reject`, if not written it is treated as 0 rows); `Expect` must write the sink, node, or `node.output_name` and cannot be empty.
- Parameter files within a project (e.g., rates in `config/`) can read actual files directly: `read_files = ["src_rates"]`, no need to write `Input`. Do not do this for transaction data.
- When the source does not have `[schema]`, types can be written in the header (e.g., `| amount decimal(18, 2) | ccy string |`); when `[schema]` exists, missing columns must be filled with empty values, and extra columns are not allowed.
- `exec.db`, `transform.scd2`, and `transform.surrogate_key` are not supported. `tolerance`/`relative_tolerance` can also be used for general node testing, only relaxing decimal and floating-point columns.

## Reconciliation

Reconcile before publishing output. If they do not match, stop; production output will not change.

- Row count: `src_txn.COUNT() == snk_a.COUNT() + snk_b.COUNT()`
- If the source has `[on_parse_error]`: `src_txn.RAW_COUNT() == snk_a.COUNT() + snk_b.COUNT() + snk_bad_rows.COUNT()`
- Amount by currency: `src_txn.GROUP_BY(currency).SUM(amount) == snk_a.GROUP_BY(currency).SUM(amount) + snk_b.GROUP_BY(currency).SUM(amount)`

- Comparison with numbers: `snk_bad.COUNT() == 0` (no bad rows), `src_txn.COUNT() >= 1` (cannot be an empty file), `snk_bad.COUNT() <= 100`
- Comparison of amount groups and numbers: `src_entry.GROUP_BY(currency).SUM(amount) == 0` (debits and credits offset for each currency)

Only `==`, `<=`, `>=`, and `+` can be used; `SUM` must be preceded by `GROUP_BY`. Row counts can only be compared with integers; do not add thousand separators to numbers. Upper limits are determined by the user; do not estimate them yourself. `validate` will check the syntax, node names, and known column names. Do not mix row counts and amounts in the same rule. Amounts can add `tolerance = "0.01"`. `on_fail` only accepts `"fail_job"` (default, stop) or `"warn"` (warn only).

The reconciliation results and numbers from each execution, along with executions stopped by reconciliation, are in the "Reconciliation Results" (`/checks`) page and also stored in `state/<environment>/checks/<data_date>/`.

## Comparison with legacy systems

```
clearpipe verify-parity --legacy old.csv --candidate new.csv --keys txn_id
```

`PARITY PASS` means they are the same. Allowed error for amount: `--tolerance 0.01`.

Columns are matched by name; case and order do not matter. Leave out columns such as the time of loading with `--skip load_time`. `missing in candidate` lists the columns that match nothing, and with any of them the result is never `PASS`; ask the user which column belongs to which, do not guess.

When they differ, look at `Kinds of difference` first: differences of the same kind (only leading zeros, plus and minus reversed, 0.01 apart, only the old side has the row, and so on) are together, most rows first.

- `all have src = 'CORE2'` is what these rows share; look first at the step that handles this value. When nothing is written, nothing was found: do not guess.
- `changes the total of …` is how much this kind changes a total. All kinds together make the whole difference of the total (without the small differences that `--tolerance` allowed).
- A row with differences in two columns counts in both kinds.
- Name columns with personal data with `--pii-cols`; otherwise the examples show the real values.

Do not raise `--tolerance` to make the result pass; whether a difference is acceptable is for the user to decide.
