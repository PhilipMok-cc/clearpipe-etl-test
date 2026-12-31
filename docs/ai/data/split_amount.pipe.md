# Split by minimum amount (subflow)

Referenced by `docs/ai/subflow.md` and `docs/ai/service.md`. `raw` is the data passed from the pipeline referencing it.

~~~~toml pipeline
id = "split_amount"
outputs = { ok = "tr_split.ok", small = "tr_split.small" }

[params]
min_amount = { type = "decimal(18, 2)", default = "0.01" }

[input.raw]
txn_id = "string!"
amount = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "tr_split"
type = "transform.map"
input = "raw"

[outputs.ok]
when = "amount >= $min_amount"

[outputs.small]
otherwise = true
~~~~

#### Mapping: `tr_split.ok`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `txn_id` | `string` | `txn_id` | |
| `amount` | `decimal(18, 2)` | `amount` | |

#### Mapping: `tr_split.small`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `txn_id` | `string` | `txn_id` | |
| `amount` | `decimal(18, 2)` | `amount` | |

~~~~toml test
id = "tc_split"
target = "tr_split"

[params]
min_amount = "10.00"
~~~~

#### Input: `tc_split.main`

| txn_id | amount |
| :--- | ---: |
| T1 | 10.00 |
| T2 | 9.99 |

#### Expect: `tc_split.ok`

| txn_id | amount |
| :--- | ---: |
| T1 | 10.00 |

#### Expect: `tc_split.small`

| txn_id | amount |
| :--- | ---: |
| T2 | 9.99 |
