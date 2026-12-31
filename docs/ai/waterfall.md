# Allocate amounts by order or proportion (transform.waterfall)

Allocate limited supply (collateral, credit limit, a repayment, a cost) to multiple demands (loan, debt, department) until finished, ensuring every cent reconciles.

| Task | `mode` | Example |
| --- | --- | --- |
| Sequential order, previous ones must be fulfilled before the next | `priority` | [Repayment allocation](#repay), [Collateral allocation](#collateral) |
| Allocate by proportion, including remainders | `pro_rata` | [Cost allocation](#cost) |

Three inputs: `supply` is how much is available, `demand` is how much is needed, and `links` defines which supply can be given to which demand. Each pair is one row; no pair means no allocation. Please specify all key and amount columns (`supply_key`, `supply_amt`, `demand_key`, `demand_amt`) instead of relying on default values.

~~~~toml pipeline
id = "guide_waterfall"
param_sets = ["ps_dwh_storage"]

[params]
biz_date = { type = "date", default = "2026-12-22" }
~~~~

## Repayment allocation: earliest due date first; on the same day, fees first, then interest, finally principal {#repay}

~~~~toml node
id = "src_pay"
type = "source.file"
uri = "docs/ai/data/guide_payments.csv"

[schema]
pay_id   = "string!"
loan_id  = "string!"
paid_amt = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "src_due"
type = "source.file"
uri = "docs/ai/data/guide_dues.csv"

[schema]
due_id   = "string!"
loan_id  = "string!"
due_date = "date!"
kind     = "string!"
due_amt  = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "tr_due"
type = "transform.sql"
sql = """
SELECT due_id, loan_id, due_date, due_amt,
  CASE kind WHEN 'FEE' THEN 1 WHEN 'INTEREST' THEN 2 ELSE 3 END AS kind_rank
FROM d
"""

[inputs]
d = "src_due"
~~~~

~~~~toml node
id = "tr_pay_link"
type = "transform.sql"
sql = "SELECT p.pay_id, d.due_id FROM p JOIN d ON p.loan_id = d.loan_id"

[inputs]
p = "src_pay"
d = "src_due"
~~~~

~~~~toml node
id = "wf_repay"
type = "transform.waterfall"
supply = "src_pay"
demand = "tr_due"
links = "tr_pay_link"
supply_key = "pay_id"
supply_amt = "paid_amt"
demand_key = "due_id"
demand_amt = "due_amt"

[[passes]]
name = "repay"
mode = "priority"
order_by = ["due_date ASC", "kind_rank ASC"]
~~~~

~~~~toml node
id = "guide_repay"
type = "sink.file"
input = "wf_repay.allocations"
uri = "${env.out_dir}/guide_repay.csv"
~~~~

~~~~toml node
id = "guide_repay_left"
type = "sink.file"
input = "wf_repay.demand_residuals"
uri = "${env.out_dir}/guide_repay_left.csv"
~~~~

~~~~toml test
id = "tc_repay"
type = "flow"
match_mode = "subset"
read_files = ["src_cost", "src_dept", "wf_sup", "wf_dem", "wf_lnk"]
~~~~

#### Input: `tc_repay.src_pay`

| pay_id | loan_id | paid_amt |
| :--- | :--- | ---: |
| P1 | L1 | 1000.00 |

#### Input: `tc_repay.src_due`

| due_id | loan_id | due_date | kind | due_amt |
| :--- | :--- | :--- | :--- | ---: |
| A1 | L1 | 2026-12-01 | PRINCIPAL | 800.00 |
| B1 | L1 | 2026-11-01 | PRINCIPAL | 700.00 |
| C1 | L1 | 2026-11-01 | FEE | 50.00 |
| D1 | L1 | 2026-11-01 | INTEREST | 120.00 |

#### Expect: `tc_repay.guide_repay`

| due_id | pay_id | demand_covered |
| :--- | :--- | ---: |
| C1 | P1 | 50.00 |
| D1 | P1 | 120.00 |
| B1 | P1 | 700.00 |
| A1 | P1 | 130.00 |

## Cost allocation: divide by headcount, including remainders {#cost}

Weights are placed in a column within `links`. Each department has no upper limit, so set the demand amount to the total cost.

~~~~toml node
id = "src_cost"
type = "source.file"
uri = "docs/ai/data/guide_costs.csv"

[schema]
cost_id  = "string!"
cost_amt = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "src_dept"
type = "source.file"
uri = "docs/ai/data/guide_depts.csv"

[schema]
dept      = "string!"
headcount = "int!"
~~~~

~~~~toml node
id = "tr_cost_link"
type = "transform.sql"
sql = "SELECT c.cost_id, c.cost_id || '/' || d.dept AS share_id, d.dept, d.headcount, c.cost_amt FROM c CROSS JOIN d"

[inputs]
c = "src_cost"
d = "src_dept"
~~~~

~~~~toml node
id = "wf_cost"
type = "transform.waterfall"
supply = "src_cost"
demand = "tr_cost_link"
links = "tr_cost_link"
supply_key = "cost_id"
supply_amt = "cost_amt"
demand_key = "share_id"
demand_amt = "cost_amt"
link_weight_col = "headcount"

[[passes]]
name = "by_headcount"
mode = "pro_rata"
~~~~

~~~~toml node
id = "guide_cost"
type = "sink.file"
input = "wf_cost.allocations"
uri = "${env.out_dir}/guide_cost.csv"
~~~~

~~~~toml test
id = "tc_cost"
type = "flow"
match_mode = "subset"
read_files = ["src_pay", "src_due", "wf_sup", "wf_dem", "wf_lnk"]
~~~~

#### Input: `tc_cost.src_cost`

| cost_id | cost_amt |
| :--- | ---: |
| RENT | 100.00 |

#### Input: `tc_cost.src_dept`

| dept | headcount |
| :--- | ---: |
| HR | 1 |
| IT | 1 |
| OPS | 1 |

#### Expect: `tc_cost.guide_cost`

| share_id | demand_covered |
| :--- | ---: |
| RENT/HR | 33.34 |
| RENT/IT | 33.33 |
| RENT/OPS | 33.33 |

## Collateral allocation: two rounds with conversion rates and upper limits {#collateral}

~~~~toml node
id = "wf_sup"
type = "source.file"
uri = "${env.raw_dir}/sample_wf_collaterals.csv"

[schema]
col_id     = "string!"
cust_group = "string!"
col_type   = "string!"
avail_amt  = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "wf_dem"
type = "source.file"
uri = "${env.raw_dir}/sample_wf_exposures.csv"

[schema]
exp_id        = "string!"
cust_group    = "string!"
facility_type = "string!"
exp_amt       = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "wf_lnk"
type = "source.file"
uri = "${env.raw_dir}/sample_wf_pledges.csv"

[schema]
col_id        = "string!"
exp_id        = "string!"
lien_rank     = "string!"
rw_saving     = "int64!"
maturity_days = "int64!"
efficiency    = "decimal(18, 4)!"
link_cap      = "decimal(18, 2)?"
weight        = "decimal(18, 4)?"
~~~~

~~~~toml node
id = "wf"
type = "transform.waterfall"
supply = "wf_sup"
demand = "wf_dem"
links = "wf_lnk"
supply_key = "col_id"
supply_amt = "avail_amt"
demand_key = "exp_id"
demand_amt = "exp_amt"
link_cap_col = "link_cap"
link_eff_col = "efficiency"
link_weight_col = "weight"
link_pass_col = "lien_rank"

[[passes]]
name = "first_charge"
mode = "priority"
filter_value = "1"
order_by = ["rw_saving DESC", "maturity_days ASC"]

[[passes]]
name = "second_charge"
mode = "pro_rata"
filter_value = "2"
max_rounds = 16
~~~~

~~~~toml node
id = "snk_wf_alloc"
type = "sink.file"
input = "wf.allocations"
uri = "${env.out_dir}/guide_wf_allocations.csv"
~~~~

~~~~toml node
id = "snk_wf_dem"
type = "sink.file"
input = "wf.demand_residuals"
uri = "${env.out_dir}/guide_wf_demand_residuals.csv"
~~~~

~~~~toml node
id = "snk_wf_sup"
type = "sink.file"
input = "wf.supply_residuals"
uri = "${env.out_dir}/guide_wf_supply_residuals.csv"
~~~~

## All Settings

- **Configuration and Defaults**:
  - Required inputs: `supply`, `demand`, `links`.
  - Column names: `supply_key` (default `"col_id"`), `supply_amt` (`"avail_amt"`), `demand_key` (`"exp_id"`), `demand_amt` (`"exp_amt"`), `link_supply_key` (same as `supply_key`), `link_demand_key` (same as `demand_key`).
  - Optional pairing columns: `link_cap_col` (single pair cap, empty for no limit), `link_eff_col` (conversion rate, defaults to 1), `link_weight_col` (`pro_rata` weight, defaults to remaining demand amount), `link_pass_col` (round column, used with `filter_value`).
  - `scale`: decimal places for amount calculation and output (`0` to `9`). If not specified, it uses the maximum decimal places among `supply_amt`, `demand_amt`, and `link_cap_col`, with a minimum of `2`; processing stops if columns exceed 9 digits.
  - `[[passes]]`: If not specified, defaults to a single round with `name = "default_priority"` and `mode = "priority"`. Each round can set `name` (defaults to `pass_1`, etc.), `mode` (`"priority"` default or `"pro_rata"`), `filter_value` (filters `link_pass_col`), `order_by` (e.g., `["rw_saving DESC", "maturity_days ASC"]`, direction defaults to `ASC` if not specified, see the following ordering rules), and `max_rounds` (default `32`, maximum redistribution rounds for `pro_rata`).
- **Three outputs**:
  - `wf.allocations` (or write `wf` directly): `group_id` (`string`), `pass_name` (`string`), `<demand_key>` (`string`), `<supply_key>` (`string`), `supply_used` (`decimal(18, scale)`), `demand_covered` (`decimal(18, scale)`), `efficiency` (if conversion rate decimal `s <= 4`, it is `decimal(18, 4)`; otherwise `decimal(min(38, s + 14), s)`), `alloc_seq` (`int64`).
  - `wf.demand_residuals`: `group_id` (`string`), `<demand_key>` (`string`), `orig_amt`, `covered_amt`, `remaining_amt` (all are `decimal(18, scale)`).
  - `wf.supply_residuals`: `group_id` (`string`), `<supply_key>` (`string`), `orig_amt`, `used_amt`, `remaining_amt` (all are `decimal(18, scale)`).
- **Rounding and decimal places**: Available amount is rounded down to `scale` decimal places when multiplied by the conversion rate; deducted supply amount is rounded up. In `priority` mode, when supply reaches its limit (exhausted), the entire amount is deducted without leaving fragments. If a manually specified `scale` is less than the amount's decimal places, the extra digits will be rounded. The conversion rate has a maximum of 18 decimal places; exceeding this will cause an error (use `ROUND_HALF_UP(column, 18)` first and convert to `decimal(20, 18)` or less).
- **Ordering rules**:
  - `order_by` can use any column from the three inputs. The priority of matching one's own (which collateral is repaid first) is placed in `links`; the priority of the demand itself (which earliest maturity is repaid first) is placed in `demand`.
  - For columns with the same name, `links` is prioritized first, then `demand`, then `supply`. If both sides have columns with the same name, `clearpipe lint` will issue a warning; please rename one of the columns.
  - Numbers, dates, times, and text can all be sorted. Numbers within text columns are compared numerically. When using `ASC`, null values are placed last; when using `DESC`, null values are placed first.
  - If all are identical or `order_by` is not specified, it will be sorted by `<demand_key>` and `<supply_key>` in ascending order, then by the original row order of `links`.
  - `pro_rata` does not use `order_by`. It allocates supply item by item by incrementing `<supply_key>`; if the maximum residuals are identical, it sorts by `<demand_key>` ascending, then by the original row order of `links`.
- **Relay allocation**: Connect the `.demand_residuals` of the first node (using `remaining_amt` as `demand_amt`) to the second `transform.waterfall` to continue allocating the second type of resource.
- **Memory**: When it cannot fit, it will automatically write to temporary disk in segments by group, keeping the results and order unchanged. The keys for supply and demand, as well as the largest single group, must still be loaded into memory entirely. Therefore, do not use a common key to link all loans into a single group.
