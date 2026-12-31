# Cross-row calculation (cumulative, compare with previous row, row number, consecutive days)

This document is also an executable pipeline. This type of calculation uses `transform.sql` with `OVER (…)`. Copy the closest example and only change the column names.

| Task | Method |
| --- | --- |
| Cumulative total | Example 1, `SUM(…) OVER` |
| Compare with previous | Example 2, `LAG(…) OVER` |
| Row number; take top N rows | Example 3, `ROW_NUMBER() OVER` |
| Consecutive days, restart if interrupted | Example 4, two steps |
| Keep only one row per key | `transform.dedup`, no SQL needed |
| One total per group | `transform.aggregate`, no SQL needed |
| Distribute a limited amount to multiple objects in order until exhausted, e.g., collateral allocation to loans | `transform.waterfall`, see [waterfall.md](waterfall.md), do not use SQL |

The result of this row must use the **calculated result** of the previous row (not the original data of the previous row), e.g., "cumulative, but minimum is zero"; you cannot simply modify these examples. Inform users first.

## Rules

1. `PARTITION BY` is "calculate separately for each X", e.g., each account.
2. `ORDER BY` within `OVER` must be sorted such that there are no ties; add a unique column at the end, e.g., `txn_id`. Otherwise, the order of rows with the same value is determined by the system and may not be what the user wants.
3. For cumulative totals, you must write `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`.
4. Input must include all days required for calculation. If you only read today's file, there is no "previous". You can use `acct_*.csv` in the `uri` to read multiple days at once.
5. Add `ORDER BY` at the end of the query to ensure the output is sorted according to the user's requirements.
6. If there are multiple currencies for the amount, add the currency column to `PARTITION BY`. The `FS-LINT-004` warning in `lint` is a reminder of this. It does not come when all sources are CSV files without a currency column in their first line, nor for a name that says one currency, such as `amount_hkd`; if you are sure there is only one currency or it is just a number of days, you can ignore it.
7. Only use `CAST(… AS DECIMAL(18, 2))` for amounts. Days and sequence numbers are integers; do not `CAST`, otherwise they will be written as `1.00`.
8. The result of `OVER` cannot be used in a `WHERE` clause within the same statement. Use the next node to filter.

~~~~toml pipeline
id = "guide_windows"
param_sets = ["ps_dwh_storage"]

[params]
biz_date = { type = "date", default = "2026-12-22" }
~~~~

~~~~toml node
id = "src_txn"
type = "source.file"
uri = "docs/ai/data/acct_txn.csv"

[schema]
txn_id  = "string!"
acct_no = "string!"
cust_id = "string!"
txn_ts  = "timestamp!"
amount  = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "src_daily"
type = "source.file"
uri = "docs/ai/data/acct_daily.csv"

[schema]
acct_no     = "string!"
biz_date    = "date!"
balance     = "decimal(18, 2)!"
overdue_amt = "decimal(18, 2)!"
~~~~

## Example 1: Cumulative total for each account

~~~~toml node
id = "tr_running"
type = "transform.sql"
sql = '''
  SELECT t.txn_id, t.acct_no, t.txn_ts, t.amount,
         CAST(SUM(t.amount) OVER (
           PARTITION BY t.acct_no
           ORDER BY t.txn_ts, t.txn_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
         ) AS DECIMAL(18, 2)) AS running_total
  FROM txn t
  ORDER BY t.acct_no, t.txn_ts, t.txn_id
'''

[inputs]
txn = "src_txn"
~~~~

~~~~toml test
id = "tc_running"
target = "tr_running"
match_mode = "subset"
~~~~

#### Input: `tc_running.txn`

| txn_id | acct_no | txn_ts | amount |
| :--- | :--- | :--- | :--- |
| T02 | A1 | 2026-12-01 09:00:00 | 50.00 |
| T01 | A1 | 2026-12-01 09:00:00 | 100.00 |
| T03 | A1 | 2026-12-02 09:00:00 | -30.00 |
| T04 | A2 | 2026-12-01 10:00:00 | 200.00 |

#### Expect: `tc_running.out`

| txn_id | running_total |
| :--- | :--- |
| T01 | 100.00 |
| T02 | 150.00 |
| T03 | 120.00 |
| T04 | 200.00 |

## Example 2: Comparison with the previous balance

The first row has no previous record, so `prev_balance` and `change` are null. Do not change them to 0 yourself; ask the user first.

~~~~toml node
id = "tr_change"
type = "transform.sql"
sql = '''
  SELECT p.acct_no, p.biz_date, p.balance, p.prev_balance,
         CAST(p.balance - p.prev_balance AS DECIMAL(18, 2)) AS change
  FROM (
    SELECT d.acct_no, d.biz_date, d.balance,
           LAG(d.balance) OVER (PARTITION BY d.acct_no ORDER BY d.biz_date) AS prev_balance
    FROM daily d
  ) p
  ORDER BY p.acct_no, p.biz_date
'''

[inputs]
daily = "src_daily"
~~~~

There is only one row per account per day here, so sorting by `biz_date` is sufficient.

~~~~toml test
id = "tc_change"
target = "tr_change"
match_mode = "subset"
~~~~

#### Input: `tc_change.daily`

| acct_no | biz_date | balance |
| :--- | :--- | :--- |
| A1 | 2026-12-03 | 950.00 |
| A1 | 2026-12-02 | 1000.00 |
| A2 | 2026-12-03 | 480.00 |

#### Expect: `tc_change.out`

| acct_no | biz_date | prev_balance | change |
| :--- | :--- | :--- | :--- |
| A1 | 2026-12-02 | NULL | NULL |
| A1 | 2026-12-03 | 1000.00 | -50.00 |
| A2 | 2026-12-03 | NULL | NULL |

## Example 3: The nth transaction for each customer

To count starting from the latest, write `ORDER BY t.txn_ts DESC, t.txn_id DESC`.

~~~~toml node
id = "tr_seq"
type = "transform.sql"
sql = '''
  SELECT t.cust_id, t.txn_id, t.txn_ts, t.amount,
         ROW_NUMBER() OVER (PARTITION BY t.cust_id ORDER BY t.txn_ts, t.txn_id) AS txn_no
  FROM txn t
  ORDER BY t.cust_id, txn_no
'''

[inputs]
txn = "src_txn"
~~~~

~~~~toml test
id = "tc_seq"
target = "tr_seq"
match_mode = "subset"
~~~~

#### Input: `tc_seq.txn`

| txn_id | cust_id | txn_ts | amount |
| :--- | :--- | :--- | :--- |
| T02 | C1 | 2026-12-01 09:00:00 | 50.00 |
| T01 | C1 | 2026-12-01 09:00:00 | 100.00 |
| T05 | C2 | 2026-12-03 11:00:00 | 70.00 |

#### Expect: `tc_seq.out`

| txn_id | txn_no |
| :--- | :--- |
| T01 | 1 |
| T02 | 2 |
| T05 | 1 |

## Example 4: Consecutive days overdue, reset when paid off

Step 1: Increment by one for every day that is not overdue to determine the "segment".

~~~~toml node
id = "tr_period"
type = "transform.sql"
sql = '''
  SELECT d.acct_no, d.biz_date, d.overdue_amt,
         SUM(CASE WHEN d.overdue_amt > 0 THEN 0 ELSE 1 END) OVER (
           PARTITION BY d.acct_no
           ORDER BY d.biz_date
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
         ) AS period_no
  FROM daily d
'''

[inputs]
daily = "src_daily"
~~~~

Step 2: Count the number of overdue days within each segment.

~~~~toml node
id = "tr_overdue"
type = "transform.sql"
sql = '''
  SELECT p.acct_no, p.biz_date, p.overdue_amt,
         SUM(CASE WHEN p.overdue_amt > 0 THEN 1 ELSE 0 END) OVER (
           PARTITION BY p.acct_no, p.period_no
           ORDER BY p.biz_date
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
         ) AS overdue_days
  FROM period p
  ORDER BY p.acct_no, p.biz_date
'''

[inputs]
period = "tr_period"
~~~~

- This is the number of **rows**: one row per business day in the file, which yields the number of business days, excluding holidays. To count calendar days, or if files might be missing days, ask the user first.
- "Paid off" here means `overdue_amt` equals 0. Ask the user if partial payments count as a recalculation.
- Accounts already overdue on the first day start counting from 1. Previous days are not in the file, so they will not be calculated.

~~~~toml test
id = "tc_period"
target = "tr_period"
match_mode = "subset"
~~~~

#### Input: `tc_period.daily`

| acct_no | biz_date | overdue_amt |
| :--- | :--- | :--- |
| A1 | 2026-12-02 | 20.00 |
| A1 | 2026-12-03 | 0.00 |
| A1 | 2026-12-04 | 10.00 |

#### Expect: `tc_period.out`

| biz_date | period_no |
| :--- | :--- |
| 2026-12-02 | 0 |
| 2026-12-03 | 1 |
| 2026-12-04 | 1 |

~~~~toml test
id = "tc_overdue"
target = "tr_overdue"
match_mode = "subset"
~~~~

#### Input: `tc_overdue.period`

| acct_no | biz_date | overdue_amt | period_no |
| :--- | :--- | :--- | :--- |
| A1 | 2026-12-01 | 20.00 | 0 |
| A1 | 2026-12-02 | 20.00 | 0 |
| A1 | 2026-12-03 | 0.00 | 1 |
| A1 | 2026-12-04 | 10.00 | 1 |

#### Expect: `tc_overdue.out`

| biz_date | overdue_days |
| :--- | :--- |
| 2026-12-01 | 1 |
| 2026-12-02 | 2 |
| 2026-12-03 | 0 |
| 2026-12-04 | 1 |

## Output

~~~~toml node
id = "snk_running"
type = "sink.file"
input = "tr_running"
uri = "${env.out_dir}/guide_running_${param.biz_date}.csv"
~~~~

~~~~toml node
id = "snk_change"
type = "sink.file"
input = "tr_change"
uri = "${env.out_dir}/guide_change_${param.biz_date}.csv"
~~~~

~~~~toml node
id = "snk_seq"
type = "sink.file"
input = "tr_seq"
uri = "${env.out_dir}/guide_seq_${param.biz_date}.csv"
~~~~

~~~~toml node
id = "snk_overdue"
type = "sink.file"
input = "tr_overdue"
uri = "${env.out_dir}/guide_overdue_${param.biz_date}.csv"
~~~~

These calculations do not increase or decrease the number of rows, so row reconciliation can be performed directly.

~~~~toml test
id = "cnt_running"
type = "contract"
assert = "src_txn.COUNT() == snk_running.COUNT()"
~~~~

~~~~toml test
id = "cnt_overdue"
type = "contract"
assert = "src_daily.COUNT() == snk_overdue.COUNT()"
~~~~
