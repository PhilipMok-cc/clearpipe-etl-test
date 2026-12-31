# Demo: Collateral (`demo_risk`)

## 1. Schedule Settings

Calculate only after the EOD schedule is completed.

~~~~toml schedule
id = "demo_risk"
calendar = "hkg"
start = "22:30"
previous = "independent"
run_on = "local"
~~~~

## 2. Job Overview

| Job | Type | Upstream Dependency | Condition |
| --- | --- | --- | --- |
| Collateral allocation | pipeline | None | schedule demo_eod |

## 3. Job Definitions

### 3.1 Collateral allocation (`waterfall` · pipeline)

> **Upstream**: None ｜ **Downstream**: None

If the EOD schedule is off on that day, it will stop by default to wait for confirmation; if you want to automatically use the result from its latest business day, set `when_off = "latest"`.

~~~~toml job
id = "waterfall"
pipeline = "bank_collateral_waterfall.pipe.md"
require = { all = [ { schedule = "demo_eod" } ] }
~~~~
