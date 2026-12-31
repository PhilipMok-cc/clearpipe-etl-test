# Demo: Credit (`demo_credit`)

## 1. Schedule Settings

Runs daily; each day is independent.

~~~~toml schedule
id = "demo_credit"
calendar = "daily"
start = "23:00"
previous = "independent"
run_on = "local"
~~~~

## 2. Job Overview

| Job | Type | Upstream Dependency | Condition |
| --- | --- | --- | --- |
| Calculate Score | pipeline | None | None |
| Decision Split | pipeline | Calculate Score | None |

## 3. Job Definitions

### 3.1 Calculate Score (`score` · pipeline)

> **Upstream**: None ｜ **Downstream**: Decision split (`pool`)

~~~~toml job
id = "score"
pipeline = "credit_scorecard.pipe.md"
~~~~

### 3.2 Decision Split (`pool` · pipeline)

> **Upstream**: Calculate score (`score`) ｜ **Downstream**: None

~~~~toml job
id = "pool"
pipeline = "credit_fsm_pool.pipe.md"
after = ["score"]
~~~~
