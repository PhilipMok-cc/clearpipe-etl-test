# Demo: Month end (`demo_month_end`)

## 1. Schedule Settings

Run a trial 3 business days before month end, and run for real 1 business day before month end. Both use the same job, but with different parameters and branches.

~~~~toml schedule
id = "demo_month_end"
calendar = "hkg"
deadline = "2h"   # Must complete within 2 hours after starting
previous = "independent"
~~~~

### 1.1 Trial run

~~~~toml when
id = "pre"
days = "month_end - 3"
start = "22:00"
params = { report = "pre" }
~~~~

### 1.2 Official run

~~~~toml when
id = "monthly"
days = "month_end - 1"
start = "22:00"
params = { report = "monthly" }
~~~~

## 3. Job Definitions

### Transaction Cleansing

~~~~toml job
id = "enrich"
pipeline = "demo_txn_enrich.pipe.md"
~~~~

### Credit Scoring

Only runs during the official run.

~~~~toml job
id = "score"
pipeline = "credit_scorecard.pipe.md"
after = ["enrich"]
run_if = "when = 'monthly'"
~~~~

### Decision Split

~~~~toml job
id = "pool"
pipeline = "credit_fsm_pool.pipe.md"
after = ["score"]
~~~~

### Notification

Both trial and official runs will notify.

~~~~toml job
id = "notice"
command = ["demo_notice.sh", "${param.report}"]
after = ["enrich", "pool"]
~~~~
