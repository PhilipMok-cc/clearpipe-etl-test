# Credit Scoring

Applications submitted by branches and mobile banking receive scores and decisions instantly. Rules are in `pipelines/credit_rules.pipe.md` and shared with batch pipelines.

~~~~toml service
id = "credit_score"
pipe = "pipelines/credit_rules.pipe.md"
from = "api"
callers = ["BRANCH_KEY", "MOBILE_KEY"]
~~~~
