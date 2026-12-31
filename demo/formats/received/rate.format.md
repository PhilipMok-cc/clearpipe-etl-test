# Exchange rate file

~~~~toml format
name  = "rate_{biz_date}.csv"
~~~~

#### Columns

| column | type | from | clean | check | note |
| --- | --- | --- | --- | --- | --- |
| currency | string! | | upper(currency) | length(currency) = 3 | |
| rate | decimal(18, 6)! | | | rate > 0 | Convert to HKD |
| rate_date | date! | file.biz_date | | | From filename |
