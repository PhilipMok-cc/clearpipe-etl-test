# Customer file

One file per day, filename contains date.

~~~~toml format
name  = "cust_{biz_date}.csv"
check = ["count(*) between 1 and 500000", "count(distinct cust_id) = count(*)"]
~~~~

#### Columns

| column | type | from | clean | check | note |
| --- | --- | --- | --- | --- | --- |
| cust_id | string! | "Cust No" | upper(trim(cust_id)) | length(cust_id) = 4 | Customer Number |
| name | string? pii | "Name" | trim(name) | | Name |
| balance | decimal(18, 2)! | "Balance" | replace(balance, ',', '') | | Balance |
| account_date | date! | file.biz_date | | | From filename |
