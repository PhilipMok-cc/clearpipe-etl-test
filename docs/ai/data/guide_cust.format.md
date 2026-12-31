# Customer file

~~~~toml format
name  = "cust_{region}_{biz_date}.csv"
check = ["count(*) between 1 and 500000", "count(distinct cust_id) = count(*)"]
warn  = ["sum(balance) > 0"]
~~~~

#### Columns

| column | type | from | clean | check | note |
| --- | --- | --- | --- | --- | --- |
| cust_id | string! | "Cust No" | upper(cust_id) | regexp_like(cust_id, '^[A-Z]{2}\d{2}$') | Customer Number |
| open_date | date(yyyyMMdd)? | | nullif(open_date, '00000000') | open_date <= account_date | Account Open Date |
| balance | decimal(18, 2)! | | replace(balance, ',', '') | balance between -100000 and 9999999 | Balance |
| currency | string! | | coalesce(currency, 'HKD') | currency in ('HKD', 'USD') | Old files can be blank |
| filler | skip | | | | Do not load |
| region | string! | file.region | | | From filename |
| account_date | date! | file.biz_date | | | From filename |
| source_system | string! | 'CBS' | | | Old system did not send source |
