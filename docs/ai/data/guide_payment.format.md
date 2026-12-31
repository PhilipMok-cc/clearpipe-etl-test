# Payment file (example)

The first column describes the type of each row. The trailer contains the count and total amount; perform reconciliation when reading the file.

~~~~toml format
name = "payment_{biz_date}.csv"
record_type = "column 1"

[records.header]
when = "H"

[records.detail]
when = "D"

[records.trailer]
when = "T"
check = ["row_count = count(detail)", "total = sum(detail.amount)"]
~~~~

#### Columns: `header`

| column | type |
| --- | --- |
| kind | skip |
| batch_date | date(yyyyMMdd)! |

#### Columns: `detail`

| column | type | from |
| --- | --- | --- |
| kind | skip | |
| pay_id | string! | |
| amount | decimal(18, 2)! | |
| batch_date | date! | header.batch_date |

#### Columns: `trailer`

| column | type |
| --- | --- |
| kind | skip |
| row_count | int! |
| total | decimal(20, 2)! |
