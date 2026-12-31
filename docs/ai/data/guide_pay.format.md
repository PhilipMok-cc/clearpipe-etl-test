# Payment file

~~~~toml format
format = "fixed"
record_type = "1:1"
check = ["count(detail) > 0"]

[records.header]
when = "H"

[records.detail]
when = "1"

[records.trailer]
when = "9"
check = ["n = count(detail)", "total = sum(detail.amt)"]
~~~~

#### Columns: `header`

| column | layout |
| --- | --- |
| kind | skip(1) |
| batch_date | date(yyyyMMdd) |

#### Columns: `detail`

| column | layout | type | from | check | note |
| --- | --- | --- | --- | --- | --- |
| kind | skip(1) | | | | |
| txn_id | string(9) | string! | | | |
| amt | decimal(10, 2) | | | amt > 0 | If type is not written, follow layout |
| batch_date | | date! | header.batch_date | | From header |

#### Columns: `trailer`

| column | layout |
| --- | --- |
| kind | skip(1) |
| n | int(8) |
| total | decimal(10, 2) |
