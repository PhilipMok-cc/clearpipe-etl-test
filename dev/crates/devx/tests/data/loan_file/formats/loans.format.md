# Loan file of the core banking system

Fixed-width lines in Big5, an encoding for Traditional Chinese that older systems in Hong Kong and
Taiwan still write. Line 1 is a header with the date, then one line per loan, and the last line says
how many loans there are and what they add up to. A file that breaks one of the checks is not loaded.

~~~~toml format
name = "loans_{biz_date}.dat"
format = "fixed"
encoding = "big5"
record_type = "1:1"
check = ["count(loan) > 0"]

[records.header]
when = "H"

[records.loan]
when = "D"

[records.trailer]
when = "T"
check = ["loans = count(loan)", "drawn = sum(loan.drawn)"]
~~~~

#### Columns: `header`

| column | layout | type | from | check | note |
| --- | --- | --- | --- | --- | --- |
| kind | skip(1) | | | | |
| batch_date | date(yyyyMMdd) | date! | | batch_date = file_date | The date inside the file must be the date in its name |
| system | string(8) | | | | |
| file_date | | date! | file.biz_date | | |

#### Columns: `loan`

| column | layout | type | from | clean | check | note |
| --- | --- | --- | --- | --- | --- | --- |
| kind | skip(1) | | | | | |
| loan_id | string(10) | string! | | | | |
| customer_id | string(10) | string! | | | | |
| customer_name | string(26) | string! pii | | trim(customer_name) | | Personal data: hidden from people who may only look |
| currency | string(3) | string! | | | currency in ('HKD','USD','CNY','EUR','JPY','GBP') | |
| drawn | decimal(15, 2) | | | | | Money lent out |
| accrued_interest | decimal(13, 2) | | | | | |
| undrawn | decimal(15, 2) | | | | | Money promised and not yet taken |
| undrawn_type | string(12) | string! | | | | |
| seniority | string(12) | string! | | | | |
| maturity_date | date(yyyyMMdd) | date! | | | | |
| specific_allowance | decimal(13, 2) | | | | | Set aside for this loan |
| general_allowance | decimal(13, 2) | | | | | Set aside for loans of this kind |

#### Columns: `trailer`

| column | layout |
| --- | --- |
| kind | skip(1) |
| loans | int(9) |
| drawn | decimal(17, 2) |
