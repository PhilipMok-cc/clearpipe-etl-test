# Order, each with zero to five items

~~~~toml format
name = "order_{biz_date}.txt"
format = "fixed"
~~~~

#### Columns

| column     | layout                 | type         | from          | check            | note        |
| ---------- | ---------------------- | ------------ | ------------- | ---------------- | ----------- |
| order_no   | string(5)              | string!      |               |                  |             |
| item_count | int(3)                 |              |               |                  |             |
| items      | list(item_count, 5)    |              |               |                  | output is JSON |
| items.sku  | string(5)              |              |               |                  |             |
| items.amt  | decimal(9, 2) width 10 |              |               |                  |             |
| status     | string(2)              |              |               | status in ('OK') |             |
| order_date |                        | date!        | file.biz_date |                  |             |
