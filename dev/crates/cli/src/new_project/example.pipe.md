# Example

Adds up the orders of each customer by currency. Copy this file to start a pipeline of your own, or delete it.

~~~~toml pipeline
id = "example"
version = "1.0.0"
~~~~

~~~~toml node
id = "src_order"
type = "source.file"
format = "csv"
uri = "data/in/example.csv"

[schema]
order_id = "string!"          # number of the order
cust_id = "string! pii"       # number of the customer
currency = "string!"          # such as HKD
amount = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "ag_cust"
type = "transform.aggregate"
input = "src_order"
group_by = ["cust_id", "currency"]

[results]
orders = "count(*)"
total = "sum(amount)"
~~~~

~~~~toml node
id = "snk_total"
type = "sink.file"
format = "csv"
input = "ag_cust"
uri = "data/out/example_total.csv"
~~~~
