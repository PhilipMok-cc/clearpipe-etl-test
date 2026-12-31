# The loan file of a bank, small

~~~~toml pipeline
id = "load_loans"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

~~~~toml node
id = "src_loan"
type = "source.file"
uri = "data/in/loans_${param.biz_date}.dat"
format_file = "formats/loans.format.md"
~~~~

~~~~toml node
id = "snk_loan"
type = "sink.file"
input = "src_loan.loan"
uri = "data/out/loans_${param.biz_date}.parquet"
~~~~
