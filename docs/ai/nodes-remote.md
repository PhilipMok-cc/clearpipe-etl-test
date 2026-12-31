# Files on S3, SFTP, REST API

Files are on servers, still use `source.file` and `sink.file`, with an additional `connection` line. The format remains unchanged, see [nodes.md](nodes.md) and [nodes-more.md](nodes-more.md). All options are in [NODES.md](../NODES.md).

## Set up connection first

1. `cp connections.toml.example connections.toml`, then modify a section with `type = "s3"`, `"sftp"`, or `"http"` according to the example.
2. **Do not write passwords, secrets, or tokens into any file.** Users type them on the page of the connection, or set them in environment variables; the default name is `<connection_name>_PASSWORD`, for example `PARTNER_PASSWORD`. AI must not ask for or display passwords.
3. The SFTP `host_key` (server fingerprint) must be verified by the user with the counterparty. Do not directly enter the fingerprint listed in error messages.
4. When a REST API wants OAuth2: `auth = "oauth2"`, `user = "<client ID>"`, `token_url = "<address that gives the token>"`, and `scope` only when the service asks for it. The client secret is the password of the connection. Take the address and the scope from the documents of the service, **do not guess**. Only the ID of a system (client credentials) works, not a person who signs in.
5. `clearpipe debug <pipeline> --peek <source id> --limit 5` allows previewing without writing.

## Examples

This line can be `validate`ed, but requires a server to execute.

~~~~toml pipeline
id = "guide_nodes_remote"

[params]
biz_date = { type = "date", default = "2026-12-22" }
~~~~

### Read S3 or SFTP

`uri` is the path within the connection, not a local path.

~~~~toml node
id = "src_landing"
type = "source.file"
connection = "landing"
uri = "in/txn_*.csv"

[schema]
txn_id = "string!"
amount = "decimal(18, 2)!"
~~~~

### Write S3 or SFTP

~~~~toml node
id = "snk_partner"
type = "sink.file"
input = "src_landing"
connection = "partner"
uri = "out/txn_${param.biz_date}.csv"
~~~~

- Only switch to the official filename after all checks pass. If it fails previously, the old file on the server remains unchanged.
- The source file will not be moved or deleted after reading.
- Once written to the server, the counterparty may be able to use it immediately. Obtain user consent before the first `run` execution.

### Read REST API

Only responds when content is sent, see [APIs that only respond when content is sent](#apis-that-only-respond-when-content-is-sent-including-soap); ask once per line, see [Query line by line](#row-by-row-query); hand data to the other party, see [Hand each line to the other party](#send-each-row-to-the-counterpart).

~~~~toml node
id = "src_order"
type = "source.file"
connection = "shop"
uri = "/orders"
format = "json"
rows = "data"

[query]
date = "${param.biz_date:yyyy-MM-dd}"

[pages]
param = "page"

[columns]
id  = "int!"
amt = "decimal(18, 2)"
~~~~

~~~~toml node
id = "snk_order"
type = "sink.file"
input = "src_order"
uri = "data/out/guide_order_${param.biz_date}.csv"
~~~~

`rows` indicates which layer in the response contains the data rows. Select one type for `[pages]` based on the API documentation; **do not guess**, writing it incorrectly will lead to missing data:

| API method | Syntax |
| --- | --- |
| No pagination, or uses `Link` header | Do not write `[pages]` |
| Page numbers start from 1 | `param = "page"`; if starting from 0, add `start = 0` |
| Read count (offset) | `param = "offset"`, `start = 0`, `step = 100` |
| Response contains URL for the next page | `next = "links/next"` |
| Response contains code for the next page | `next = "meta/cursor"`, `param = "cursor"` |

### APIs that only respond when content is sent, including SOAP

If there is a `body`, use POST to send; the entire pipeline is sent only once.

~~~~toml node
id = "src_rate"
type = "source.file"
connection = "shop"
uri = "/RateService.asmx"
format = "xml"
soap = "urn:bank/GetRates"
body = """
<GetRates xmlns="urn:bank">
  <day>${param.biz_date:yyyy-MM-dd}</day>
</GetRates>
"""
rows = "GetRatesResponse/rate"

[columns]
ccy  = "string!"
rate = "decimal(18, 8)!"
~~~~

~~~~toml node
id = "snk_rate"
type = "sink.file"
input = "src_rate"
uri = "data/out/guide_rate_${param.biz_date}.csv"
~~~~

1. `soap` is the `soapAction` within the other party's WSDL, **do not guess**. If it is empty, write `soap = ""`. The envelope will be added automatically.
2. `rows` starts from the elements within the SOAP Body; do not write `Envelope` and `Body`.
3. For SOAP 1.2, or if the other party requires a `Header`: write the entire `Envelope` in `body`.
4. REST: write JSON or XML in `body`, do not write `soap`.
5. Specify the date format clearly. Use connected `auth` for passwords; when writing in the content, you must use `${secret.<environment variable>}`.
6. **For query only.** APIs that perform posting or adding data must use `sink.file`, see [Send each row to the counterpart](#send-each-row-to-the-counterpart).
7. Cannot be used with `[pages]`. WSDL and WS-Security are not supported.

### Row-by-row Query

Add `input` to query the counterpart once for each row of that node. `${row.column_name}` can be written in `uri`, `[query]`, or `body`.

~~~~toml node
id = "src_rating"
type = "source.file"
input = "src_order"
connection = "shop"
uri = "/customers/${row.id}/rating"
format = "json"

[columns]
id    = "int!"
grade = "string"
~~~~

~~~~toml node
id = "tr_rated"
type = "transform.lookup"
main = "src_order"
ref = "src_rating"
keys = ["id"]
select = ["grade"]
on_miss = "null_fill"
~~~~

1. Columns used by `${row.…}` **must be written with the same name in `[columns]`**. Its value comes from the request, not the response, and is used to identify which row the response belongs to.
2. This node only outputs the response rows. To reconnect to the original rows, use `transform.lookup`; if one request has multiple response rows, use `transform.join`.
3. The same request is only sent once. The number of concurrent requests, timeouts, and retries are all automatically determined and cannot be configured.
4. Rows where `${row.…}` is blank will not be queried, and a warning will be issued. A GET 404 response means "no data" and will not stop the process. Other errors will cause a stop.
5. **For query only**, because the same request may be re-sent.
6. Only `json` and `xml` (including SOAP) can be used. Dates should be written as `2026-12-31`; for other formats, first create a text column in `transform.map`.
7. For testing `type = "flow"`, provide this node with an `Input` table, and it will not query the counterpart.

### Send each row to the counterpart

Add `body` to `sink.file` to send one POST for each row without writing to a file.

~~~~toml node
id = "snk_post"
type = "sink.file"
input = "tr_rated"
connection = "shop"
uri = "/postings"
keys = ["id"]
body = """
{"ref": "${row.id}", "amount": ${row.amt}, "grade": "${row.grade}"}
"""
~~~~

1. `keys` are the columns used to distinguish each row. **Keys that have already been sent will not be sent again**, even when rerunning. For keys that reappear daily (e.g., account number), add a date column: `keys = ["biz_date", "acct_no"]`. If unsure, ask the user.
2. Only send after all checks pass and tables are written (not yet effective), sending row by row in order. If a failure occurs during sending, other outputs remain unchanged; simply rerun after correction.
3. `${row.…}` for text and dates must be inside quotes; numbers do not require quotes. NULL will be written as `null`, and in XML, it will be an empty element.
4. SOAP: add `soap`, write XML in `body`, same as querying.
5. Before the first `run` execution, **must obtain user consent** because data cannot be recalled once sent. `validate`, `test`, and `debug` will not send data.
6. If `SEND_UNKNOWN` appears: it is unknown if the recipient received it, and **you must not decide on your own**. Use `clearpipe sent list` to list them; ask the user to check with the recipient, then let the user decide via Monitor or command, see [errors.md](errors.md).
7. A REST 200 response is treated as a success; **the content of the response will not be inspected**. If the recipient returns a 200 for a failure, inform the user first.
8. Cannot be used inside services (`services/`).
