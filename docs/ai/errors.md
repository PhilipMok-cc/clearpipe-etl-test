# Error messages and how to fix them

First look at the last few lines of "Caused by", then search for the English words in the table below. `stage 'x'` or `sink 'x'` tells you which node it is.

**Principle: Find the real problem in the data or configuration before fixing it. Do not relax checks just to make a command succeed, such as arbitrarily adding `on_duplicate = "keep_first"`, removing reconciliation, changing `!` to `?`, or adding `[on_parse_error]` to remove bad rows. If every row is bad, the type is definitely wrong, not the data. ** If relaxation is needed, ask the user first.

## During `validate`

| Error message | Reason | Fix |
| --- | --- | --- |
| `depends on unknown stage 'x'` | Incorrect node name entered | Change to an existing `id` |
| `unfinished, so it cannot run yet` | A step is marked as not finished (`unfinished`) | Do what the message lists, and only then delete the setting; ask the user when it is not clear |
| `missing mapping table` | Incorrect header format | Copy the header in the error exactly, including colons and backticks |
| `forbidden floating-point type` | Used `float` | Use `decimal(18, 2)` for amounts and `double` for rates |
| `INVALID_DOUBLE` | The text of a `double` column is not a number, or is `NaN` or `inf` | Check the source; leave it empty where there is no value, and add `?` to the type |
| `does not fit the 15 digits of` | An amount or whole number is too large for a floating-point column of the database | Make the column of the table a `decimal` |
| `there is no function 'x'` | SQL or `transform.map` uses a function that does not exist | Use the name that the message proposes, or see the functions listed in [nodes.md](nodes.md); functions of one database only have to be rewritten |
| `x(Int64) does not fit the types that the function takes` | A value has the wrong type, e.g. `upper` of a number | Convert it first, e.g. `upper(CAST(id AS string))` |
| `the column is 'CustomerID'; write "CustomerID" in double quotes` | The column name has capital letters, and SQL reads a name without quotes as small letters | Write `"CustomerID"` in the SQL |
| `invalid type 'x'; use …` | This type does not exist, e.g., `int32` | Use the listed types; always use `int` for integers |
| `the SQL uses the column 'x', which its tables do not have` | Incorrect column name in `transform.sql`, or the upstream does not output this column | Use the listed column name, or add it to the upstream |
| `output 'main' uses the column 'x', which 'src' does not have` | The Mapping, `when`, `[stage_vars]` or a custom function of `transform.map` uses a column that the input does not have | Use the listed column name, or add it to the upstream. A custom function can only use its own parameters |
| `missing required string key 'uri'` | Not written, or written after `[schema]` | Move it before `[schema]` |
| `forbidden '~~~~' found inside block` | The previous section did not end with `~~~~` | Add the ending back |
| `duplicate stage id` | Two nodes have the same name | Change one of them |
| `unsupported stage type` | This node type does not exist | Select one from the table in [nodes.md](nodes.md) |
| `type 'source.csv' is now type = "source.file" …` | Old name deprecated | Follow the error message format: use `source.file` instead of `source.`, and `sink.file` instead of `sink.` |
| `the file name does not tell the format` | Extension is not `.csv`, `.json`, `.xml`, `.parquet`, `.xlsx`, etc. | Add `format = "csv"` or `"fixed"`, etc. |
| `'x' writes a file and has no output to read` | Read `sink.file` | Change to reading the `input` of that sink |
| `unknown setting 'x'; …` | Setting name is incorrect | Use the listed names |
| `is not one of: …` | Setting value is incorrect | Use the listed values |
| `missing environment table '[x]'` | The `--env` environment does not exist | Use an environment available in `params/*.toml`, e.g., `dev` |
| `input 'x' of '…' is not connected` | Input was missed when referencing a subflow, or the name is incorrect | Use the name of the subflow file's `inputs` on the left of `[inputs]` |
| `[input.x] has no columns` | Only headers were written | Write each column on one line, e.g., `txn_id = "string!"` |
| `keep [input.x] only` | `inputs` and `[input.x]` refer to the same input | Delete the name within `inputs` |
| `'x.y' is not an output of the subflow` | Read an output not specified in the subflow | Use the listed names |
| `'x' is an input of this file, which has no rows of its own` | The subflow file was executed individually | Execute the pipeline that references it |
| `unknown setting 'x'; with 'format_file' this node has: …` | `format_file` was used, but the node still contains `[schema]`, `encoding`, etc. | Move these to the format file |
| `… looks at the whole file; write it into the 'check' setting at the top` | The column `check` used `count(*)` or `sum(…)` | Move to the `check` in the `toml format` section |
| `… becomes a floating-point number` | Calculations used decimals like `0.01` | Write `cast('0.01' as decimal(5, 2))` |
| `'copybook' is no longer a setting`、`'schema_file' is …` | Old syntax | Run `clearpipe format new <file>`, then write `format_file` |
| `the format file does not say which encoding to write` | The format file used by `sink.file` has no `encoding` | Ask the user to add it to the format file, e.g., `encoding = "cp937"` |
| `is not available yet` | This feature in the format file is not yet implemented | Use a different syntax or inform the user |
| `they all fit '…'` | The `name` of two format files match the same filename | Make the `name` more specific, e.g., `cust_HK_{biz_date}.csv` and `cust_KLN_{biz_date}.csv` |
| `no format file fits '…'` | `format_file` has parameters, but no file matches | Check the folder and filenames |
| `the regular expression '…' cannot be used` | Incorrect syntax; the reason is after the colon | See [nodes.md](nodes.md#regexp) |
| `the path of json_get: …`、`the path of xml_get: …` | Incorrect path syntax | Write `customer/name`; see [nodes-more.md](nodes-more.md#json-get) |
| `missing escaped value` (TOML) | `\d` was written inside `"…"` | Use `'''…'''` to wrap it, or write `\\d` |
| `write \| for a \| inside a cell` | No `\` before `\|` inside the table | Add `\` before it |
| `cycle detected` | nodes are waiting for each other | Check every `input`, `left`, and `right` |
| `cannot read result` | Calculations were written inside `transform.aggregate` | Use `transform.map` for calculation first, then aggregate |

## During `debug` or `run`

| Error message | Reason | Fix |
| --- | --- | --- |
| `source file '…' does not exist` | Incorrect path. Paths within a pipeline start from the project root | Run `ls` on that file in the project root |
| `no source files match '…'` | No file fits the `*` in `uri`: it has not come yet, or its name or date is different | Look at the names with `ls`. For a schedule that has to wait for the file, write `require`, see [schedule.md](schedule.md) |
| `as input 'x' of subflow 'y' has no column …` | The connected node is missing a column required by the subflow | Change the node connected to `[inputs]`, or use `transform.map` to add the column first |
| `…, but the subflow asks for …` | The connected column types are different | Use `transform.map` to convert the type first |
| `has no column 'x' (header: …)` | Column name and file are different | Use the name listed in `header` |
| `right input has no column 'x'` | `select` wrote the left side's column | Only write the right side's column in `select`; the left side will be kept automatically |
| `SCHEMA_MISMATCH: '…' is not what [schema] says` | Parquet file and `[schema]` are different | Check the actual columns listed in the error to determine if the file or `[schema]` is wrong, then fix it |
| `unknown placeholder '${env.x}'` | No `param_sets`, or the param set does not have this name | Add `param_sets = ["ps_dwh_storage"]` in the `pipeline` section |
| `unknown placeholder '${param.x}'` | Not declared, or no default value | Add it under `[params]` |
| `SQL references unknown parameter '$x'` | Same as above | Same as above |
| `unknown parameter 'x' (this pipeline has: …)` | The name used with `-p` is wrong | Use the listed name |
| `missing required parameter` | A required parameter was not provided | Add `-p name=value` |
| `'sql' uses ${param.x}, but the pipeline has no parameter 'x'` | The SQL for a database uses a parameter that is not declared | Add it under `[params]`, or use a name from the list |
| `placeholder '${…}': '…' is not a name` | `${…}` in SQL can only be the name of a schema, table or column | Write a value as `$name`; for a name with a space or `-`, put the whole `${…}` in quotes |
| `parameter 'x' = '…' must be …` | Parameter value and declared type do not match | Write it according to the example in the error message |
| `invalid date parameter` | Date format is wrong | Write `20261222` or `2026-12-22` |
| `placeholder '${param.x:…}': … is not a date` | Colons can only be used for dates | Remove the colon and the following syntax, or change the parameter type to `date` |
| `reads what “…” wrote on earlier days`（`schedule check`） | Accumulation requires waiting for the previous day to be written | In the schedule settings, write `previous = "required"`; if only the current day's file is needed, write `${param.biz_date}` in the `uri` instead of using `*` |
| `the dataset has nothing before …. For the first run, …` (`from` of a parameter) | No earlier day has a value | Ask the user where to begin; give it with `-p name=value`, or write `default` |
| `the dataset must have exactly one row` (`from` of a parameter) | The value that was kept has several rows, or none | Make one row with `max(…)` before writing the dataset; when it is written by region, add `part` to the parameter |
| `takes what “…” wrote on earlier days` (`schedule check`) | The day before must be written first | In the schedule settings, write `previous = "required"` |
| `two outputs publish to the same path` | Two sinks writing to the same file | Synthesize into one output using `CASE` to distinguish causes; or merge using `transform.union` first. Do not rename files manually |
| `missing input 'x'` | The node has multiple outputs, but the name was not provided or was incorrect | Write `node.output_name` |
| `No field named x. Valid fields are …` | The upstream does not have this column | Use the listed names; if the upstream is `transform.map`, add a line to its Mapping |
| `BAD_SOURCE_ROW: … INVALID_INT:x` | Data and type do not match | Check the row data. If the type is wrong, change the type; if the data is actually bad, ask the user whether to stop or split |
| `BAD_SOURCE_ROW: … INVALID_DECIMAL:x` | Mostly due to insufficient decimal places | Check the decimal places in the file, e.g., use `decimal(9, 4)` for `0.4200` |
| `BAD_SOURCE_ROW: … NULL_NOT_ALLOWED:x` | A non-nullable column contains a NULL value | Ask the user if NULL values are allowed |
| `BAD_SOURCE_ROW: … CHECK:x: …` | Value does not meet the conditions in the format file `check` | Check the original text in the file listed in the error. If the data is actually wrong, ask the user for a corrected file; if the condition is too strict, ask the user before changing |
| `BAD_SOURCE_ROW: … CLEAN_FAILED:x` | The `clean` expression cannot process this value, e.g., division by 0 | Use the original text of the row to check the expression |
| `BAD_SOURCE_ROW: … CODE_NOT_FOUND codes/x.csv:column` | Code is not in the mapping table | Find the code in the listed file, ask the user what the new code is, and add it to the mapping table. Do not add default values yourself |
| `JSON_PARSE_ERROR`, `XML_PARSE_ERROR` | Content is not valid JSON or XML. If it shows `json_get on a text of …`, it is text within a column | Check the original line. If a column contains multiple types of content, use `CASE WHEN` to extract only the correct one; if the data is truly bad, ask the user. Do not change it to null |
| `SEVERAL_VALUES` | The path maps to more than one value, such as a list | Make the path more specific; if a list is required, ask the user how to handle each item |
| `NOT_A_SINGLE_VALUE` | The path maps to an entire object | Add the name inside the path, e.g., change `customer` to `customer/name` |
| `REGEXP_TOO_SLOW` | The pattern attempted too many times for a certain value and stopped; does not mean it does not match | Change the pattern: avoid nested repetitions like `(a+)+`, or specify length, e.g., `\d{1,20}` |
| `CHECK_FAILED: … last.count is …` | Difference from the last loading is too large | First check if the file is incomplete. Only change the condition if the user confirms the change is normal |
| `CHECK_FAILED: '…' does not meet the conditions` | The number of rows or the total amount in the file is unreasonable; the actual numbers are in parentheses | First check if the file is incomplete, then ask the user. Do not relax the conditions yourself |
| `STOPPED_BY_RULE: …` | A `fail('…')` in the pipeline was calculated; the rest is the message of its author | Check the data as the message says. Do not delete `fail` to make the run succeed |
| `NO_TOKEN_KEY: tokens of personal data need a key …` | Environments other than `dev` must perform tokenization (`pii_policy = "tokenize"`, `TOKENIZE_PII`, dataset queries), but `CLEARPIPE_PII_KEY` is not set | Tell the user to set this environment variable; do not switch to `dev` and do not remove `pii` |
| `WRONG_FILE: '…' does not fit the name` | The filename and the `name` in the format file are different | Check if the wrong file was selected in the `uri` |
| `WRONG_FILE: … is of …, before the first version` | The file date is earlier than all versions | Ask the user for the format of the old file and add a new version |
| `MISSING_COLUMN: '…' has no column […]` | The file header is missing a column defined in the format file | The counterpart changed the format: add a new version, see [formats.md](formats.md). If the error says `the columns fit '…'`, it means the wrong version was used |
| `BAD_SOURCE_ROW: … NO_HEADER: no 'x' … it` | This row needs to access the value of another row, but that row does not exist in the file | Check if the file is missing a header or trailer; the order of `[records.…]` must match the file |
| `WRONG_COUNT: item_count is 9, but 'items' has 0 to 5 items` | The number of items exceeds the upper limit of `list(…)` | Verify the upper limit specified in the documentation; if many rows are wrong, it is likely the preceding `layout` has shifted |
| `RECORD_TOO_SHORT`／`RECORD_TOO_LONG: with its number of items …` | The length of this record does not match its number of items | Use `clearpipe format show` to verify the length of an item. For files where every record is padded to the same length, you must specify `record_length` |
| `INCOMPLETE_FILE: … missing: …` | A set of files containing `{part}` in the filename is incomplete | Wait for the counterpart to send the listed files; do not modify `parts` to accommodate them |
| `WRONG_FILE: there should be 2 pieces, but there are 3` | There are more files than specified in `parts` | Check if old or duplicate files are mixed in; only modify `parts` if the counterpart actually changed the number of files |
| `there is no column 'x'`, after `formats/….format.md` | A column name in the file of rules is not in the data | Use one of the names that the error lists |
| `has rules in several files` | The same dataset or table has two files of rules | Put them together into one, see [rules.md](rules.md) |
| `'last' is the load of an earlier day` | A rule compares with the last load, but the pipeline has no `biz_date` | Add the parameter `biz_date` to the pipeline |
| `EMPTY_FILE` | The file contains no data | Ask the user if this is normal; if yes, add `allow_empty = true` to the format file (`.format.md`, applicable only to CSV and fixed-width files) |
| `on_parse_error is set, but no node reads 'x.reject'` | There are bad rows, but no node is catching them | Add a sink with `input = "x.reject"`; or remove `[on_parse_error]` to stop the process if there are bad rows |
| `contract: … cannot understand 'x.SUM(ead)'` | For reconciliation, amounts must be grouped; you can only use `COUNT()`, `RAW_COUNT()`, `GROUP_BY(column).SUM(column)`, numbers, `+`, `==`, `<=`, and `>=` | Use `x.GROUP_BY(currency).SUM(ead)`. If there is no currency, use another grouping column, see [tests.md](tests.md) |
| `'x' has no single output; name one as stage.port` | Reconciliation used a node with multiple outputs, but no output name was specified | Use "node.output_name" like `x.main.COUNT()`, or use a source node instead |
| `DUPLICATE_KEYS` | Reference table key is not unique | Investigate why it is duplicated; if picking one record, ask the user which sorting to use |
| `LOOKUP_MISS` | Reference table not found | Add reference data, or ask the user if they can split |
| `RECONCILIATION_CONTRACT_FAILED` | Row count or amount does not reconcile | Find which output was missed. If the left side is 0, meaning all rows became bad rows, change the type of `[schema]`. When `[on_parse_error]` is present, use `RAW_COUNT()` on the left side. If there is a summation or `keep_all` in the middle, the row count will change by design; change to verify `node.output_name.COUNT()`, see the end of [flow.md](flow.md). Production output remains unchanged |
| `SCD2_RERUN_INCOMPLETE` | Rerunning a specific day, but the new file has more than 10% fewer keys than the original. Dimension table remains unchanged | Ask the user if the new file contains "only the corrected rows" or "the entire file for that day", then set `rerun_input`, see [nodes-more.md](nodes-more.md) |
| `SCD2_INPUT_NOT_SAVED`、`SCD2_HISTORY_MISSING` | Old data required for rerun does not exist, cannot rerun that day | Stop and inform the user. Do not delete the dimension table to rebuild |
| `ROWS_NOT_FOUND` (`sink.db`) | `mode = "update"` only changes rows, but the table does not have these | Ask the user: `merge` adds them, `on_miss = "ignore"` leaves them out |
| `NULL_KEYS` | `keys` for `merge`, `update` or `replace` contain NULL values | Investigate why they are blank; do not fill with fake values |
| `REPLACE_TOO_WIDE` | Primary key was used for `replace` `keys` | Change to the scope being covered, such as `["biz_date"]` |
| `merge without 'keys' goes by the primary key, but …` | Table has no primary key, or input is missing primary key columns | Write `keys`, or add back the columns |
| `connections.toml has no connection` | No connection configured | For databases see [nodes-db.md](nodes-db.md); for S3, SFTP, REST see [nodes-remote.md](nodes-remote.md) |
| `SOAP_FAULT: …` | Remote SOAP service rejected it; the reason follows | Modify `body` content based on the reason; if unclear, ask the user |
| `NOT_SOAP: …` | Response is not SOAP, usually due to wrong address or a login page | Verify the connection `url` and `uri`; if it is not a SOAP service, remove `soap` |
| `'body' cannot be sent: …` | After filling in parameters, the content is not valid JSON or XML | Modify `body` according to the error |
| `add x to [columns] …` | Query uses `${row.x}` line by line, but `[columns]` does not have this column | Add `x` to `[columns]`, with the same type as the previous node |
| `'body': 'x' is text or a date, so ${row.x} needs quotation marks` | Text and dates within JSON must have quotation marks | Write `"${row.x}"` |
| `SEND_UNKNOWN` | Disconnected after sending or the recipient encountered an error; unsure if received. Subsequent executions will not send until someone decides to | Stop, execute `clearpipe sent list`, and ask the recipient. If the user says it was received, execute `clearpipe sent arrived <name> <key>`; if not received, execute `clearpipe sent again <name> <key>` |
| `EXCEL_CANNOT_HOLD` | An Excel cell cannot hold the data, such as a number exceeding 15 digits, or too many rows | First try `CAST(x AS decimal(18, 8))`; convert numbers to `string`; if there are too many rows, switch to CSV |
| `SEND_REFUSED` | The recipient refused certain rows; the reason follows. Other rows have been sent | Correct the data based on the reason and rerun; only the unsent rows will be sent |
| `SEND_NOT_ACCEPTED` | The recipient rejected the entire transmission, such as incorrect address or login | Verify the connection `url`, `auth`, and `uri` |
| `TOKEN_REFUSED: …` | OAuth2: the server refuses to give a token; its reason follows | `invalid_client`: check `user` (the client ID) and ask the user to type the client secret again; `invalid_scope`: check `scope`; anything else: check `token_url` |
| `NO_TOKEN: …` | The server that gives tokens is not reached or too busy, after five tries | Run it again later; if it stays like this, check `token_url` and the network |
| `the token is not accepted` | There is a token, but this client may not do this | Ask the user to check with the other side what this client may do, and `scope` |
| `KEY_SENT_WITH_OTHER_CONTENT` | The same key was sent previously, but the current value is different | Consult the user. If the recipient should have received a corrected file, add a version or date column to `keys`; do not use `sent again` to bypass |
| `the environment variable X_PASSWORD is not set` | Password is not set | Ask the user to type it on the page of the connection, or to set the environment variable, themselves. Do not fill it in on their behalf |
| `cannot read the password for X_PASSWORD that is kept on this machine` | The encrypted password does not fit the key, or a file cannot be read; usually `passwords.key` in the home folder is gone | Ask the user to type the password again on the page of the connection |
| `DATASET_DAY_MISSING` | The dataset for that day was not written | First execute the pipeline that writes it; add `after` in the schedule. Do not change the reading of other days unless the user agrees. For a month end, check whether the writer uses the business or the calendar one |
| `… days are still in '…' and are not read` | The place in `[dataset]` was changed and the old files were not moved | Tell the user to move the whole folder to the new place in the message; do not move or delete it yourself |
| `last_month_end` is refused | There are two kinds of month end | Ask the user which one: `last_month_end_business` (last business day) or `last_month_end_calendar` (last calendar day) |
| `DATASET_PART_MISSING` | This `part` does not exist | Check the name listed in the message |
| `no pipeline in pipelines/ writes dataset` | Name is incorrect, or the pipeline being written has not been placed in `pipelines/` | Check the name listed in the message |
| `is written by … already` | Two pipelines are writing to the same dataset | Rename one of them |
| `BAD_GZIP` | The `.gz` file is incomplete or not actually compressed | Ask the user to provide the file again |
| `SCRIPT_FAILED` | The `command` script failed | Check the last few lines of the error and modify the script |
| `INVALID_TEXT` | The file encoding does not match the specified `encoding` | Ask the user for the file encoding, e.g., `encoding = "big5"` |
| `PARTIAL_PUBLISH` | Connection lost during file renaming; partial outputs have been updated | Inform the user which ones were renamed, then rerun |

## During `test`

| Error message | Reason | Fix |
| --- | --- | --- |
| `row count mismatch` | Different number of rows | First delete rows in the test that are not provided by the user (e.g., copied from the source file) and keep only the user's examples, then try again. If it still doesn't match, compare line by line using `when` |
| `SQL error: …` | Check the reason after the colon. `table '…' not found` is mostly due to the Input name being different from the left side of `[inputs]` | Check the `[inputs]` of that `target` node and correct the Input in the SQL |
| `row 1 mismatch` even though values are the same | Different decimal places | For amounts, write `5.00`, do not write `5` |
| `column count mismatch (exact mode)` | Expect does not list all columns | Complete the columns, or add `match_mode = "subset"` |
| `is not a date for this table` | A date in a table of a test is written as in the file | Always write `2026-12-22`, also when the file has `20261222` |
| `invalid date parameter '${sys.…}'` | Test did not provide a date | Write `biz_date = "2026-12-22"` in the test `[params]` |
| `say which file the rows are from` | Test format file has no filename | Add `file = "…"` in the test |
| `row 2 of the input is a bad row: …` | Input has a bad row | If it is supposed to be bad, add Expect `reject`; otherwise, change to `clean` or `type` |
| `test requires Input 'x'` | Incorrect Input name | Refer to the table in [tests.md](tests.md) |

## No error reported but results are incorrect

| Phenomenon | Check |
| --- | --- |
| Very slow, `warning` says `the memory was too small` | Data cannot fit in memory and was written to disk, but the result is still correct. Delete overly small `--mem-mb` or `job_memory_mb`; if not set, inform the user that this host has insufficient memory |
| Fewer rows | `warning` says `match no output`; `join` used `inner` |
| A certain output has no file | There is no sink to catch it |
