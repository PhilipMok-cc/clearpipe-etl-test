# service

schedule runs by time. service is resident and triggered from outside:

- **Other system calls** (`from = "api"`): sends JSON, XML, or SOAP, ClearPipe calculates in real-time and replies.
- **File delivery** (`from = "file"`): files are checked and loaded immediately upon arrival, then a receipt notification is sent. See [loading files upon delivery](#load-files-upon-delivery).
- **Kafka messages** (`from = "kafka"`): continuously reads a topic, then after calculation, writes to another topic or database. See [Read Kafka messages](#reading-kafka-messages).

## Other system calls

rules are written in a subflow file, shared by batch and service. Batch uses `source.file` to connect the file to the subflow, and service connects the incoming data to the same subflow, so the results on both sides are always identical. Example:

- `pipelines/credit_rules.pipe.md`: scoring rules
- `pipelines/credit_rules_batch.pipe.md`: batch references it
- `services/credit_score.svc.md`: online references it

## Three steps to start

**1. Subflow specifies required columns.** In the `pipeline` section, each input writes one `[input.<name>]`:

```toml
id = "credit_rules"
outputs = { result = "tr_decision.result" }

[input.apps]
app_id = "string!"
age = "int64!"

[input.cust]
cust_id = "string!"
name = "string? pii"
```

**2. Write service file** `services/<id>.svc.md`:

```markdown
# Credit Scoring

~~~~toml service
id = "credit_score"
pipe = "pipelines/credit_rules.pipe.md"
from = "api"
callers = ["BRANCH_KEY", "MOBILE_KEY"]
~~~~
```

**3. Set key, then enable.** Each calling system has its own key, placed in the environment variables of the Master execution environment, minimum 16 characters. The file only contains the name of the environment variable.

```
export BRANCH_KEY=…
export MOBILE_KEY=…
clearpipe service check
clearpipe service call credit_score application.json   # Try once on local machine, no key required
clearpipe service on credit_score
clearpipe ui
```

## Service file configuration

| Setting | Description | Default |
| --- | --- | --- |
| `id`, `pipe` | ID (same as filename), subflow file | Required |
| `from` | `"api"`; for file-based services use `"file"`, for Kafka use `"kafka"` | Required |
| `callers` | Environment variable name for each caller | Required |
| `calendar` | Holiday table, e.g., `"hkg"`. `biz_date` is today; if it's a holiday, use the previous business day | Required if pipeline has `biz_date` |
| `timeout` | Maximum calculation time per call | `"5s"` |
| `refresh` | Interval to re-read reference tables from database and server. Local files are re-read automatically when changed | `"10m"` |
| `max_running` | Number of concurrent calls being calculated | Number of CPU cores |
| `reserve` | When to let batch jobs [#share a host](#sharing-a-machine-with-batch-jobs), e.g., `"09:00-18:00"` | No reservation |
| `worker` | [On which machines to execute](#running-on-multiple-machines), e.g., `["api1", "api2"]` | Master machine |
| `alert` | Whom to notify when issues occur, same format as schedule; `[]` notifies no one | Project `[defaults]`, see [SETTINGS.md](SETTINGS.md) |
| `[params]` | Subflow parameters | Subflow default values |
| `[map.<input>]` | When [#the other side's column names are different](#different-field-names-on-the-remote-side), specify the position of each column in JSON or XML | Same name |

## How to call

```
POST /service/credit_score
Authorization: Bearer <key>

{"apps": [{"app_id": "A1", "age": 42}], "cust": [{"cust_id": "C1"}]}
```

- Content is grouped by the input name, each input is a row of data. If a subflow has five inputs, there must be five groups. If an input has no data, send `[]`; it cannot be omitted.
- Columns are matched by name; order does not matter. If names are different, they can [map](#different-field-names-on-the-remote-side). Having extra, missing, or incorrect type columns will result in rejection with a location description, e.g., `apps[1].age must be a whole number`.
- Write amounts and other decimals as strings: `"12.50"`. Too many decimal places will result in rejection; no rounding will be performed. Write dates as `"2026-12-31"` and times as `"2026-12-31T23:59:59"`.
- Responses are grouped by the subflow `outputs` names: `{"result": [{…}]}`. The number of groups matches the number of outputs, e.g., `{"accepted": [{…}], "returned": [{…}]}`; inputs can also have multiple groups. Decimals are also strings.
- `X-Api-Key: <key>` can also be used. `GET /service/<id>` lists the required columns; the `body` shows the structure of the entire content (after mapping). `GET /health` is for load balancer health checks and does not require a key.
- Maximum 10 MB per request. Use batches for large amounts of data.

| Status | Meaning | Caller should |
| --- | --- | --- |
| 200 | Success | |
| 400 | Content format mismatch | Correct the content |
| 401 | No key or incorrect key | Check the key |
| 404 | Service not found or disabled | |
| 422 | Pipeline validation failed, e.g., reconciliation mismatch | Correct the data |
| 429 | Too many requests | Try again after one second |
| 500 | Pipeline or configuration issue | Hand `X-Request-Id` to the person in charge |
| 503 | Database or network unavailable, or service is starting | Try again later |
| 504 | Exceeded `timeout` | You can safely resend the same file |

The error content is `{"error": {"code": "unknown_column", "message": "…"}}`. 500 and 503 will not disclose internal data to the counterpart; the reason is only written in the logs.

## XML and SOAP

The same service and same address also accept XML and SOAP without configuration. Format is determined by content, and responds using the same format.

```xml
<ScoreRequest xmlns="urn:bank">
  <apps><app_id>A1</app_id><age>42</age></apps>
  <cust><cust_id>C1</cust_id></cust>
</ScoreRequest>
```

```xml
<ScoreResponse xmlns="urn:bank">
  <result><app_id>A1</app_id><score>640</score></result>
</ScoreResponse>
```

- The name of the outermost element is determined by the counterpart. For responses, change `Request` to `Response`; if there is no `Request`, append `Response` at the end; namespace remains the same.
- Each line is an element with the input name; repeat for the number of lines present. If there is no data, do not write it or write an empty element `<cust/>`.
- Empty elements are blank values. Attributes are read using `[map.…]` and written as `@name`.
- Timestamps with time zones will be converted to the project timezone.
- SOAP 1.1 and 1.2 envelopes are automatically unpacked and automatically added when responding. `SOAPAction` does not affect the result because the address already specifies the service.
- The key is still placed in the HTTP header.
- Content with DOCTYPE is always rejected.

XML errors are `<error><code>…</code><message>…</message></error>`, with the same status as JSON. SOAP errors are SOAP Faults, with codes in `detail`. According to SOAP specifications, some statuses will differ:

| JSON and XML | SOAP 1.1 | SOAP 1.2 |
| --- | --- | --- |
| 400 | 500, `Client` | 400, `Sender` |
| 422 | 500, `Client` | 400, `Sender` |
| 504 | 500, `Server` | 500, `Receiver` |
| Others | Unchanged | Unchanged |

Not supported: WSDL generation, WS-Security, attachments (MTOM). Items with `mustUnderstand` in the `Header` will be rejected with a `MustUnderstand` error; other items will be skipped. Kafka messages only accept JSON and Avro.

## Different field names on the remote side

By default, matching is done by name, so nothing needs to be written. If the remote JSON or XML has its own names or hierarchy, write the mapping in the service file, only specifying the differences:

```json
{"application": [{"ref": "A1", "age": 42, "customer": {"id": "C1", "name": "Chan"}}], "branch": "001"}
```

```toml
[map.apps]                 # subflow input apps
rows = "application"       # where the data row is; if not written, it uses the input name

[map.apps.columns]
app_id = "ref"             # pipeline column = position within JSON
                           # age has the same name, no need to write
[map.cust]
rows = "application/customer"

[map.cust.columns]
cust_id = "id"
```

The syntax for positions is the same as [reading JSON files](NODES.md#reading-json-and-xml):

- Starting from the data column, `/` represents the next level and `../` represents the previous level, e.g., `branch = "../branch"`. `rows` starts from the outermost level; if the entire content is a data row, write `"."`.
- Lists do not need to use `[ ]`. Lists passed through `rows` will be read item by item; an object not within a list is a single row.
- XML attributes are written as `@name`, e.g., `ccy = "amount/@ccy"`. The path can start from the outermost element or from within it, so the same mapping can be used for both JSON and XML.
- Multiple inputs can be taken from the same source, but one column can only map to one value and cannot pass through another list.

Differences when the names are the same:

- **Unused content will be skipped** instead of rejected, because the counterpart's JSON usually has other fields. This only affects inputs with `[map.…]` and the outermost level; inputs without it will continue to be checked column by column.
- Therefore, if the counterpart writes an optional field incorrectly, no error will occur, and the column will be blank. Please test with a real example before enabling.
- Error messages use the counterpart's name and location, e.g., `application[1]: 'customer/id' must not be null`.

```
clearpipe service check credit_score                    # Indicates non-existent inputs, columns, and incorrect locations
clearpipe service call credit_score application.json --rows    # Only view the converted rows; ignores unused positions and empty columns; does not calculate or write
clearpipe service call credit_score application.json           # Calculate once with rules; will actually write if sink.db exists
```

Value syntax remains unchanged: decimals must be strings, dates must be `"2026-12-31"`. The response name is the column name of the subflow output; to change it, modify the last node of the subflow.

Kafka service can also be used. When there is only one input, the message itself is a row, so do not write `rows`.

## Writing to database

Subflows can contain `sink.db`, but you must use `mode = "merge"` and specify `keys`. This ensures that if the caller fails to receive a response and resends, the same data will not be written twice. Return 200 only after the write is successful.

Services cannot use:

- `sink.file`, `exec.db`, `pre_sql` and `post_sql`
- `transform.scd2`, `transform.surrogate_key` and `transform.change_capture`, because they need to view an entire day's data

## Reference Tables

Nodes unrelated to input, such as reading exchange rate tables, are calculated only once during loading and shared by all callers.

- In `dev`, local files are read again a few seconds after they change. A file that is being written is read once it has not changed for 3 seconds.
- In other environments the service does not look at the files every second; local files are also read again according to `refresh`.
- Databases, S3, and SFTP are re-read according to `refresh`. They are also re-read at the start of a new business day.
- In other environments, while the design has changed and the new version is not chosen yet, the data is not read again either; see [Update rules](#update-rules).
- If an update fails, continue using previous data and retry every minute, while displaying the reason on the page and notifying the `alert` person.

## Load files upon delivery

The service monitors where files are delivered and executes a regular pipeline once the file is complete. Files remain in place and will not be moved or deleted.

### Fixed File Types

`input` specifies which `source.file` within the pipeline to wait for. The service monitors the `uri` of these nodes, such as `${env.raw_dir}/txn_${param.biz_date}.csv`, so the date is obtained from the filename. When the date in the filename is in a format like `2026-12-22`, use `${param.biz_date:yyyy-MM-dd}` for the `uri`.

```toml
id = "receive_txn"
pipe = "pipelines/load_txn.pipe.md"
from = "file"
input = ["src_txn", "src_rate"]
notify = ["ops@bank.com"]
alert = ["ops@bank.com"]
```

When there are multiple `input`s, the pipeline executes once only after all files for the same day have arrived. If filenames contain parameters other than the date, such as `${param.region}`, they will be grouped by date and region.

### Various File Types

One [format file](NODES.md) per file type, all sharing a single pipeline:

```toml
id = "receive_files"
pipe = "pipelines/receive_files.pipe.md"
from = "file"
folder = "${env.raw_dir}/in"       # Where to send files
formats = "formats/received"       # Folder for format files
notify = ["ops@bank.com"]
alert = ["ops@bank.com"]
```

The service finds the format file by filename, then passes `file` (path), `format` (format file name), and various parts from the filename (e.g., `biz_date`) to the pipeline. To add a new file type, simply add a format file without stopping the service. Example is `pipelines/receive_files.pipe.md`.

- Each file is loaded individually. One failure does not affect others.
- If the filename does not match any format file, or matches two simultaneously, it will not be processed, and the `alert` contact will be notified. Once the format file is added, it will automatically backfill.
- When the pipeline writes files, the `uri` must have enough parts to separate different files, e.g., `${param.format}_${param.biz_date}.csv`; otherwise, later files will overwrite previous ones.

### Splitting data into multiple files

When the format file name contains `{part}` (e.g., `cust_{biz_date}_{part}.csv`), the service waits until the whole group is complete before loading it once. See [format file](NODES.md) for how `parts` define completion. If one part is sent again, the entire group is reloaded.

### How to handle

| Situation | Action |
| --- | --- |
| File transfer incomplete, or recently modified | Wait for a newer `<filename>.done`, or until no changes occur for 30 seconds |
| Same file sent again | Skip if content is identical |
| Same name but different content | Treat as a corrected file and reload the group |
| One bad row | The entire file will not be loaded, and the reason will be listed. The pipeline can catch `reject` to change this behavior |
| Database or network unreachable | Automatically retry up to 3 times |
| Loading process stops midway | Automatically rerun. Since the pipeline has its own SQL and cannot confirm if it was executed, it stops to wait for inspection |
| Multiple files writing to the same table | Load them one by one in chronological order. Files writing to different destinations can be loaded simultaneously |

Since the corrected file will trigger a reload, `sink.db` cannot use `insert`. Use `merge` for the main table and `replace` for daily details.

When the service is first enabled, files already in the folder will not be automatically loaded. If needed, or if you want to reload:

```
clearpipe service load receive_txn 2026-12-22          # A specific day
clearpipe service load receive_files cust_20261222.csv # A specific file
```

### Notification

`notify` receives receipt notifications: which files were loaded, how many rows were written, which failed, and which have not arrived. It is sent only after no new files are detected for 60 seconds, so there is only one notification for hundreds of files; it is sent at most once every 10 minutes. "Not arrived" refers to files with the `{biz_date}` format in the filename when other files for that day have already arrived.

`alert` receives failures and unrecognized filenames; sent immediately the first time, and at most once every 10 minutes thereafter. The logic is the same as the schedule.

### Other settings

| Setting | Description | Default |
| --- | --- | --- |
| `calendar` | When the filename has no date but the pipeline has `biz_date`, use the business day of the loading day | None |
| `max_running` | How many groups to load simultaneously | Half of the CPU cores, maximum 4 |
| `timeout` | Maximum loading time per time | No limit |
| `[params]` | Other pipeline parameters | Pipeline default values |

Each loading executes within its own process, so exhausting memory will not affect the API service. Currently, only local or network disk folders can be accessed; S3 and SFTP cannot be accessed directly.

## Reading Kafka messages

```toml
id = "txn_check"
pipe = "pipelines/txn_rules.pipe.md"   # subflow, same syntax as API service
from = "kafka"
read = "txn.in"
alert = ["ops@bank.com"]

[send]                                 # subflow output name = topic
ok = "txn.checked"
hit = { topic = "txn.alert", key = "account" }
```

Kafka address is written in `connections.toml`, and the password is placed in the environment variable `BANK_KAFKA_PASSWORD` (connection name plus `_PASSWORD`):

```toml
[dev.bank_kafka]
type = "kafka"
brokers = "kafka1.bank:9093,kafka2.bank:9093"
user = "clearpipe"
ca_file = "/etc/ssl/bank-ca.pem"       # Only required for certificates issued by the company internally
```

- `auth` can be `scram-sha-512` (default), `scram-sha-256`, or `plain`. For certificate login, do not write `user`; instead, write `cert_file` and `key_file`. Kerberos is not currently supported.
- Except for local connections, all connections are encrypted. Only write `tls = false` if the internal network is indeed unencrypted.
- Topics for `read` and `[send]`, and `<read>.bad`, must be created in advance. If any are missing, the service will stop and specify which one is missing.

### Message Content

Each message is a JSON object or an [Avro](#avro) record, representing one row of data, with columns following the subflow's `[input.…]`. The JSON type syntax is the same as the API:

```json
{"txn_id": "T1", "account": "A13", "amount": "99.00"}
```

- Different column names can be [mapped](#different-field-names-on-the-remote-side).
- Columns not specified in `[input.…]` will be skipped because the same topic might be used by other systems. Missing required columns or having incorrect values constitutes a bad message.
- When a subflow has multiple inputs, each message must follow the format of the [incoming content](#message-content) and will be calculated one by one.
- Each row of the output is a message. The `key` specifies which column is used as the message key; messages with the same key will maintain their order.

### Avro

Simply add the Schema Registry address to the connection; there is no need to select a format or copy field definitions:

```toml
[dev.bank_kafka]
type = "kafka"
brokers = "kafka1.bank:9093,kafka2.bank:9093"
registry = "https://schema.bank:8081"  # If there are multiple, separate them with commas
registry_user = "clearpipe"            # If no login is required, do not write this. Place the password in the environment variable BANK_KAFKA_REGISTRY_PASSWORD
```

- **Reading**: If the message starts with a schema ID (Confluent format), it will be read according to the definition of that ID; others are treated as JSON. Therefore, a single topic can contain both types, so the service does not need to be modified when the counterparty updates definitions.
- **Writing**: If Schema Registry has a definition for `<topic>-value`, it writes Avro based on the latest definition; otherwise, it writes JSON. The `key` also looks at `<topic>-key`, and that definition must be a single value and cannot be a record. Updates take effect within approximately 5 minutes. ClearPipe only consults definitions and will not register or change them.
- The service page will indicate which topics use Avro.

The output columns and the Avro definition correspond by name; the order does not need to be the same:

| Situation | Action |
| --- | --- |
| Defined column is missing in output | Write the defined default value; if there is no default value but it can be null, write null; otherwise, treat it as a configuration error, stop, and specify which one is missing |
| Column in output is not in definition | Treat it as a configuration error, stop, and specify which one is extra |
| A value in a row cannot fit the definition, e.g., amount too large, too many decimal places, or a required field is null | Place the message into `<read>.bad` |

| Avro type | In subflow type |
| --- | --- |
| `decimal` | `decimal(p, s)`, does not go through floating point, no precision error |
| `date` | `date` |
| `timestamp-…` (UTC) | `timestamp`, convert to local time of `clearpipe.toml`'s `timezone`, convert back to UTC when writing |
| `local-timestamp-…` | `timestamp`, do not convert timezone |
| `int`, `long`, `boolean` | `int64`, `bool` |
| `string`, `enum`, `uuid`, `time-…` | `string` |
| `float`, `double` | `double`; `decimal(p, s)` for an amount |

When a subflow has multiple inputs, each input in the record is an array. Protobuf, `duration`, and `big-decimal` are not supported. When Schema Registry uses company-issued certificates, use a shared connection `ca_file`.

### Rules must be calculated row by row

The service batches waiting messages to calculate them together, so it is fast. The number of items per batch is not fixed; therefore, rules can only be calculated row by row or by looking up reference tables, and cannot sum multiple rows together. To perform statistics, write to the database first, then use a schedule to calculate.

### How to handle

| Situation | Action |
| --- | --- |
| Incorrect format, or pipeline check failed | Put into `<read>.bad` as is, write the reason in header `clearpipe-error`, process other messages as usual |
| Database, network, Kafka, or Schema Registry unreachable | Stop reading and automatically retry. Messages remain in Kafka and will continue from where they stopped once successful |
| Configuration error, such as insufficient write permission | Same as above, until fixed; all messages will not be treated as bad rows |
| Program stops midway | An unfinished batch will be rerun |
| Update rule | Use the new rule after finishing the current batch |
| Disable then enable | Resume from where it stopped |

Because a batch might be processed again:

- Writing to the database requires `mode = "merge"` and `keys`; the result will be the same if written twice.
- Sent topics may have duplicate messages; the output must preserve IDs so the recipient can identify them.

`alert` recipients will receive two types of notifications: bad rows (sent immediately the first time, then at most once every 10 minutes), and stopping reads for more than about one minute. Notifications are also sent after recovery.

When enabling for the first time, processing starts from the message at the moment of enabling. To process previous messages as well, add `start = "beginning"`.

### Other settings

| Setting | Description | Default |
| --- | --- | --- |
| `connection` | Name within `connections.toml` | Can be omitted when there is only one Kafka connection |
| `batch`, `wait` | Max messages per batch, max wait time | `1000`, `"200ms"` |
| `group` | Name used by Kafka to remember the read position (consumer group) | `clearpipe-<id>` |
| `timeout` | Max calculation time per batch; if exceeded, stop and try again | `"60s"` |
| `refresh`, `calendar`, `worker`, `reserve`, `[params]` | Same as API service | |

Can try once without Kafka: write the content in API format, then `clearpipe service call txn_check body.json`. Those with `sink.db` will actually write to the database.

## Running on multiple machines

The service runs on the Master machine by default. Only specify other machines if the computation is too heavy or if you cannot stop operations if one machine fails:

1. Set up Workers according to [WORKERS.md](WORKERS.md), and place the project folder on a shared disk.
2. Add a line to `clearpipe.toml` to specify the address where the service-executing Worker is accepted, then restart the Master:

   ```toml
   [service]
   address = "0.0.0.0:7422"     # Address used by callers, same as before
   workers = "0.0.0.0:7424"     # For Worker use only
   ```

3. Specify the machine name in the service file, which is the name used by `clearpipe worker --name`:

   ```toml
   worker = ["api1", "api2"]
   ```

4. Run `clearpipe worker --name api1` on each machine. If `--reserved` is added, it will not accept other batch jobs.

The caller's syntax and address do not need to be changed.

| service | How it is distributed to each machine |
| --- | --- |
| API | The Master machine is the entry point, forwarding each call to the machine with the fewest active calls. If that machine is too busy or fails midway, it is handed over to another machine |
| Kafka | Each machine reads the topic itself; Kafka will handle the allocation. If there are more machines than partitions, the extra machines act only as backups |
| Waiting for files (`from = "file"`) | Currently only runs on the Master machine; you cannot write `worker` |

- **Environment Variables**: The caller's key, database, and Kafka passwords must be configured on every machine running the service.
- **One machine failed**: Other machines continue to provide service normally, and the "service" page will show "Some machines are operating". If it does not return after 30 seconds, notify the `alert` person, and notify again once it returns. When the entire machine loses network or power, calls currently being calculated will wait approximately 5 seconds longer.
- **Master stopped**: APIs will be unable to connect because the entry point is on that machine. Kafka services will continue to process messages.
- One transfer takes approximately 3 ms more.

## Sharing a machine with batch jobs

Batch jobs will consume all CPU, making services slower. Specify in the service file when the service should take priority:

```toml
reserve = "09:00-18:00"      # Project timezone; use "00:00-24:00" for all day, or it can span across days, e.g., "22:00-06:00"
```

During this period, batch jobs on the same machine:

- **CPU is reserved for service first**, and only uses the rest when the service is idle. Jobs that are already running when the period starts will also follow this and continue until completion.
- **Use less memory**, specifically the `memory_mb` of `[service]` (default 1 GB), which is just enough for the service to perform one calculation. Memory cannot be reclaimed midway, so jobs starting within two hours before the period begins will also use less.

Pipelines and scripts (`command`) in the schedule will both yield; scripts within a pipeline will also yield. How much memory a script uses is determined by itself; ClearPipe cannot control it.

Manual execution (`clearpipe run` and execution on the UI) will not lower CPU priority because someone is waiting for the result, and `clearpipe run` will not leave memory behind. To run a large pipeline manually within the reserved period, you can use `nice -n 10 clearpipe run …`.

When four large sorting jobs run simultaneously, on a 4-core Linux machine, 95% of calls changed from being completed within 88 ms to within 32 ms; it is 11 ms when there are no batch jobs (2026-12-27, development version). To be completely unaffected, use `clearpipe worker --reserved` to give the service a dedicated machine.

If not written, nothing is reserved. It only checks the service file, not whether the service is enabled. Applies to API and Kafka services. The CPU part does not apply to Windows. On macOS, it will lower the priority, but the system largely ignores it: when four large jobs run simultaneously on Apple M6, 95% of calls still take 30 to 40 ms, whereas it is 8 ms normally (2026-12-27, development version).

## Update rules

When you change a service file, a subflow, parameters or connection settings, the environment decides how the service takes the new version:

| Environment | What happens |
| --- | --- |
| `dev` | Automatic. The service takes the new version once the files have not changed for 3 seconds, so it does not use a half-finished design while you save several times |
| Others, such as `uat` and `prod` | Only when somebody chooses it. The service keeps the version that it loaded, and does not look at the files every second |

Outside `dev`, after the design has changed:

- The page of the service shows "Running an earlier version" and a button "Use the new version". `clearpipe service list` says so too.
- Press "Use the new version", or run `clearpipe service use <service>`, and the service loads the design as it is at that moment. A design with a mistake is refused, with the reasons. Some mistakes, such as a function that does not exist, are only found while it is loaded: the earlier version then keeps serving, and the page shows the reason. This needs the role Operator or higher.
- Until then the reference tables are not read again, because data and design have to be loaded together. When it is time to read them again, the people in `alert` are told once.
- When the service program starts again, or the service is turned off and on, it loads the design as it is at that moment.

Neither way needs downtime: calls in hand are finished with the earlier version. Before a service takes a version, it works the rules out once without rows, and writes nothing. When that fails or the new version cannot be loaded, the earlier one keeps serving, and the program tries again every minute.

For services that wait for files (`from = "file"`) there is no difference: each file is loaded with the design of that moment.

After replacing the `clearpipe` executable and restarting the Master, the service program will also restart, with a few seconds of downtime where calls cannot be accepted.

## Address and Encryption

Services have their own address, separate from the design layout. In `clearpipe.toml`:

```toml
[service]
address = "0.0.0.0:7422"     # If not specified, defaults to 127.0.0.1:7422, only local calls allowed
cert = "certs/service.crt"   # PEM, including intermediate certificates
key = "certs/service.key"
```

Encryption is mandatory when exposing to other machines. If a load balancer is already handling HTTPS in front, set `plain_http = true` instead of certificates. New certificates are used automatically after updating the certificate file. `memory_mb` is the memory limit per calculation, defaulting to 1024.

## Service Program

Services run within another program (`clearpipe service serve`) and are automatically started by the Master. If it stops unexpectedly, the Master will restart it and notify the `alert` recipient. Errors in the design layout will not affect the service. When the Master terminates normally, it will also terminate the service. After all services are disabled, it will terminate itself; calls will fail to connect rather than receiving a 404.

Enablement status and call logs are stored in `.clearpipe/services.db`. API logs only include count, time, status, and reason, without request or response content, as they may contain personal data. Loading files logs include file names, content fingerprints (SHA-256), row counts, and failure reasons. Per-minute statistics are kept for 90 days, and issues are kept for the last 1,000 occurrences.

The Monitor page can enable or disable services and view call counts, response times, and issues from the last 60 minutes; Build lists call syntax and allows pasting external JSON to pick columns and try a test ([mapping](#different-field-names-on-the-remote-side)). The Response section lists each output column and type; by clicking "Calculate response", the same JSON is used for calculation to show the response the other side will receive: it reads reference data, but `sink.db` is accessed first, so it won't connect to its database or write to it. Outputs that depend on database answers (e.g., `reject` from `sink.db`) will not be displayed and will be clearly stated. Services reading Kafka will show how many messages are waiting for processing and which topics use Avro. Loading files services will list received files, incomplete ones, and unprocessed ones, and also allow "Reload".

## Speed

Measured on a 4-core Linux machine, production, with the caller on the same machine (2026-12-27):

| Service | Sequential | Concurrent |
| --- | --- | --- |
| Credit score (`credit_score`) | Approx. 7 ms | Approx. 500 times per second |
| Query 1 million rows of customer table | Approx. 9 ms | Approx. 600 times per second |
| Write to PostgreSQL | Approx. 17 ms | Approx. 140 times per second |

At 100 times per second, 99% of credit scores respond within 12 ms. The first call after the large reference table update will be slower because it needs to check for duplicate keys.
