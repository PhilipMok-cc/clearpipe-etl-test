# service: triggered from outside

schedule runs by time, service is triggered from outside. Three ways:

- Other systems send JSON, XML, or SOAP and require real-time response: see "Steps". Rules are written in subflow, shared by batch and service, first read [subflow.md](subflow.md).
- Load files as soon as they arrive: see [Load files as soon as they arrive](#load-files-upon-delivery).
- Read Kafka messages: see [last section](#reading-kafka-messages).

## Steps

1. The `pipeline` section of the subflow file must have `[input.<name>]` (specify columns) and `outputs`. Example is [data/split_amount.pipe.md](data/split_amount.pipe.md).
2. Save the service file as `services/<id>.svc.md`, the filename must match the `id`.
3. `clearpipe service check <id>`, modify according to error messages until it passes.
4. Write a JSON file, try `clearpipe service call <id> <file>` locally once. No key required, and no activation required. Services with `sink.db` will actually write data, ask the user first.
5. `clearpipe service on <id>` will be exposed to other systems, **ask the user first**.

## service file

````markdown
# split by minimum amount

~~~~toml service
id = "guide_split"
pipe = "docs/ai/data/split_amount.pipe.md"
from = "api"
callers = ["GUIDE_KEY"]

[params]
min_amount = "60.00"
~~~~
````

- `callers` is the name of the environment variable, one for each calling system. The key value must not be written in the file.
- `[params]` only writes fixed values. When the pipeline has `biz_date`, write `calendar = "hkg"`, do not hardcode the date.
- Other settings are optional: `timeout = "5s"`, `refresh = "10m"`, `max_running`, `alert`.

## Incoming content

```json
{"raw": [{"txn_id": "T1", "amount": "60.00"}, {"txn_id": "T2", "amount": "59.99"}]}
```

The response is `{"ok":[{"txn_id":"T1","amount":"60.00"}],"small":[{"txn_id":"T2","amount":"59.99"}]}`.

- One set per input; if no data, write `[]`. Column names must be exactly the same as `[input.…]`; if the counterpart's name is different, see [the next section](#counterpart-names-are-different-map).
- Decimals must be written as strings `"60.00"`.

### XML and SOAP

The same service also receives XML and SOAP and responds using the same format. **No configuration is required**; the envelope is handled automatically. Each line is an element named after the input, with a customizable outermost name:

```xml
<SplitRequest>
  <raw><txn_id>T1</txn_id><amount>60.00</amount></raw>
  <raw><txn_id>T2</txn_id><amount>59.99</amount></raw>
</SplitRequest>
```

`service call <id> <file>` can also use XML files. The syntax for `[map.…]` is the same; attributes are written as `@name`. WSDL and WS-Security are not supported.

## Counterpart names are different: `map`

If the counterpart's JSON cannot be changed, write the mapping in the service file. Only write the differences; unlisted ones follow the same name. Do not change the subflow column name for this.

```````markdown
# Split transaction lines by minimum amount

~~~~toml service
id = "guide_branch"
pipe = "docs/ai/data/split_amount.pipe.md"
from = "api"
callers = ["GUIDE_KEY"]

[map.raw]
rows = "branch/deals"

[map.raw.columns]
txn_id = "ref"
amount = "money/amount"
~~~~
```````

````json
{"branch": {"code": "001", "deals": [{"ref": "T1", "money": {"amount": "60.00", "ccy": "HKD"}}]}}
````

- The `rows` in `[map.<input>]` are the data row positions; if not written, use the input name.
- In `[map.<input>.columns]`, the left side is the pipeline column, and the right side is the position within the JSON or XML. The syntax is the same as [Reading JSON](nodes-more.md#read-json): `/` is the next level, `../` is the previous level, do not write `[ ]`.
- For inputs with `[map.…]`, unused columns will be skipped rather than rejected. Therefore, you must test with real examples: `clearpipe service call <id> <file> --rows` only displays the converted data rows without calculating or writing, and lists unused positions and empty columns.
- The value format remains unchanged; decimals must still be text. Change the returned column names in the subflow output.

## Rules

1. `sink.db` must use `mode = "merge"` and `keys` because the counterpart might resend data.
2. Do not use `sink.file`, `exec.db`, `pre_sql`, `post_sql`, `transform.scd2`, `transform.surrogate_key`, or `transform.change_capture`.
3. If a subflow is modified, the running service will use the new version within seconds in `dev`. In other environments it only does so after `clearpipe service use <id>`, **ask the user first**. Run `clearpipe test` before modifying.
4. For status codes, encryption, and addresses, see [../SERVICES.md](../SERVICES.md).

## Load files upon delivery

Use a regular pipeline, not a subflow. For many types of files, first write a format file for each type ([formats.md](formats.md)), then share one pipeline. Example is `pipelines/receive_files.pipe.md`:

`````markdown
# Receive customer files

~~~~toml service
id = "guide_files"
pipe = "pipelines/receive_files.pipe.md"
from = "file"
folder = "data/in"
formats = "formats/received"
~~~~
`````

When there are only one or two fixed files, do not write `folder` and `formats`; instead, write `input = ["src_txn"]`, meaning the pipeline waits for the `source.file`. Its `uri` must contain `${param.biz_date}` so the date is obtained from the filename. Writing several `input` entries means execution occurs only when all arrive on the same day.

1. The pipeline's `sink.db` must use `merge` or `replace`; `insert` cannot be used because corrected files will be reloaded.
2. `notify = ["ops@bank.com"]` is for successful loading notifications; `alert` is for failure notifications. Recipients must be provided by the user.
3. `clearpipe service check <id>` will list which files are being waited for.
4. Files already in the folder before the service is enabled will not be loaded. Use `clearpipe service load <id> <date or filename>`, and **ask the user first**.

## Specify machine: `worker`

Only write `worker = ["api1", "api2"]` if the user requests the service to run on other machines; the names are the names used when running `clearpipe worker --name` on each host. The `[service]` in `clearpipe.toml` must have `workers = "0.0.0.0:7424"`, otherwise `service check` will error. This only applies to `from = "api"` and `"kafka"`. See [SERVICES.md](../SERVICES.md#running-on-multiple-machines).

## Make way for batch jobs: `reserve`

Services and batch jobs are on the same host; if users report slow calls during office hours, use `reserve = "09:00-18:00"`. Only applicable to `from = "api"` and `"kafka"`. See [SERVICES.md](../SERVICES.md#sharing-a-machine-with-batch-jobs).

## Reading Kafka messages

Subflow syntax and rules are the same as API services, with the addition of `[send]`:

``````markdown
# Split messages by minimum amount

~~~~toml service
id = "guide_messages"
pipe = "docs/ai/data/split_amount.pipe.md"
from = "kafka"
read = "txn.in"

[send]
ok = "txn.ok"
small = { topic = "txn.small", key = "txn_id" }
~~~~
``````

1. `connections.toml` must have a connection with `type = "kafka"`, see `connections.toml.example` for the syntax.
2. The left side of `[send]` is the subflow `outputs` name, and the right side is the topic. If only writing to a database, `[send]` is not required.
3. Each message is one line: `{"txn_id": "T1", "amount": "60.00"}`.
4. Rules must be calculated line by line; you cannot use `GROUP BY` or sum multiple lines, because the number of messages in a batch is not fixed.
5. Topics must be created in advance, including the `<read>.bad` for bad rows. **Ask the user first**, do not create them yourself.
6. No configuration is needed in the service file for Avro. If the connection has a `registry`, reading will automatically recognize Avro; for writing, if the topic is defined in the Schema Registry, it writes Avro; otherwise, it writes JSON. The `[send]` output must not have columns that are not defined; if a defined column has no default value and cannot be null, it must be present in the output.
7. If message column names are different, use `[map.<input>.columns]`, syntax is [the same as above](#counterpart-names-are-different-map). Do not write `rows` if there is only one input.
8. Test rules do not require Kafka: `clearpipe service call <id> <JSON file>`, use the API format mentioned above.
