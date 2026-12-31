// Settings form in the inspector, for nodes whose options are plain settings.
// Each field says which setting it edits; the server writes the values back into the .pipe.md file.
(() => {
  "use strict";

  const COMPARE = [["", tx`Automatic`], ["text", tx`As text`], ["number", tx`As a number`], ["date", tx`Only the date`]];
  const FUNCTIONS = [["sum", tx`Sum`], ["count", tx`Count`], ["count_distinct", tx`Count of different values`], ["max", tx`Largest`], ["min", tx`Smallest`], ["avg", tx`Average`]];
  const ON_MISS = [["null_fill", tx`Leave empty and go on`], ["reject", tx`Send to the reject output`], ["fail_job", tx`Stop the job`]];

  const connection = { key: "connection", label: tx`Connection`, kind: "text", options: "connections", hint: tx`Set up in connections.toml. Passwords are only in environment variables` };
  const trim = { key: "trim_keys", label: tx`Ignore spaces around text keys`, kind: "bool" };

  const ON_DUPLICATE = [["fail_job", tx`Stop and show examples`], ["keep_first", tx`Take one row: the first by the order below`]];
  const duplicates = { key: "on_duplicate", label: tx`When a key appears twice on the right`, kind: "choice", default: "fail_job", options: ON_DUPLICATE };
  const orders = (from) => ({
    key: "order_by", label: tx`Order (compared from the top)`, kind: "orders", from,
    hint: tx`For example upd_time descending takes the latest row. When all are equal, the other columns decide, so the result is the same every time`,
    when: (v) => v.on_duplicate === "keep_first",
  });

  const N = window.TEXT.node;
  // Checks on a whole file or table, before it is read and after it is written.
  const before = (done, count) => [
    ...(done ? [{ key: "preflight.require_done_file", label: N.doneFile, kind: "bool", more: true }] : []),
    { key: "preflight.min_rows", label: N.minRows, kind: "number", hint: N.minRowsHint, more: true },
    ...(count ? [{ key: "preflight.header_trailer", label: N.headerTrailer, kind: "bool", hint: N.headerTrailerHint, more: true }] : []),
  ];
  const breaker = [
    { key: "circuit_breaker.max_reject_rate", label: N.maxReject, kind: "number", hint: N.rateHint, more: true },
    { key: "circuit_breaker.max_row_drop_pct", label: N.maxDrop, kind: "number", hint: N.dropHint, more: true },
  ];

  // One form for reading and one for writing files. The format decides which settings are shown.
  const FORMATS = [["csv", tx`CSV or text with a separator`], ["fixed", tx`Fixed width (mainframe file)`], ["json", "JSON"], ["xml", "XML"], ["parquet", "Parquet"], ["excel", "Excel"]];
  const DELIMITERS = [["", tx`Comma ,`], ["\t", "Tab"], ["|", tx`Bar |`], [";", tx`Semicolon ;`]];
  const ASIAN = [["big5", "Big5"], ["big5-hkscs", tx`Big5 (with Hong Kong characters)`], ["shift_jis", "Shift-JIS"], ["euc-jp", "EUC-JP"], ["gb18030", tx`GB18030 / GBK`]];
  const HOST = [["cp037", tx`Mainframe EBCDIC (cp037, Chinese as cp937)`], ["cp937", tx`Mainframe Traditional Chinese cp937`], ["cp1371", tx`Mainframe Traditional Chinese cp1371 (with €)`], ["cp935", tx`Mainframe Simplified Chinese cp935`], ["cp1388", tx`Mainframe Simplified Chinese cp1388 (with € and GB18030)`], ["cp939", tx`Mainframe Japanese cp939`], ["cp1399", tx`Mainframe Japanese cp1399 (with €)`], ["cp930", tx`Mainframe Japanese cp930 (katakana)`], ["cp1390", tx`Mainframe Japanese cp1390 (katakana, with €)`], ["cp933", tx`Mainframe Korean cp933`], ["cp1364", tx`Mainframe Korean cp1364`], ["cp1140", tx`Mainframe EBCDIC with € (cp1140)`]];
  const TYPES = tx`One column on each line, e.g. amt = decimal(18, 2). Types: string, int, decimal, double, date, timestamp, boolean. Add ! when it cannot be empty`;
  const FIXED = tx`One column on each line, from left to right, e.g. id = string(10), amt = decimal(9, 2), fee = packed(7, 2), name = graphic(10), d = date(yyyyMMdd). Add ? when it may be empty`;
  const EXCEL = tx`One column on each line, e.g. amt = decimal(18, 2) at Amount. After at is the heading (or a letter such as C when there are no headings); without it, the heading is the name`;
  const EXCEL_FILES = /\.(xlsx|xlsm|xlsb|xls|ods)$/i;
  const TREE = tx`One column on each line, e.g. amt = decimal(18, 2) at total/amount. Without at, the value of the same name is taken`;
  let ruleFiles = [];
  const fileForm = (reading) => {
    const named = (v) => v["@place"] === "dataset";
    const format = (v) => (named(v) && "parquet") || v.format || (EXCEL_FILES.test((v.uri || "").trim()) && "excel") || FORMATS.map(([f]) => f).find((f) => f !== "fixed" && (v.uri || "").trim().toLowerCase().replace(/\.gz$/, "").endsWith(`.${f}`)) || "";
    // A format file says all about the content, so only the settings about the file remain.
    // Rules only clean and check, so the content is still described here.
    const described = (v) => (v.format_file || "").trim() !== "" && !ruleFiles.includes(v.format_file.trim());
    const remote = (v) => (v.connection || "").trim() !== "";
    // Each row goes into a request, so nothing about a file is asked.
    const sends = (v) => !reading && remote(v) && !named(v) && (v.body || "").trim() !== "";
    const on = (...formats) => (v) => !described(v) && !sends(v) && formats.includes(format(v));
    const scripted = (v) => !sends(v) && (described(v) || on("csv", "fixed", "json", "xml")(v));
    const layout = [
      { key: "columns", label: tx`Columns`, kind: "pairs", hint: (v) => (on("fixed")(v) ? FIXED : on("excel")(v) ? EXCEL : TREE), when: reading ? on("fixed", "json", "xml", "excel") : on("fixed") },
    ];
    const T = window.TEXT;
    return [
      { key: "@place", label: reading ? N.readFrom : N.writeTo, kind: "choice", default: "file", options: [["file", N.aFile], ["dataset", N.aDataset]], of: (config) => (config.dataset === undefined ? "file" : "dataset") },
      { key: "dataset", needed: true, label: T.dataset, kind: reading ? "pick" : "text", options: "datasets", hint: reading ? T.datasetReadHint : T.datasetWriteHint, when: named },
      ...(reading ? [{ key: "date", optional: true, label: T.date, kind: "text", hint: T.dateHint, when: named }] : []),
      { key: "part", optional: true, label: T.part, kind: "text", hint: reading ? T.partReadHint : T.partWriteHint, when: named },
      { ...connection, when: (v) => !named(v), label: reading ? tx`Connection (optional, a local file when empty)` : tx`Connection (optional, written here when empty)`, optional: true, redraw: true, hint: tx`S3, SFTP, or a REST or SOAP service, set up in connections.toml` },
      { key: "uri", label: reading ? tx`File` : tx`Output file`, kind: "text", hint: (v) => (remote(v) ? (reading ? tx`Path in the connection, e.g. in/txn_*.csv. For a REST API the rest of the address, e.g. /orders or /cust/\${row.cust_id}` : tx`Path in the connection, e.g. out/txn.csv. For a REST or SOAP service the rest of the address, e.g. /payments`) : reading ? tx`A file, a folder or *.csv. A .gz file is unpacked by itself` : tx`Packed when the name ends with .gz`), redraw: true, when: (v) => !named(v), optional: true },
      ...(reading ? [
        { key: "query", label: tx`REST query (optional)`, kind: "pairs", hint: tx`One on each line, e.g. date = \${param.biz_date:yyyy-MM-dd}`, when: remote },
        { key: "pages", label: tx`REST pages (optional)`, kind: "pairs", hint: tx`When the reply has the address of the next page: next = links/next. By page: param = page. By row: param = offset, start = 0, step = 100`, when: (v) => remote(v) && on("json")(v) && !(v.body || "").trim() },
        { key: "body", optional: true, label: tx`Send this to a REST or SOAP service (optional)`, kind: "area", redraw: true, hint: tx`JSON or XML, sent with POST. For asking only, because it may be sent again. Dates such as \${param.biz_date:yyyy-MM-dd} can be used, and \${row.cust_id} when it asks about each row`, when: (v) => remote(v) && !named(v) && on("json", "xml", "csv")(v) },
        { key: "soap", optional: true, label: tx`SOAPAction (SOAP services only)`, kind: "text", hint: tx`From the description of the service (WSDL). The envelope is then added by itself. When a whole envelope is pasted above, this can stay empty`, when: (v) => remote(v) && on("xml")(v) && (v.body || "").trim() !== "" },
      ] : [
        { key: "body", optional: true, label: tx`Send each row to a REST or SOAP service (optional)`, kind: "area", redraw: true, hint: tx`JSON or XML with the columns as \${row.amount}, e.g. {"ref": "\${row.txn_id}", "amt": \${row.amount}}. No file is written. Rows are sent when all checks have passed. An answer 200 counts as success; what it says is not read`, when: (v) => remote(v) && !named(v) },
        { key: "keys", needed: true, label: tx`Columns that tell a row from all others`, kind: "columns", from: "input", hint: tx`A row that was sent is never sent again, also when the pipeline is run again`, when: sends },
        { key: "soap", optional: true, label: tx`SOAPAction (SOAP services only)`, kind: "text", hint: tx`From the description of the service (WSDL). The envelope is then added by itself. When a whole envelope is pasted above, this can stay empty`, when: (v) => sends(v) && v.body.trim().startsWith("<") },
      ]),
      { key: "format_file", optional: true, label: tx`Format file (optional)`, kind: "text", options: "formats", redraw: true, hint: reading ? tx`e.g. formats/cust.format.md. Columns, cleaning and checks are all in that file. For Excel, JSON, XML and Parquet it has only cleaning and checks` : tx`Can be used for a fixed-width file, e.g. formats/cust.format.md. Columns and encoding are in that file`, when: (v) => !named(v) && !sends(v) && (reading || described(v) || ["", "fixed"].includes(format(v))) },
      { key: "format", label: tx`Format`, kind: "choice", default: "", when: (v) => !described(v) && !named(v) && !sends(v), options: [["", tx`By the name of the file (.csv, .json, .xml, .parquet, .xlsx)`], ...FORMATS] },
      ...layout,
      ...(reading ? [
        { key: "schema", label: tx`Columns (optional)`, kind: "pairs", hint: TYPES, when: (v) => on("csv", "parquet")(v) && (!named(v) || v.schema.trim()) },
        { key: "rows", optional: true, label: tx`Each item of which level is a row`, kind: "text", hint: (v) => (described(v) ? tx`A column with list(…) in the format file, e.g. items: each item becomes a row. When empty, each record is a row and items is JSON` : tx`e.g. data/orders. In XML start from the outermost level; in JSON leave it empty for the outermost`), when: (v) => described(v) || on("json", "xml")(v) },
      ] : []),
      reading
        ? { key: "sheet", optional: true, label: tx`Sheets (optional)`, kind: "sheets", hint: tx`One name on each line; not needed when the file has only one sheet. Several sheets become one table, with the name of the sheet in _source_sheet. * stands for any text: * is every sheet, 2026-* those of one year`, when: on("excel") }
        : { key: "sheet", optional: true, label: tx`Sheet (optional)`, kind: "text", hint: tx`Sheet1 when empty`, when: on("excel") },
      ...(reading ? [] : [{ key: "more_sheets", label: tx`More sheets (optional)`, kind: "pairs", hint: tx`One on each line: the name of the sheet = the step that its rows come from, e.g. Details = orders. The sheet above has the rows of the line on the canvas`, when: on("excel") }]),
      ...(reading ? [{ key: "range", optional: true, label: tx`Range (optional)`, kind: "text", hint: tx`e.g. B4:F: headings on row 4, columns B to F, down to the last row`, when: on("excel") }] : []),
      { key: "delimiter", label: tx`Separator`, kind: "choice", default: "", options: DELIMITERS, when: (v) => on("csv")(v) },
      ...(reading ? [{ key: "header", label: tx`Where the names of the columns are`, kind: "choice", default: "", options: [["", tx`At the top; each row is a record`], ["left", tx`At the left; each column is a record`]], redraw: true, when: on("excel") }] : []),
      { key: "has_header", label: tx`The first line has the column names`, kind: "bool", default: true, when: (v) => on("csv", "excel")(v) && !(reading && on("excel")(v) && v.header === "left") },
      {
        key: "encoding", label: tx`Encoding`, kind: "choice", default: "", when: reading ? on("csv", "fixed", "json", "xml") : on("csv", "fixed"),
        options: (v) => on("fixed")(v)
          ? [["", reading ? tx`Automatic (mainframe or ASCII; mainframe Chinese as cp937)` : "ASCII"], ["ascii", "ASCII"], ["utf-8", "UTF-8"], ...ASIAN, ...HOST]
          : [["", reading && !on("csv")(v) ? tx`Automatic` : "UTF-8"], ...(reading ? [] : [["utf-8-bom", tx`UTF-8 (to open in Excel)`]]), ...ASIAN],
      },
      ...(reading ? [{ key: "keep_text", label: tx`Keep text exactly as it is written`, kind: "bool", hint: tx`Spaces around a text stay, and the word NULL is a text. When off, both are taken away`, when: on("csv"), more: true }] : []),
      { key: "record_end", label: tx`Between records`, kind: "choice", default: "", when: on("fixed"), options: [["", reading ? tx`Automatic` : tx`Automatic (new lines for text, nothing for mainframe files)`], ["newline", tx`New line`], ...(reading ? [] : [["crlf", tx`Windows new line`]]), ["none", tx`Nothing`], ["length", tx`A length before each record (mainframe VB file)`]] },
      { key: "record_length", label: N.recordLength, kind: "number", hint: N.recordLengthHint, when: on("fixed"), more: true },
      ...(reading ? [] : [
        { key: "blank_if_null", label: tx`Columns whose NULL is written as blank (optional)`, kind: "columns", from: "input", hint: tx`all for every column. NULL in a column that is not listed stops the run`, when: on("fixed") },
        { key: "quotes", label: tx`Quotes`, kind: "choice", default: "", options: [["", tx`Only when needed`], ["always", tx`Always`], ["never", tx`Never (stops when a value has the separator)`]], when: on("csv") },
        { key: "line_end", label: tx`New line`, kind: "choice", default: "", options: [["", tx`Unix (LF)`], ["crlf", tx`Windows (CRLF)`]], when: on("csv") },
        { key: "null_text", optional: true, label: tx`Write NULL as (optional, blank when empty)`, kind: "text", hint: tx`e.g. NULL or \\N`, when: on("csv") },
        { key: "date_format", optional: true, label: tx`Date format (optional)`, kind: "text", hint: tx`2026-12-31 when empty, e.g. yyyyMMdd`, when: on("csv") },
        { key: "timestamp_format", optional: true, label: tx`Time format (optional)`, kind: "text", hint: tx`2026-12-31T23:59:59 when empty, e.g. yyyy-MM-dd HH:mm:ss`, when: on("csv") },
        { key: "header", optional: true, label: T.header, kind: "text", hint: T.headerHint, when: (v) => !named(v) && !sends(v) && ["csv", "fixed"].includes(format(v)) },
        { key: "trailer", optional: true, label: T.trailer, kind: "text", hint: T.trailerHint, when: (v) => !named(v) && !sends(v) && ["csv", "fixed"].includes(format(v)) },
        { key: "done", label: T.done, kind: "bool", when: (v) => !named(v) && !sends(v) },
        { key: "layout", label: tx`JSON layout`, kind: "choice", default: "lines", options: [["lines", tx`One record on each line (JSON Lines)`], ["array", tx`One big list [ … ]`]], when: on("json") },
        { key: "root", optional: true, label: tx`Outermost element`, kind: "text", hint: tx`rows when empty`, when: on("xml") },
        { key: "row", optional: true, label: tx`Element of each row`, kind: "text", hint: tx`row when empty`, when: on("xml") },
      ]),
      ...(reading ? [
        { key: "on_parse_error.route_to", label: N.badRows, kind: "choice", default: "", options: [["", N.badRowsStop], ["reject", N.badRowsReject]], hint: N.badRowsHint, when: (v) => format(v) !== "parquet" || described(v), more: true },
        { key: "lines", label: N.jsonLines, kind: "bool", when: on("json"), more: true },
        { key: "has_header_trailer", label: N.hdrTrl, kind: "bool", when: on("fixed"), more: true },
        { key: "record_type", optional: true, label: N.recordType, kind: "text", hint: N.recordTypeHint, when: on("fixed"), more: true },
        { key: "pii", label: N.pii, kind: "columns", hint: N.piiHint, when: on("csv", "fixed"), more: true },
        ...before(true, true),
      ] : [
        { key: "commit_protocol", label: N.publish, kind: "choice", same: "two_phase_staging", default: "", options: [["", N.publishLater], ["direct", N.publishDirect]], when: (v) => !named(v) && !sends(v), more: true },
        ...breaker,
      ]),
      { key: "command", label: tx`Script to ${reading ? tx`read` : tx`write`} through (optional)`, kind: "lines", hint: tx`e.g. ${reading ? tx`decrypt.sh to decrypt` : tx`encrypt.sh to encrypt`}. The first line is a file in scripts/, then one argument on each line`, redraw: true, when: scripted, more: true },
      { key: "secret", label: tx`Secrets for the script (optional)`, kind: "lines", hint: tx`Only names of environment variables, one on each line`, when: (v) => scripted(v) && v.command.trim(), more: true },
    ];
  };

  const from = (...kinds) => (v) => kinds.includes(v.from);
  const ruled = (key) => (v, node) => node.config?.[key] !== undefined;
  const kindOf = (kind) => (v) => (v.format || "csv") === kind;
  const DELIMITERS_EN = [["", N.comma], ["\t", "Tab"], ["|", "|"], [";", ";"]];
  const FORMS = {
    "source.file": fileForm(true),
    "sink.file": fileForm(false),
    "source.db": [
      connection,
      { key: "table", label: tx`Table`, kind: "text", choose: true, hint: tx`e.g. public.customer. Leave empty to write your own SQL`, unless: "sql" },
      { key: "sql", label: tx`Or an SQL query`, kind: "area", hint: tx`Values as $biz_date. Names, such as a schema that differs between dev and prod, as \${env.schema}`, unless: "table" },
      { key: "pre_sql", label: tx`SQL to run before reading (optional)`, kind: "statements", hint: tx`For example to make a temporary table. Undone when the pipeline fails` },
      { key: "post_sql", label: tx`SQL to run after everything is written (optional)`, kind: "statements", hint: tx`For example to mark rows as handled. Not run when the pipeline fails` },
      { key: "format_file", optional: true, label: N.rulesFile, kind: "text", options: "rules", hint: N.rulesFileHint, more: true },
      { key: "schema", label: tx`Columns (optional)`, kind: "pairs", hint: TYPES, more: true },
      ...before(false, false),
    ],
    "transform.join": [
      { key: "how", label: tx`Kind of join`, kind: "choice", default: "inner", options: [["inner", tx`inner: only rows found on both sides`], ["left", tx`left: every row on the left`], ["full", tx`full: every row on both sides`]] },
      { key: "keys", label: tx`Key columns (left = right)`, kind: "keys", left: "left", right: "right" },
      trim,
      { key: "select", label: tx`Columns to add from the right`, kind: "columns", from: "right", hint: tx`All when none is chosen. A column of the same name gets _right` },
      { key: "right_filter", optional: true, label: tx`Filter the right side first (optional)`, kind: "text", hint: tx`e.g. status = 'A'. Filtered before the join, so a left join loses no rows` },
      { ...duplicates, options: [...ON_DUPLICATE, ["keep_all", tx`Keep all (one row may become several)`]] },
      orders("right"),
    ],
    "transform.lookup": [
      { key: "keys", label: tx`Key columns (main = reference)`, kind: "keys", left: "main", right: "ref" },
      trim,
      { key: "range", label: tx`Also match a range, such as dates of effect`, kind: "range" },
      { key: "select", label: tx`Columns to bring back`, kind: "columns", from: "ref", hint: tx`All when none is chosen` },
      { key: "ref_filter", optional: true, label: tx`Filter the reference first (optional)`, kind: "text" },
      // With an end date, one key has many rows by design; overlaps have their own setting.
      { ...duplicates, when: (v) => !v.range?.to },
      { ...orders("ref"), when: (v) => !v.range?.to && v.on_duplicate === "keep_first" },
      { key: "on_miss", label: tx`When nothing is found`, kind: "choice", default: "null_fill", options: ON_MISS },
    ],
    "transform.change_capture": [
      { key: "keys", label: tx`Key columns`, kind: "columns", from: "after", hint: tx`They tell which rows are the same record, e.g. cust_id` },
      { key: "ignore", label: tx`Columns not to compare (optional)`, kind: "columns", from: "after", hint: tx`e.g. update_time. A change in it does not count`, when: (v) => !v.compare.length },
      { key: "compare", label: tx`Compare only these columns (optional)`, kind: "columns", from: "after", hint: tx`All are compared when both are empty`, when: (v) => !v.ignore.length },
      { key: "keep_unchanged", label: tx`Also give rows without changes`, kind: "bool" },
      { ...duplicates, label: tx`When a key appears twice` },
      orders("after"),
    ],
    "transform.surrogate_key": [
      { key: "keys", label: tx`Columns that tell which rows are the same record`, kind: "columns", from: "input", hint: tx`all for every column: then any change gets a new number` },
      { key: "output", label: tx`Name of the key column`, kind: "text", hint: tx`e.g. cust_sk` },
      { key: "key_map", label: tx`Name of the key table`, kind: "text", hint: tx`e.g. customer, which gives the same number every run. temp keeps nothing` },
      { key: "format", optional: true, label: tx`Form (optional, only a number when empty)`, kind: "text", hint: tx`e.g. C{region}-{yyyy}-{seq:8}. {yyyy}, {yy}, {mm}, {dd} are the business date` },
      { key: "start_at", label: N.startAt, kind: "number", hint: N.startAtHint, more: true },
      { key: "restart", label: tx`Count from the start when these change (optional)`, kind: "columns", hint: tx`e.g. region, yyyy. They must be in the form` },
    ],
    "transform.aggregate": [
      { key: "group_by", label: tx`Group by`, kind: "columns", from: "input", hint: tx`All rows become one when none is chosen` },
      { key: "results", label: tx`Results`, kind: "results", from: "input" },
    ],
    "transform.pivot": [
      { key: "keys", label: tx`One row for each`, kind: "columns", from: "input", hint: tx`e.g. acct, for one row for each account` },
      { key: "names_from", label: tx`Column whose values become column names`, kind: "text", hint: tx`e.g. ccy` },
      { key: "values", label: tx`Values that become columns`, kind: "columns", hint: tx`e.g. HKD, USD. USD = amt_usd gives another name` },
      { key: "values_from", label: tx`Columns to fill in`, kind: "columns", from: "input", hint: tx`e.g. amt` },
      { key: "function", label: tx`When several rows meet in one place`, kind: "choice", default: "", options: [["", tx`Stop and show examples`], ["sum", tx`Add them`], ["max", tx`Take the largest`], ["min", tx`Take the smallest`], ["avg", tx`Average`], ["count", tx`Count them`]] },
      { key: "unlisted", label: tx`When a value is not listed`, kind: "choice", default: "fail_job", options: [["fail_job", tx`Stop and say what it is`], ["ignore", tx`Leave it out of the result`]] },
    ],
    "transform.unpivot": [
      { key: "columns", label: tx`Columns that become rows`, kind: "columns", from: "input", hint: tx`e.g. m01, m02. The other columns are kept`, when: (v) => !v.values.length },
      { key: "value_to", label: tx`Column for the value`, kind: "text", hint: tx`e.g. amt`, when: (v) => !v.values.length },
      { key: "name_to", optional: true, label: tx`Column for the old column name (optional)`, kind: "text", hint: tx`e.g. month` },
      { key: "index_to", optional: true, label: tx`Column for the position of the column (optional)`, kind: "text" },
      { key: "skip_empty", label: tx`Leave out empty values`, kind: "bool" },
      { key: "values", label: N.several, kind: "tables", named: N.newColumn, scalar: "columns", add: N.addColumn, hint: N.severalHint, more: true, cols: [{ key: "columns", label: N.fromColumns, kind: "words" }] },
    ],
    "transform.union": [
      { key: "mode", label: tx`How to put them together`, kind: "choice", default: "all", options: [["all", tx`UNION ALL: keep every row`], ["distinct", tx`UNION: drop rows that are exactly the same`]] },
      { key: "missing_columns", label: tx`When one side lacks a column`, kind: "choice", default: "fail_job", options: [["fail_job", tx`Stop and say what is missing`], ["null_fill", tx`Leave it empty`]] },
    ],
    "sink.db": [
      connection,
      { key: "table", label: tx`Table`, kind: "text", choose: true, hint: tx`e.g. public.fact_txn. \${param.name} and \${env.name} can be used` },
      { key: "mode", label: tx`How to write`, kind: "choice", default: "insert", options: [["insert", tx`Add rows`], ["truncate", tx`Empty the table, then load`], ["replace", tx`Replace the same range (such as one day)`], ["merge", tx`Merge by key (change when found, add when not)`], ["update", tx`Only change rows that are there, add none`]], hint: tx`The way to load is chosen by the table, and shown after the run` },
      { key: "keys", label: tx`Columns of the key or range`, kind: "columns", from: "input", hint: (v) => (v.mode === "replace" ? tx`The range that the input covers, e.g. biz_date. With one file for each region, also choose region` : tx`The key of the table when none is chosen`), when: (v) => ["merge", "update", "replace"].includes(v.mode) },
      { key: "on_miss", label: tx`When the table does not have the row`, kind: "choice", default: "fail_job", options: [["fail_job", tx`Stop; nothing is changed`], ["ignore", tx`Leave it out, with a warning that says how many`]], when: (v) => v.mode === "update" },
      { key: "delete_when", optional: true, label: tx`Rows to delete in the table (optional)`, kind: "text", hint: tx`e.g. change_type = 'delete'. These rows are deleted by key, the rest are merged as usual`, when: (v) => v.mode === "merge" },
      { key: "pre_sql", label: tx`SQL to run before writing (optional)`, kind: "statements", hint: tx`An empty line between statements` },
      { key: "post_sql", label: tx`SQL to run after writing (optional)`, kind: "statements", hint: tx`An empty line between statements` },
      ...breaker,
    ],
    "transform.dedup": [
      { key: "keys", label: N.dedupKeys, kind: "columns", from: "input", hint: N.dedupKeysHint },
      { key: "order_by", label: N.sort, kind: "orders", from: "input", hint: N.dedupSortHint },
      { key: "keep", label: N.keep, kind: "choice", default: "last", options: [["last", N.keepLast], ["first", N.keepFirst]] },
    ],
    "transform.scd2": [
      { key: "target_uri", label: N.historyAt, kind: "text", hint: N.historyAtHint },
      { key: "business_keys", label: N.historyKeys, kind: "columns", from: "input", hint: N.historyKeysHint },
      { key: "tracked_cols", label: N.tracked, kind: "columns", from: "input", hint: N.trackedHint },
      { key: "rerun_input", label: N.rerun, kind: "choice", default: "", options: [["", N.rerunAsk], ["corrections", N.rerunSome], ["whole_day", N.rerunAll]], more: true },
      { key: "eff_from_col", optional: true, label: N.effFrom, kind: "text", hint: N.usual("eff_from"), more: true },
      { key: "eff_to_col", optional: true, label: N.effTo, kind: "text", hint: N.usual("eff_to"), more: true },
      { key: "is_current_col", optional: true, label: N.isCurrent, kind: "text", hint: N.usual("is_current"), more: true },
      { key: "surrogate_key_col", optional: true, label: N.versionKey, kind: "text", hint: N.usual("sk_id"), more: true },
      { key: "biz_date_param", optional: true, label: N.dateParam, kind: "text", hint: N.usual("biz_date"), more: true },
    ],
    "transform.fsm": [
      { key: "initial_state", label: N.firstState, kind: "text" },
      { key: "base_score", label: N.baseScore, kind: "number", hint: N.usual("0") },
      { key: "pool_col", optional: true, label: N.poolColumn, kind: "text", hint: N.usual("pool"), more: true },
      { key: "score_col", optional: true, label: N.scoreColumn, kind: "text", hint: N.usual("score"), more: true },
      { key: "path_col", optional: true, label: N.pathColumn, kind: "text", hint: N.usual("_decision_path"), more: true },
      { key: "reasons_col", optional: true, label: N.reasonColumn, kind: "text", hint: N.reasonHint, more: true },
      { key: "max_steps", label: N.maxSteps, kind: "number", hint: N.usual("64"), more: true },
    ],
    "transform.waterfall": [
      { key: "supply_key", optional: true, label: N.supplyKey, kind: "text", list: "supply", hint: N.supplyKeyHint },
      { key: "supply_amt", optional: true, label: N.supplyAmount, kind: "text", list: "supply" },
      { key: "demand_key", optional: true, label: N.demandKey, kind: "text", list: "demand", hint: N.demandKeyHint },
      { key: "demand_amt", optional: true, label: N.demandAmount, kind: "text", list: "demand" },
      {
        key: "passes", label: N.rounds, kind: "tables", ordered: true, add: N.addRound, hint: N.roundsHint, cols: [
          { key: "name", label: N.name, kind: "text" },
          { key: "mode", label: N.howShared, kind: "choice", same: "priority", options: [["", N.inOrder], ["pro_rata", N.byShare]] },
          { key: "order_by", label: N.orderBy, kind: "words", hint: N.orderByHint },
          { key: "filter_value", label: N.onlyLinks, kind: "text", hint: N.onlyLinksHint },
          { key: "max_rounds", label: N.maxRounds, kind: "number", when: (x) => x.mode === "pro_rata" },
        ],
      },
      { key: "link_supply_key", optional: true, label: N.linkSupply, kind: "text", list: "links", hint: N.sameAsSupply, more: true },
      { key: "link_demand_key", optional: true, label: N.linkDemand, kind: "text", list: "links", hint: N.sameAsDemand, more: true },
      { key: "link_cap_col", optional: true, label: N.linkCap, kind: "text", list: "links", hint: N.noLimit, more: true },
      { key: "link_eff_col", optional: true, label: N.linkRate, kind: "text", list: "links", hint: N.usual("1"), more: true },
      { key: "link_weight_col", optional: true, label: N.linkWeight, kind: "text", list: "links", hint: N.weightHint, more: true },
      { key: "link_pass_col", optional: true, label: N.linkRound, kind: "text", list: "links", hint: N.linkRoundHint, more: true },
      { key: "scale", label: N.scale, kind: "number", hint: N.scaleHint, more: true },
    ],
    "transform.sql": [
      { key: "sql", label: "SQL", kind: "area", hint: N.sqlHint },
      {
        key: "join_contracts", label: N.joinChecks, kind: "tables", named: N.joinedInput, add: N.addCheck, hint: N.joinChecksHint, more: true, cols: [
          { key: "keys", label: N.keyColumns, kind: "words" },
          { key: "cardinality", label: N.matches, kind: "choice", same: "many_to_one", options: [["", N.oneMatch], ["one_to_one", N.oneToOne]] },
          { key: "on_violation", label: N.whenBroken, kind: "choice", same: "fail_job", options: [["", N.stopRun], ["warn", N.onlyWarn]] },
        ],
      },
    ],
    "transform.map": [
      {
        key: "outputs", label: N.outputs, kind: "tables", named: N.name, ordered: true, start: { unmapped: "passthrough" }, add: N.addOutput, hint: N.outputsHint, cols: [
          { key: "when", label: N.rowsWhere, kind: "text", hint: N.rowsWhereHint, when: (x) => !x.otherwise },
          { key: "otherwise", label: N.allOthers, kind: "bool" },
          { key: "pii_policy", label: N.piiPolicy, kind: "choice", options: [["", N.piiAsIs], ["mask", N.piiMask], ["tokenize", N.piiToken]] },
          { key: "unmapped", label: N.unmapped, kind: "choice", options: [["", N.asProject], ["drop", N.leaveOut], ["passthrough", N.passOn], ["error", N.stopRun]] },
          { key: "drop", label: N.dropColumns, kind: "words", when: (x) => x.unmapped === "passthrough" || (x.drop || "").trim() },
        ],
      },
      { key: "stage_vars", label: N.stageVars, kind: "tables", named: N.name, scalar: "expr", ordered: true, add: N.addVar, hint: N.stageVarsHint, more: true, cols: [{ key: "expr", label: N.expression, kind: "area" }] },
    ],
    // A file in services/. Its page has an editor of its own for `map`.
    service: [
      { key: "pipe", label: N.runs, kind: "text", options: "flows", hint: N.runsHint },
      { key: "from", label: N.startedBy, kind: "choice", options: [["api", N.byCall], ["file", N.byFile], ["kafka", N.byMessage]] },
      { key: "callers", label: N.callers, kind: "words", hint: N.callersHint, when: from("api") },
      { key: "input", label: N.waitsFor, kind: "words", hint: N.waitsForHint, when: from("file") },
      { key: "folder", optional: true, label: N.folder, kind: "text", hint: N.folderHint, when: from("file") },
      { key: "formats", optional: true, label: N.formats, kind: "text", hint: N.formatsHint, when: from("file") },
      { key: "notify", label: N.notify, kind: "words", hint: N.who, when: from("file") },
      { key: "connection", optional: true, label: N.kafka, kind: "text", options: "connections", hint: N.kafkaHint, when: from("kafka") },
      { key: "read", label: N.topic, kind: "text", when: from("kafka") },
      { key: "send", label: N.send, kind: "tables", named: N.outputName, short: "topic", add: N.addOutput, hint: N.sendHint, when: from("kafka"), cols: [{ key: "topic", label: N.toTopic, kind: "text" }, { key: "key", label: N.messageKey, kind: "text" }] },
      { key: "timeout", optional: true, label: N.timeout, kind: "text", hint: N.timeoutHint, more: true },
      { key: "max_running", label: N.atOnce, kind: "number", hint: N.atOnceHint, when: from("api", "file"), more: true },
      { key: "batch", label: N.batch, kind: "number", hint: N.usual("1000"), when: from("kafka"), more: true },
      { key: "wait", optional: true, label: N.waitBatch, kind: "text", hint: N.usual("200ms"), when: from("kafka"), more: true },
      { key: "group", optional: true, label: N.group, kind: "text", hint: N.groupHint, when: from("kafka"), more: true },
      { key: "start", label: N.earlier, kind: "choice", default: "", options: [["", N.skipEarlier], ["beginning", N.takeEarlier]], when: from("kafka"), more: true },
      { key: "refresh", optional: true, label: N.refresh, kind: "text", hint: N.refreshHint, when: from("api", "kafka"), more: true },
      { key: "calendar", optional: true, label: N.calendar, kind: "text", options: "calendars", hint: N.asProjectWhenEmpty, more: true },
      { key: "alert", label: N.alert, kind: "words", hint: N.alertHint, more: true },
      { key: "worker", label: N.machines, kind: "words", hint: N.machinesHint, when: from("api", "kafka"), more: true },
      { key: "reserve", optional: true, label: N.reserve, kind: "text", hint: N.reserveHint, when: from("api", "kafka"), more: true },
      { key: "params", label: N.values, kind: "pairs", hint: N.valuesHint, more: true },
    ],
    // A file in formats/. Its page has a table for the columns.
    format: [
      { key: "name", optional: true, label: N.fileName, kind: "text", hint: N.fileNameHint },
      { key: "format", label: N.fileKind, kind: "choice", same: "csv", default: "", options: [["", "CSV"], ["fixed", N.fixedWidth]] },
      { key: "delimiter", label: N.delimiter, kind: "choice", default: "", options: DELIMITERS_EN, when: kindOf("csv") },
      { key: "has_header", label: N.hasHeader, kind: "bool", default: true, when: (v) => kindOf("csv")(v) && !v.records.length },
      { key: "encoding", optional: true, label: N.encoding, kind: "text", hint: N.encodingHint },
      { key: "check", label: N.checks, kind: "lines", hint: N.checksHint },
      { key: "warn", label: N.warnings, kind: "lines", hint: N.warningsHint },
      { key: "allow_empty", label: N.allowEmpty, kind: "bool" },
      { key: "parts", label: N.fileParts, kind: "parts", hint: N.filePartsHint, more: true },
      { key: "quote", label: N.quote, kind: "choice", same: "double", default: "", options: [["", '"'], ["single", "'"], ["none", N.noQuote]], when: kindOf("csv"), more: true },
      { key: "skip_lines", label: N.skipLines, kind: "number", when: kindOf("csv"), more: true },
      { key: "keep_text", label: tx`Keep text exactly as it is written`, kind: "bool", hint: tx`Spaces around a text stay, and the word NULL is a text. When off, both are taken away`, when: kindOf("csv"), more: true },
      { key: "record_end", label: N.recordEnd, kind: "choice", default: "", options: [["", N.auto], ["newline", N.newLine], ["none", N.nothing]], when: kindOf("fixed"), more: true },
      { key: "record_length", label: N.recordLength, kind: "number", when: kindOf("fixed"), more: true },
      { key: "record_type", optional: true, label: N.recordType, kind: "text", hint: N.recordTypeAt, more: true },
      { key: "records", label: N.records, kind: "tables", named: N.name, ordered: true, add: N.addRecord, hint: N.recordsHint, more: true, cols: [{ key: "when", label: N.typeIs, kind: "words", hint: N.typeIsHint }, { key: "check", label: N.recordChecks, kind: "words", hint: N.recordChecksHint }] },
    ],
    // A file in formats/ that only cleans and checks.
    rules: [
      { key: "dataset", needed: true, label: window.TEXT.dataset, kind: "pick", options: "datasets", hint: N.rulesDataset, when: ruled("dataset") },
      { key: "connection", needed: true, label: N.connection, kind: "text", options: "connections", when: ruled("table") },
      { key: "table", needed: true, label: tx`Table`, kind: "text", hint: N.rulesTable, when: ruled("table") },
      { key: "format", label: N.rulesKind, kind: "choice", default: "excel", options: [["excel", "Excel"], ["json", "JSON"], ["xml", "XML"], ["parquet", "Parquet"], ["database", N.rulesQuery]], hint: N.rulesKindHint, when: ruled("format") },
      { key: "check", label: N.checks, kind: "lines", hint: N.rulesChecksHint },
      { key: "warn", label: N.warnings, kind: "lines", hint: N.warningsHint },
    ],
    // The block at the top of the file.
    pipeline: [
      { key: "unfinished", label: N.unfinished, kind: "lines", hint: N.unfinishedHint, more: true },
      {
        key: "params", label: N.params, kind: "tables", named: N.name, ordered: true, add: N.addParam, hint: N.paramsHint, cols: [
          { key: "type", label: N.type, kind: "text", list: ["date", "string", "int", "decimal(18, 2)", "double", "boolean", "timestamp"] },
          { key: "default", label: N.defaultValue, kind: "text", hint: N.defaultHint },
          { key: "from", label: N.fromEarlier, kind: "text", hint: N.fromEarlierHint },
          { key: "part", label: N.fromPart, kind: "text", hint: N.fromPartHint },
          { key: "required", label: N.required, kind: "bool" },
          { key: "description", label: N.note, kind: "text" },
        ],
      },
      { key: "input", label: N.inputs, kind: "tables", named: N.name, scalar: "pairs", ordered: true, add: N.addInput, hint: N.inputsHint, cols: [{ key: "pairs", label: N.columns, kind: "area", hint: TYPES }], when: (v, node) => !node.plainInputs },
      { key: "param_sets", label: N.paramSets, kind: "columns", options: "paramFiles", hint: N.paramSetsHint, more: true },
      { key: "version", optional: true, label: N.version, kind: "text", more: true },
      { key: "owner", optional: true, label: N.owner, kind: "text", more: true },
      { key: "deterministic", label: N.deterministic, kind: "bool", hint: N.deterministicHint, more: true },
    ],
    "subflow": [
      { key: "pipe", label: tx`Which pipeline file to use`, kind: "text", options: "pipelines", hint: tx`e.g. pipelines/clean_txn.pipe.md. That file must list its inputs and outputs at the start` },
      {
        key: "params", label: tx`Parameters (optional)`, kind: "pairs",
        hint: (v, node) => {
          const known = (node.subflow?.params || []).map(([name, value]) => (value ? tx`${name} (default ${value})` : name)).join(tx`, `);
          return tx`One on each line, e.g. cutoff = 2026-01-01. cutoff = $biz_date takes the parameter of this pipeline. A parameter of the same name takes the value of this pipeline when left out. ${known ? tx`It takes: ${known}` : ""}`;
        },
      },
    ],
    "exec.db": [
      connection,
      { key: "sql", label: tx`SQL to run`, kind: "statements", hint: tx`e.g. CALL refresh_summary($biz_date). An empty line between statements. Connect it after a sink.db to run it after the write` },
    ],
  };

  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
  const options = (list, current) => list.map(([v, l]) => `<option value="${esc(v)}"${v === current ? " selected" : ""}>${esc(l)}</option>`).join("");
  // `same`: the usual value written out in full, which reads as the choice for an empty setting.
  const choices = (all, value, same) => (all.some(([o]) => o === value) ? all
    : same && value === same ? all.map(([o, l]) => [o || same, l])
    : [...all, [value, value]]);
  const words = (s) => String(s || "").split(/[,\n]/).map((x) => x.trim()).filter(Boolean);

  const KEY = /^([^\s=]+)(?:\s*=\s*([^\s=]+))?(?:\s+as\s+(text|number|date))?$/i;
  const readKey = (raw) => {
    const m = KEY.exec(String(raw).trim());
    return m ? { left: m[1], right: m[2] || m[1], as: (m[3] || "").toLowerCase() } : { left: String(raw), right: "", as: "" };
  };
  const writeKey = (k) => {
    const left = k.left.trim() || k.right.trim();
    const right = k.right.trim() || left;
    return (left === right ? left : `${left} = ${right}`) + (k.as ? ` as ${k.as}` : "");
  };
  const EMPTY_ROW = {
    keys: { left: "", right: "", as: "" },
    results: { name: "", fn: "sum", column: "" },
    tables: {},
    orders: { column: "", direction: "desc" },
  };
  const readResult = ([name, raw]) => {
    const m = /^\s*(\w+)\s*\(\s*(.*?)\s*\)\s*$/.exec(String(raw));
    return m ? { name, fn: m[1].toLowerCase(), column: m[2] } : { name, fn: "sum", column: String(raw) };
  };

  const readOrder = (raw) => {
    const [column, direction] = String(raw).trim().split(/\s+/);
    return { column, direction: (direction || "asc").toLowerCase() };
  };

  // Rows of a table of tables. What a row has besides the columns of the form stays with it.
  const pairLines = (raw) => Object.entries(raw || {}).map(([k, t]) => `${k} = ${t}`).join("\n");
  function readPairs(x) {
    const out = {};
    for (const l of x.split("\n").map((l) => l.trim()).filter(Boolean)) {
      const [, name, type] = l.match(/^"?([^"=]+?)"?\s*=\s*"?([^"]+?)"?$/) || [];
      if (!name) throw new Error(tx`“${l}” must be written as name = type`);
      if (name in out) throw new Error(tx`The column “${name}” is there twice`);
      out[name] = type;
    }
    return out;
  }
  function loadRows(f, raw) {
    const list = f.named ? Object.entries(raw || {}) : (raw || []).map((x) => ["", x]);
    return list.map(([name, x]) => {
      // `ok = "topic"` is short for `ok = { topic = "topic" }`.
      if (f.short && typeof x === "string") x = { [f.short]: x };
      const row = { _name: name, _was: f.scalar ? {} : x };
      for (const c of f.cols) {
        const y = f.scalar ? x : x[c.key];
        row[c.key] = c.kind === "bool" ? y === true : c.key === "pairs" ? pairLines(y) : Array.isArray(y) ? y.join(", ") : String(y ?? "");
      }
      return row;
    });
  }
  const number = (text, label) => {
    const n = Number(text);
    if (!Number.isFinite(n)) throw new Error(N.notNumber(label, text));
    return n;
  };
  function dumpRows(f, rows) {
    const list = [];
    for (const row of rows) {
      const name = (row._name || "").trim(), own = {};
      for (const c of f.cols) {
        const y = row[c.key], text = String(y ?? "").trim();
        if (c.when && !c.when(row)) own[c.key] = null;
        else if (c.kind === "bool") own[c.key] = y === true ? true : null;
        else if (c.key === "pairs") own[c.key] = readPairs(text);
        else if (!text) own[c.key] = null;
        else own[c.key] = c.kind === "words" ? words(text) : c.kind === "number" ? number(text, c.label) : c.kind === "area" ? text : text;
      }
      const empty = !name && Object.values(own).every((y) => y === null || (typeof y === "object" && !Object.keys(y).length));
      if (empty) continue;
      if (f.named && !/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) throw new Error(N.badName(f.label, name));
      if (f.named && list.some(([n]) => n === name)) throw new Error(N.twice(f.label, name));
      // A number or true in the file stays one when nobody changed its text.
      for (const [k, y] of Object.entries(own)) if (typeof y === "string" && String(row._was?.[k] ?? "") === y) own[k] = row._was[k];
      const full = { ...row._was, ...own }, said = Object.keys(full).filter((k) => full[k] !== null);
      list.push([name, f.scalar ? own[f.scalar] ?? "" : f.short && said.length === 1 && said[0] === f.short ? full[f.short] : full]);
    }
    if (!list.length) return null;
    return f.named ? Object.fromEntries(list) : list.map(([, x]) => x);
  }

  // Settings as the form edits them.
  function load(fields, config) {
    const v = {};
    for (const f of fields) {
      if (f.of) { v[f.key] = f.of(config); continue; }
      const raw = f.key.split(".").reduce((c, k) => c?.[k], config);
      if (f.kind === "tables") v[f.key] = loadRows(f, raw);
      else if (f.kind === "parts") v[f.key] = Array.isArray(raw) ? raw.join(", ") : String(raw ?? "");
      else if (f.kind === "words") v[f.key] = Array.isArray(raw) ? raw.join(", ") : raw || "";
      else if (f.kind === "number") v[f.key] = raw == null ? "" : String(raw);
      else if (f.kind === "keys") v[f.key] = (raw || []).map(readKey);
      else if (f.kind === "orders") v[f.key] = (raw || []).map(readOrder);
      else if (f.kind === "results") v[f.key] = Object.entries(raw || {}).map(readResult);
      else if (f.kind === "columns") v[f.key] = Array.isArray(raw) ? raw.slice() : words(raw);
      else if (f.kind === "range") v[f.key] = raw ? { ...raw } : null;
      else if (f.kind === "bool") v[f.key] = raw ?? f.default ?? false;
      else if (f.kind === "pairs") v[f.key] = Object.entries(raw || {}).map(([k, t]) => `${k} = ${t}`).join("\n");
      else if (f.kind === "choice") v[f.key] = raw || f.default;
      else if (f.kind === "lines") v[f.key] = [].concat(raw ?? []).join("\n");
      else if (f.kind === "sheets") v[f.key] = [].concat(raw ?? []).join("\n");
      // A list of statements is shown one per paragraph.
      else v[f.key] = Array.isArray(raw) ? raw.join("\n\n") : raw ?? "";
    }
    return v;
  }

  // What to send: null takes a setting out of the file.
  function dump(fields, v, was, config = {}, node = {}) {
    const out = {};
    for (const f of fields) {
      const x = v[f.key];
      if (f.of) continue; // only for the form
      if (f.when && !f.when(v, node)) out[f.key] = null;
      else if (f.needed && !String(x).trim()) throw new Error(N.fillIn(f.label));
      else if (f.kind === "tables") out[f.key] = dumpRows(f, x);
      else if (f.kind === "words") out[f.key] = words(x).length ? words(x) : null;
      // How many, or which ones, or one word.
      else if (f.kind === "parts") out[f.key] = !x.trim() ? null : /^\d+$/.test(x.trim()) ? +x : x.includes(",") ? words(x) : x.trim();
      else if (f.kind === "number") out[f.key] = x.trim() ? number(x.trim(), f.label) : null;
      else if (f.kind === "keys") out[f.key] = x.filter((k) => k.left.trim() || k.right.trim()).map(writeKey);
      else if (f.kind === "orders") out[f.key] = x.filter((o) => o.column.trim()).map((o) => `${o.column.trim()} ${o.direction}`);
      else if (f.kind === "results") {
        out[f.key] = {};
        for (const r of x.filter((r) => r.name.trim() || r.column.trim())) {
          const column = r.column.trim() || (r.fn === "count" ? "*" : "");
          const name = r.name.trim() || `${r.fn}_${column === "*" ? "rows" : column}`;
          if (name in out[f.key]) throw new Error(tx`The result “${name}” is there twice`);
          out[f.key][name] = `${r.fn}(${column})`;
        }
      } else if (f.kind === "columns") out[f.key] = ["keys", "blank_if_null"].includes(f.key) && x.length === 1 && x[0] === "all" ? "all" : x.length ? x : null;
      else if (f.kind === "range") {
        out[f.key] = x && { value: x.value || "", from: x.from || "", to: x.to || null, include_to: x.include_to || null, on_overlap: x.on_overlap === "take_latest" ? x.on_overlap : null };
      } else if (f.kind === "bool") out[f.key] = x === (f.default ?? false) ? null : x;
      else if (f.kind === "choice") out[f.key] = x === "" ? null : x;
      else if (f.kind === "pairs") {
        // Left alone unless it changed, because sending it drops the comments in the file.
        if (x === was[f.key]) continue;
        const all = readPairs(x);
        out[f.key] = Object.keys(all).length ? all : null;
      }
      else if (f.kind === "statements") {
        const list = x.split(/\n\s*\n/).map((s) => s.trim()).filter(Boolean);
        out[f.key] = list.length ? list : null;
      } else if (f.kind === "sheets") {
        const list = x.split("\n").map((s) => s.trim()).filter(Boolean);
        out[f.key] = list.length > 1 ? list : list[0] ?? null;
      } else if (f.kind === "lines") {
        const list = x.split("\n").filter((s) => s.trim());
        out[f.key] = list.length ? list : null;
      } else out[f.key] = x.trim() || (f.unless || f.optional ? null : "");
    }
    // `preflight.min_rows` is one setting inside the table `preflight`.
    for (const key of Object.keys(out).filter((k) => k.includes("."))) {
      const [table, name] = key.split(".");
      out[table] ??= { ...config[table] };
      if (out[key] === null || out[key] === "") delete out[table][name]; else out[table][name] = out[key];
      delete out[key];
    }
    for (const [k, x] of Object.entries(out)) if (fields.some((f) => f.key.startsWith(`${k}.`)) && !Object.keys(x).length) out[k] = null;
    return out;
  }

  const isSql = (f) => ["area", "statements"].includes(f.kind) && /(^|_)sql$/.test(f.key);
  /** The same text in a large box. What is typed there goes into the field at once. */
  function enlarge(area, title) {
    const d = document.createElement("dialog");
    d.className = "cp-ask cp-large";
    d.innerHTML = `<form method="dialog"><h2>${esc(title)}</h2><textarea class="set-sql" spellcheck="false" aria-label="${esc(title)}"></textarea><div class="acts"><button>${tx`Back to the settings`}</button></div></form>`;
    document.body.append(d);
    const big = d.querySelector("textarea");
    big.value = area.value;
    big.addEventListener("input", () => { area.value = big.value; area.dispatchEvent(new Event("input", { bubbles: true })); });
    d.addEventListener("close", () => { d.remove(); area.focus({ preventScroll: true }); });
    d.showModal();
    big.setSelectionRange(area.selectionStart, area.selectionEnd);
  }

  async function ask(path, what) {
    const r = await fetch(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(what) }), v = reply(await r.json());
    if (!r.ok) throw new Error(v.error);
    return v;
  }
  /** Lines of `schema` for the columns of a table. What was already said about one of them stays. */
  function columnLines(columns, before) {
    const said = new Map(before.split("\n").filter((l) => l.includes("=")).map((l) => [l.slice(0, l.indexOf("=")).trim(), l.trim()]));
    return columns.map(([name, type]) => said.get(name) || `${name} = ${type}`).join("\n");
  }
  // `columns` are those of the inputs by name; `nth` tells the forms of several inputs apart.
  function html(f, v, node, graph, columns, nth) {
    const cols = (from) => columns[from] || [];
    const list = (id, items) => `<datalist id="${id}">${items.map((c) => `<option value="${esc(c)}"></option>`).join("")}</datalist>`;
    const x = v[f.key];
    const of = (y) => (typeof y === "function" ? y(v, node) : y);
    const hint = f.hint ? `<small class="muted">${esc(of(f.hint))}</small>` : "";
    const wrap = (body) => `<div class="form-field"><span>${esc(f.label)}</span>${body.replace(/<(input|select|textarea) /, `<$1 aria-label="${esc(f.label)}" `)}${hint}</div>`;
    switch (f.kind) {
      case "bool":
        return `<label class="set-check"><input type="checkbox" data-set="${f.key}"${x ? " checked" : ""} /> ${esc(f.label)}</label>`;
      case "pick": {
        const all = graph[f.options] || [];
        return wrap(`<select data-set="${f.key}">${options([["", all.length ? N.choose : N.noneYet], ...[...new Set([...all, x])].filter(Boolean).map((n) => [n, n])], x)}</select>`);
      }
      case "choice":
        return wrap(`<select data-set="${f.key}">${options(choices(of(f.options), x, f.same), x)}</select>`);
      case "pairs":
      case "area":
      case "statements":
      case "sheets":
      case "lines": {
        const sql = isSql(f), lines = x.split("\n").length + 1;
        return wrap(`<textarea data-set="${f.key}" class="set-area${sql ? " set-sql" : ""}" spellcheck="false" rows="${sql ? Math.min(28, Math.max(f.key === "sql" ? 12 : 4, lines)) : Math.min(14, Math.max(4, lines))}">${esc(x)}</textarea>
          ${sql ? `<button type="button" class="btn btn-ghost btn-sm" data-large>${tx`Enlarge`}</button>` : ""}`);
      }
      case "keys":
        return wrap(`
          ${list(`setKeyL${nth}`, cols(f.left))}${list(`setKeyR${nth}`, cols(f.right))}
          ${x.map((k, i) => `<div class="set-row">
            <input list="setKeyL${nth}" data-row="${i}" data-part="left" value="${esc(k.left)}" placeholder="${f.left}" />
            <span>=</span>
            <input list="setKeyR${nth}" data-row="${i}" data-part="right" value="${esc(k.right)}" placeholder="${tx`empty when the same`}" />
            <select data-row="${i}" data-part="as" title="${tx`How to compare when the types differ`}">${options(COMPARE, k.as)}</select>
            <button type="button" class="btn-icon" data-del="${i}" title="${tx`Remove`}">×</button>
          </div>`).join("")}
          <button type="button" class="btn btn-ghost btn-sm" data-add>${tx`+ Add key`}</button>`);
      case "orders":
        return wrap(`
          ${list(`setOrdCol${nth}`, cols(f.from))}
          ${x.map((o, i) => `<div class="set-row">
            <span>${i + 1}</span>
            <input list="setOrdCol${nth}" data-row="${i}" data-part="column" value="${esc(o.column)}" placeholder="${tx`Columns`}" />
            <select data-row="${i}" data-part="direction">${options([["desc", tx`Descending`], ["asc", tx`Ascending`]], o.direction)}</select>
            <button type="button" class="btn-icon" data-up="${i}" title="${tx`Move up`}"${i ? "" : " disabled"}>↑</button>
            <button type="button" class="btn-icon" data-del="${i}" title="${tx`Remove`}">×</button>
          </div>`).join("")}
          <button type="button" class="btn btn-ghost btn-sm" data-add>${tx`+ Add a column to order by`}</button>`);
      case "results":
        return wrap(`
          ${list(`setResCol${nth}`, ["*", ...cols(f.from)])}
          ${x.map((r, i) => `<div class="set-row">
            <select data-row="${i}" data-part="fn">${options(FUNCTIONS, r.fn)}</select>
            <input list="setResCol${nth}" data-row="${i}" data-part="column" value="${esc(r.column)}" placeholder="${tx`Columns`}" />
            <span>→</span>
            <input data-row="${i}" data-part="name" value="${esc(r.name)}" placeholder="${tx`Name of the result`}" />
            <button type="button" class="btn-icon" data-del="${i}" title="${tx`Remove`}">×</button>
          </div>`).join("")}
          <button type="button" class="btn btn-ghost btn-sm" data-add>${tx`+ Add result`}</button>`);
      case "tables": {
        const cell = (c, row, i) => {
          if (c.when && !c.when(row)) return "";
          const at = `data-row="${i}" data-part="${c.key}"`, y = row[c.key] ?? "", id = `set_${f.key}_${c.key}${nth}`;
          const note = c.hint ? `<small class="muted">${esc(c.hint)}</small>` : "";
          if (c.kind === "bool") return `<label class="set-check"><input type="checkbox" ${at}${y ? " checked" : ""} /> ${esc(c.label)}</label>`;
          const body = c.kind === "choice" ? `<select ${at}>${options(choices(c.options, y, c.same), y)}</select>`
            : c.kind === "area" ? `<textarea ${at} class="set-area" spellcheck="false" rows="${Math.min(12, Math.max(2, String(y).split("\n").length + 1))}">${esc(y)}</textarea>`
            : `${c.list && !i ? list(id, c.list) : ""}<input ${at}${c.list ? ` list="${id}"` : ""} value="${esc(y)}" spellcheck="false" />`;
          return `<label class="form-field"><span>${esc(c.label)}</span>${body}${note}</label>`;
        };
        return `<fieldset class="set-tables"><legend>${esc(f.label)}</legend>${hint}${x.map((row, i) => `<div class="set-group">
          <div class="set-row">${f.named ? `<input data-row="${i}" data-part="_name" value="${esc(row._name || "")}" placeholder="${esc(f.named)}" aria-label="${esc(f.named)}" spellcheck="false" />` : `<b>${i + 1}</b>`}
            ${f.ordered ? `<button type="button" class="btn-icon" data-up="${i}" title="${esc(N.up)}"${i ? "" : " disabled"}>↑</button>` : ""}<button type="button" class="btn-icon" data-del="${i}" title="${esc(N.remove)}">×</button></div>
          ${f.cols.map((c) => cell(c, row, i)).join("")}</div>`).join("")}
          <button type="button" class="btn btn-ghost btn-sm" data-add>${esc(f.add)}</button></fieldset>`;
      }
      case "columns": {
        const known = f.options ? graph[f.options] || [] : cols(f.from);
        const chips = known.map((c) => `<button type="button" class="set-chip${x.includes(c) ? " on" : ""}" data-chip="${esc(c)}">${esc(c)}</button>`).join("");
        return wrap(`${chips ? `<div class="set-chips">${chips}</div>` : ""}<input data-set="${f.key}" value="${esc(x.join(", "))}" placeholder="${f.options ? tx`Separated by commas` : tx`Column names, separated by commas`}" />`);
      }
      case "range": {
        const on = `<label class="set-check"><input type="checkbox" data-range-on${x ? " checked" : ""} /> ${esc(f.label)}</label>`;
        if (!x) return on;
        const part = (p, label, from) => `<label class="form-field"><span>${label}</span><input list="setRange${from}${nth}" data-part="${p}" value="${esc(x[p] || "")}" /></label>`;
        return `${on}<div class="set-group">
          ${list(`setRangemain${nth}`, cols("main"))}${list(`setRangeref${nth}`, cols("ref"))}
          ${part("value", tx`Date or number in the main input`, "main")}
          ${part("from", tx`Reference: from`, "ref")}
          ${part("to", tx`Reference: to (the latest one when empty)`, "ref")}
          <label class="set-check"><input type="checkbox" data-part="include_to"${x.include_to ? " checked" : ""} /> ${tx`Include the last day`}</label>
          <label class="set-check"><input type="checkbox" data-part="latest"${x.on_overlap === "take_latest" ? " checked" : ""} /> ${tx`Take the latest when ranges overlap (stops otherwise)`}</label>
        </div>`;
      }
      default: {
        const names = f.list ? cols(f.list) : (f.options !== "datasets" && graph[f.options]) || [];
        return wrap(`${names.length ? list(`set_${f.key}${nth}`, names) : ""}<input list="set_${f.key}${nth}" data-set="${f.key}" value="${esc(x)}" spellcheck="false" />${f.choose ? `<button type="button" class="btn btn-ghost btn-sm" data-choose>${tx`Choose from the database`}</button>` : ""}`);
      }
    }
  }

  // Nodes that join one input after the other to the main one: the settings that name them, and
  // those that a further input takes from the first when it has none of its own.
  const JOINED = {
    "transform.join": { main: "left", side: "right", shared: ["keys", "how", "trim_keys"] },
    "transform.lookup": { main: "main", side: "ref", shared: ["keys", "trim_keys", "on_miss"] },
  };

  // One part for each input that is joined, in order. Other nodes have a single part.
  function partsOf(fields, config, joined) {
    const further = (joined && config.more) || [];
    const shared = Object.fromEntries((joined?.shared || []).map((k) => [k, config[k]]));
    return [config, ...further.map((m) => ({ ...shared, ...m }))].map((c, i) => ({
      ref: joined ? c[joined.side] || "" : "",
      alias: joined ? joined.side + (i ? i + 1 : "") : "",
      v: load(fields, c),
    }));
  }

  function dumpFurther(fields, parts, joined) {
    const first = dump(fields, parts[0].v, parts[0].v);
    return parts.slice(1).map(({ ref, v }) => {
      const out = { [joined.side]: ref };
      for (const [k, x] of Object.entries(dump(fields, v, v))) {
        const same = JSON.stringify(x) === JSON.stringify(first[k]);
        if (!joined.shared.includes(k)) out[k] = Array.isArray(x) && !x.length ? null : x;
        else if (!same) out[k] = x ?? false;
      }
      return Object.fromEntries(Object.entries(out).filter(([, x]) => x !== null));
    });
  }

  // Columns that a part can use: those of its own input, and all that were brought together before it.
  function columnsOf(parts, i, known, joined, mainAlias) {
    if (!joined) return known;
    const all = [...(known[mainAlias] || [])];
    for (const p of parts.slice(0, i)) {
      const taken = all.slice();
      const own = (known[p.alias] || []).filter((c) => !p.v.keys.some((k) => k.left === c && (k.right || k.left) === c));
      for (const c of p.v.select.length ? p.v.select : own) all.push(taken.includes(c) ? `${c}_right` : c);
    }
    return { [joined.main]: all, [joined.side]: known[parts[i].alias] || [] };
  }

  // `readColumns` looks up the columns of the inputs when they are not known yet.
  function mount(box, node, graph, save, readColumns) {
    const config = node.config || {};
    ruleFiles = graph.rules || [];
    // Columns described by more than a text are edited in the source.
    const form = box.dataset.form || node.stage_type;
    const plain = (f) => f.kind !== "pairs" || Object.values(config[f.key] || {}).every((t) => ["string", "number", "boolean"].includes(typeof t));
    const unfinished = form.includes(".") || form === "subflow" ? [{ key: "unfinished", label: N.unfinished, kind: "lines", hint: N.unfinishedHint, more: true }] : [];
    const fields = [...FORMS[form], ...unfinished].filter(plain);
    const joined = JOINED[form];
    let open = null;
    const parts = partsOf(fields, config, joined);
    const main = { ref: joined ? config[joined.main] || "" : "", alias: joined?.main };
    const was = { ...parts[0].v };
    const furtherWas = joined && JSON.stringify(dumpFurther(fields, parts, joined));
    let note = "";

    // The input of part `i` becomes the main one; the main one is then joined first, by the same key.
    const makeMain = (i) => {
      const [p] = parts.splice(i, 1);
      const keep = Object.fromEntries(joined.shared.map((k) => [k, p.v[k]]));
      const keys = p.v.keys.map((k) => (k.right.trim() ? { ...k, left: k.right, right: k.left } : { ...k }));
      parts.unshift({ ref: main.ref, alias: main.alias, v: { ...load(fields, {}), ...keep, keys } });
      [main.ref, main.alias] = [p.ref, p.alias];
      note = tx`${p.ref || tx`This input`} is now the main input. Its columns, filter, “appears twice” and range settings no longer apply and are cleared. Check the keys and press “Save”.`;
      draw();
    };
    const inputs = () => `<div class="form-field"><span>${tx`Order of the inputs (merged from the top)`}</span>
      <div class="set-row set-input">${tx`<b>Main input</b><code>${esc(main.ref || tx`(not connected)`)}</code>`}</div>
      ${parts.map((p, i) => `<div class="set-row set-input"><b>${i + 2}</b><code>${esc(p.ref || tx`(not connected)`)}</code>
        <button type="button" class="btn btn-ghost btn-sm" data-main="${i}">${tx`Make it the main input`}</button>
        <button type="button" class="btn-icon" data-earlier="${i}" title="${tx`Move up`}"${i ? "" : " disabled"}>↑</button>
      </div>`).join("")}
      <small class="muted">${tx`To add an input, draw a line to this step or connect it under “Takes its rows from” below.`}</small></div>`;

    const draw = () => {
      const known = node.input_columns || {};
      const shown = parts.map((p) => fields.filter((f) => !f.when || f.when(p.v, node)));
      const filled = (f, v) => { const x = v[f.key]; return f.kind === "choice" ? x !== f.default : f.kind === "bool" ? x !== (f.default ?? false) : x?.length > 0; };
      const part = (p, i) => {
        const columns = columnsOf(parts, i, known, joined, main.alias);
        const one = (f) => `<div data-field="${i}.${f.key}">${html(f, p.v, node, graph, columns, i || "")}</div>`;
        const less = shown[i].filter((f) => f.more);
        // What is seldom needed is folded, unless the file uses it.
        open ??= less.some((f) => filled(f, p.v));
        const body = shown[i].filter((f) => !f.more).map(one).join("") + (less.length ? `<details class="set-more"${open ? " open" : ""}><summary>${N.more}</summary>${less.map(one).join("")}</details>` : "");
        return parts.length > 1 ? `<div class="set-part"><h5>${tx`${i + 2}. Merge ${esc(p.ref || tx`(not connected)`)}`}</h5>${body}</div>` : body;
      };
      box.innerHTML = `<h4>${esc(box.dataset.title || tx`Settings`)}</h4>${note ? `<div class="muted set-note">${esc(note)}</div>` : ""}${joined ? inputs() : ""}${parts.map(part).join("")}
        <button type="button" class="btn btn-primary btn-sm" data-save>${esc(N.save)}</button>`;
      box.querySelector(".set-more")?.addEventListener("toggle", (e) => { open = e.target.open; });
      parts.forEach((p, i) => shown[i].forEach((f) => bind(box.querySelector(`[data-field="${i}.${f.key}"]`), f, p.v)));
      box.querySelectorAll("[data-main]").forEach((b) => b.addEventListener("click", () => makeMain(+b.dataset.main)));
      box.querySelectorAll("[data-earlier]").forEach((b) => b.addEventListener("click", () => {
        const i = +b.dataset.earlier;
        parts.splice(i - 1, 0, ...parts.splice(i, 1));
        note = tx`The order has changed. When a key uses a column from another input, that input must come first. Press “Save” to keep it.`;
        draw();
      }));
      box.querySelector("[data-save]").addEventListener("click", () => {
        const v = parts[0].v;
        const filled = (k) => fields.find((f) => f.key === k && v[k].trim() && (!f.when || f.when(v, node)));
        for (const f of fields.filter((f) => f.unless && filled(f.key))) {
          const other = [].concat(f.unless).map(filled).find(Boolean);
          if (other) return save(null, tx`Fill in only one of “${f.label}” and “${other.label}”`);
        }
        try {
          const out = dump(fields, v, was, config, node);
          if (joined) {
            if (main.ref !== (config[joined.main] || "")) out[joined.main] = main.ref;
            if (parts[0].ref !== (config[joined.side] || "")) out[joined.side] = parts[0].ref;
            // Left alone unless it changed, because sending it drops the comments in the file.
            const further = dumpFurther(fields, parts, joined);
            if (JSON.stringify(further) !== furtherWas) out.more = further.length ? further : null;
          }
          save(out);
        } catch (e) {
          save(null, e.message);
        }
      });
    };
    const bind = (el, f, v) => {
      const x = () => v[f.key];
      el.querySelectorAll("[data-set]").forEach((inp) => {
        inp.addEventListener(f.kind === "columns" || inp.tagName !== "SELECT" && inp.type !== "checkbox" ? "input" : "change", () => {
          v[f.key] = f.kind === "bool" ? inp.checked : f.kind === "columns" ? words(inp.value) : inp.value;
          if (f.kind === "choice") draw();
          el.querySelectorAll("[data-chip]").forEach((c) => c.classList.toggle("on", x().includes(c.dataset.chip)));
        });
      });
      el.querySelector("[data-large]")?.addEventListener("click", () => enlarge(el.querySelector("textarea"), f.label));
      el.querySelector("[data-choose]")?.addEventListener("click", () => {
        const connection = v.connection.trim();
        if (!connection) return save(null, tx`Choose the connection first`);
        window.chooseTable(connection, async (name, waiting) => {
          const same = name === v[f.key].trim();
          let said = "", lines = null;
          if (fields.some((o) => o.key === "schema")) {
            try {
              const found = await ask("/api/connection/columns", { id: connection, table: name });
              lines = columnLines(found.columns, same ? v.schema : "");
              said = tx`${found.columns.length} columns of ${name} are filled in. Press “Save” to keep them.`;
              if (found.untyped.length) said += ` ${tx`These are read too, but have a type that cannot be written here: ${found.untyped.join(", ")}.`}`;
            } catch (e) {
              said = tx`The table is filled in, but its columns could not be read: ${e instanceof TypeError ? window.TEXT.offline : e.message}`;
              // Those of another table would be wrong.
              if (!same) lines = "";
            }
          }
          // Cancelled, or another step was opened.
          if (!waiting() || !box.isConnected) return;
          v[f.key] = name;
          if (lines !== null) { v.schema = lines; open = true; }
          note = said || note;
          draw();
        });
      });
      if (f.redraw) el.querySelector("[data-set]").addEventListener("change", draw);
      el.querySelectorAll("[data-chip]").forEach((c) => c.addEventListener("click", () => {
        const name = c.dataset.chip;
        v[f.key] = x().includes(name) ? x().filter((n) => n !== name) : [...x(), name];
        draw();
      }));
      if (f.kind === "range") {
        el.querySelector("[data-range-on]").addEventListener("change", (e) => {
          v[f.key] = e.target.checked ? {} : null;
          draw();
        });
        el.querySelectorAll("[data-part]").forEach((inp) => inp.addEventListener("input", () => {
          if (inp.dataset.part === "latest") x().on_overlap = inp.checked ? "take_latest" : "";
          else x()[inp.dataset.part] = inp.type === "checkbox" ? inp.checked : inp.value;
        }));
        return;
      }
      el.querySelectorAll("[data-row]").forEach((inp) => inp.addEventListener("input", () => {
        x()[+inp.dataset.row][inp.dataset.part] = inp.type === "checkbox" ? inp.checked : inp.value;
      }));
      if (f.kind === "tables") el.querySelectorAll("select[data-row], input[type=checkbox][data-row]").forEach((inp) => inp.addEventListener("change", draw));
      el.querySelectorAll("[data-del]").forEach((b) => b.addEventListener("click", () => {
        x().splice(+b.dataset.del, 1);
        draw();
      }));
      el.querySelectorAll("[data-up]").forEach((b) => b.addEventListener("click", () => {
        const i = +b.dataset.up;
        x().splice(i - 1, 0, ...x().splice(i, 1));
        draw();
      }));
      el.querySelector("[data-add]")?.addEventListener("click", () => {
        x().push({ ...EMPTY_ROW[f.kind], ...f.start });
        draw();
      });
      // Start with an empty row rather than an empty list.
      if (EMPTY_ROW[f.kind] && f.kind !== "tables" && !x().length) el.querySelector("[data-add]").click();
    };
    draw();
    const lacking = () => Object.values(node.input_columns || {}).some((c) => c.length === 0);
    if (lacking()) {
      readColumns().then(({ columns, problem }) => {
        if (!box.isConnected) return;
        node.input_columns = columns;
        note = problem && lacking() ? tx`The column names could not be read. You can type them. ${problem}` : "";
        // Someone may already be typing: put the cursor back where it was.
        const boxes = () => [...box.querySelectorAll("input, textarea")];
        const at = boxes().indexOf(document.activeElement);
        const caret = at < 0 ? null : document.activeElement.selectionStart;
        draw();
        const again = boxes()[at];
        again?.focus();
        if (caret !== null) again?.setSelectionRange(caret, caret);
      });
    }
  }

  window.ClearPipeSettings = { has: (type) => type in FORMS, mount };
})();
