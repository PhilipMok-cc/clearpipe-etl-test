//! How files are written: the settings of CSV output, fixed-width records, and `source.file` and
//! `sink.file`, which stand for all formats.

use std::fs;
use std::path::Path;

mod common;
use common::Job;

/// `data` written by a node of type `ty` with `settings`; gives the bytes of the file or the error.
async fn write(schema: &str, data: &str, ty: &str, settings: &str) -> Result<Vec<u8>, String> {
    let j = Job::new().csv("s", schema, data);
    let out = j.path().join("out.dat");
    let j = j.node("w", ty, &format!("input = \"s\"\nuri = \"{}\"\n{settings}", out.display().to_string().replace('\\', "/")));
    j.run().await.map_err(|e| format!("{e:#}"))?;
    Ok(fs::read(&out).unwrap())
}

const PLAIN: (&str, &str) = (
    "id = \"int\"\nname = \"string?\"\namt = \"decimal(9, 2)?\"\nd = \"date?\"\nt = \"timestamp?\"",
    "id,name,amt,d,t\n1,\"a|b,\"\"c\"\"\",-1.50,2026-01-02,2026-01-02 03:04:05.5\n2,,,,\n",
);

async fn csv(settings: &str) -> Result<String, String> {
    write(PLAIN.0, PLAIN.1, "sink.file", &format!("format = \"csv\"\n{settings}")).await.map(|b| String::from_utf8(b).unwrap())
}

#[tokio::test]
async fn csv_output_has_settings() {
    let plain = "id,name,amt,d,t\n1,\"a|b,\"\"c\"\"\",-1.50,2026-01-02,2026-01-02T03:04:05.500\n2,,,,\n";
    assert_eq!(csv("").await.unwrap(), plain);
    // The two ways of writing must agree on everything the settings do not mention.
    assert_eq!(csv("encoding = \"utf-8-bom\"").await.unwrap(), format!("\u{feff}{plain}"));
    assert_eq!(csv("line_end = \"crlf\"").await.unwrap(), plain.replace('\n', "\r\n"));
    assert_eq!(csv("has_header = false").await.unwrap(), plain.split_once('\n').unwrap().1);
    assert_eq!(
        csv("delimiter = \"|\"\nnull_text = \"NULL\"\ndate_format = \"yyyyMMdd\"\ntimestamp_format = \"dd/MM/yyyy HH:mm:ss.SSS\"").await.unwrap(),
        "id|name|amt|d|t\n1|\"a|b,\"\"c\"\"\"|-1.50|20260102|02/01/2026 03:04:05.500\n2|NULL|NULL|NULL|NULL\n"
    );
    assert_eq!(csv("delimiter = \"\\t\"\nquotes = \"never\"").await.unwrap().lines().nth(1), Some("1\ta|b,\"c\"\t-1.50\t2026-01-02\t2026-01-02T03:04:05.500"));
    assert!(csv("quotes = \"always\"").await.unwrap().starts_with("\"id\",\"name\""));
}

#[tokio::test]
async fn csv_output_never_damages_a_value() {
    for (settings, why) in [
        ("quotes = \"never\"", "row 1, column 'name' holds the delimiter"),
        ("null_text = \"a|b,\\\"\"", "cannot hold quotes"),
        ("timestamp_format = \"yyyy-MM-dd HH:mm:ss\"", "row 1, column 't': 2026-01-02 03:04:05.500 cannot be written whole"),
        ("delimiter = \"||\"", "must be one character"),
        ("delimiter = \"\\\"\"", "must be one character"),
        ("encoding = \"latin9\"", "unknown encoding"),
        ("encoding = \"cp037\"", "EBCDIC is for fixed-width"),
        ("seperator = \"|\"", "unknown setting 'seperator'"),
    ] {
        let e = csv(settings).await.unwrap_err();
        assert!(e.contains(why), "{settings}: {e}");
    }
    let e = write("a = \"string\"", "a\nx\n-\n", "sink.file", "format = \"csv\"\nnull_text = \"-\"").await.unwrap_err();
    assert!(e.contains("row 2, column 'a'") && e.contains("stands for NULL"), "{e}");
    let none = write("a = \"string\"", "a\n", "sink.file", "format = \"csv\"\nencoding = \"big5\"\ndelimiter = \";\"").await.unwrap();
    assert_eq!(none, b"a\n", "a file without rows still has its header");
}

#[tokio::test]
async fn text_encodings_write_exactly_or_not_at_all() {
    let write = |text: &'static str, encoding: &'static str| async move {
        let data = format!("a\nx\n{text}\n");
        let as_csv = write("a = \"string\"", &data, "sink.file", &format!("format = \"csv\"\nencoding = \"{encoding}\"")).await;
        let fixed = format!("format = \"fixed\"\nencoding = \"{encoding}\"\nrecord_end = \"none\"\ncolumns = {{ a = \"string(8)\" }}");
        let as_fixed = write("a = \"string\"", &data, "sink.file", &fixed).await;
        let as_fixed = as_fixed.map(|b| b[8..].to_vec());
        if let Ok(c) = &as_csv {
            let text = &c[4..c.len() - 1];
            assert!(as_fixed.as_ref().unwrap().starts_with(text), "{encoding}: both formats encode alike");
            return Ok(text.to_vec());
        }
        assert!(as_fixed.unwrap_err().contains("row 2, column 'a'"));
        as_csv
    };
    assert_eq!(write("陳中", "big5").await.unwrap(), b"\xb3\xaf\xa4\xa4");
    assert_eq!(write("東京", "shift_jis").await.unwrap(), b"\x93\x8c\x8b\x9e");
    assert_eq!(write("陈", "gbk").await.unwrap(), b"\xb3\xc2");
    // Hong Kong characters are not in plain Big5.
    let hk = write("嘅咗", "big5-hkscs").await.unwrap();
    assert_eq!(hk.len(), 4);
    assert!(write("嘅", "big5").await.unwrap_err().contains("it does in big5-hkscs"));
    for (text, encoding) in [("嘅", "big5"), ("陳", "ascii"), ("陈", "shift_jis"), ("¥5", "shift_jis"), ("€", "shift_jis")] {
        let e = write(text, encoding).await.unwrap_err();
        assert!(e.contains("row 2, column 'a'") && e.contains("does not exist in"), "{text} {encoding}: {e}");
    }
    // And back again.
    for (text, encoding) in [("嘅咗陳", "big5-hkscs"), ("東京", "euc-jp"), ("陈𠮷", "gb18030"), ("é¢~", "cp037"), ("€1", "cp1140"), ("A中文1", "cp037"), ("€中", "cp1140"), ("陳大文", "cp937"), ("陈大文", "cp935"), ("ｱ東京a", "cp930"), ("東京か゚", "cp1399"), ("홍길동", "cp933")] {
        let j = Job::new().csv("s", "a = \"string\"", &format!("a\n{text}\n"));
        let f = j.path().join("f.dat").display().to_string().replace('\\', "/");
        let how = format!("format = \"fixed\"\nuri = \"{f}\"\nencoding = \"{encoding}\"\ncolumns = {{ a = \"string(12)\" }}");
        let mut j = j.node("w", "sink.file", &format!("input = \"s\"\n{how}"));
        j.run().await.unwrap();
        j.body.clear();
        let j = j.node("r", "source.file", &how).out("o", "r");
        j.run().await.unwrap();
        assert!(j.read("o").contains(&format!("{text},f.dat,1")), "{encoding}: {}", j.read("o"));
    }
}

const COLUMNS: &str = "[columns]\nid = \"string(4)\"\ngap = \"skip(2)\"\nn = \"int(5)?\"\nz = \"decimal(7, 2)?\"\n\
    w = \"decimal(9, 2) width 11?\"\np = \"packed(7, 2)?\"\nd = \"date(yyyyMMdd)?\"\nt = \"timestamp(yyyyMMddHHmmss)?\"";
const ROWS: (&str, &str) = (
    "id = \"string\"\nn = \"int?\"\nz = \"decimal(9, 2)?\"\nw = \"decimal(12, 4)?\"\np = \"decimal(7, 2)?\"\nd = \"date?\"\nt = \"timestamp?\"",
    "id,n,z,w,p,d,t\nA1,12,12345.67,1.5,-99999.99,2026-12-24,2026-12-24 01:02:03\nB2,-12,-0.05,-1234567.89,0,1999-01-01,1999-01-01 00:00:00\nC3,,,,,,\n",
);

#[tokio::test]
async fn fixed_width_output_looks_as_described() {
    let columns = COLUMNS.replace("p = \"packed(7, 2)?\"\n", "");
    let (schema, data) = (ROWS.0, ROWS.1);
    let got = write(schema, data, "sink.file", &format!("format = \"fixed\"\n{columns}")).await.unwrap();
    assert_eq!(
        String::from_utf8(got).unwrap(),
        "A1    000121234567       1.502026122420261224010203\n\
         B2    -0012-000005-1234567.891999010119990101000000\n\
         C3                                                 \n"
    );
}

/// What a fixed-width source reads from the file must equal what went in, whatever the settings.
#[tokio::test]
async fn fixed_width_output_can_be_read_back() {
    for encoding in ["ascii", "cp037", "big5", "utf-8"] {
        for end in ["none", "newline", "length", "crlf"] {
            if (encoding, end) == ("cp037", "crlf") {
                continue;
            }
            let how = format!("format = \"fixed\"\nencoding = \"{encoding}\"\nrecord_length = 60\n");
            let j = Job::new().csv("s", ROWS.0, ROWS.1);
            let f = j.path().join("f.dat").display().to_string().replace('\\', "/");
            let mut j = j.node("w", "sink.file", &format!("input = \"s\"\nuri = \"{f}\"\n{how}record_end = \"{end}\"\n{COLUMNS}"));
            let s = j.run().await.unwrap();
            assert!(s.warnings.is_empty(), "{:?}", s.warnings);
            j.body.clear();
            let end = if end == "crlf" { "newline" } else { end };
            let j = j.node("r", "source.file", &format!("uri = \"{f}\"\n{how}record_end = \"{end}\"\n{COLUMNS}")).out("o", "r");
            j.run().await.unwrap();
            assert_eq!(
                j.read("o"),
                "id,n,z,w,p,d,t,_source_file,_source_row\n\
                 A1,12,12345.67,1.50,-99999.99,2026-12-24,2026-12-24T01:02:03,f.dat,1\n\
                 B2,-12,-0.05,-1234567.89,0.00,1999-01-01,1999-01-01T00:00:00,f.dat,2\n\
                 C3,,,,,,,f.dat,3\n",
                "{encoding} {end}"
            );
        }
    }
}

/// Reading a file and writing it with the same layout must give the same bytes.
#[tokio::test]
async fn a_format_file_also_describes_output() {
    let e = |s: &str| connectors::encode_ebcdic_cp037(s, s.len());
    let cpy = "       01 R.\n          05 ID PIC X(4).\n          05 ID-N REDEFINES ID PIC 9(4).\n          05 Z PIC S99V99.\n          \
        05 L PIC S9(3) SIGN LEADING SEPARATE.\n          05 N PIC S9(8) COMP.\n          05 U PIC 9(4) COMP.\n          \
        05 P PIC S9(5)V99 COMP-3.\n          05 Q PIC 9(4) COMP-3.\n          05 FILLER PIC X(2).\n";
    let record = |id: &str, z: &[u8], l: &str, n: i32, p: i128| {
        let q = [0x01, 0x23, 0x4F].as_slice();
        [&e(id), z, &e(l), &n.to_be_bytes(), &[0xEA, 0x60 - 1], &connectors::encode_comp3(p, 7), q, &e("  ")].concat()
    };
    // 9999 is the most that PIC 9(4) holds.
    let mut mainframe = [record("0012", &[0xF1, 0xF2, 0xF3, 0xC4], "+123", 77, 1234567), record("9999", &[0xF0, 0xF0, 0xF5, 0xD0], "-001", -77, -1)];
    for r in &mut mainframe {
        r[16..18].copy_from_slice(&9999u16.to_be_bytes());
    }
    let ascii_cpy = "       01 R.\n          05 ID PIC X(3).\n          05 Z PIC S9(3)V99.\n          05 U PIC 9(3).\n";
    let schema = "record {record_delim='\\n', delim=none}\n(\n  id: int32 {width=5};\n  name: nullable string[6];\n  \
         amt: decimal[7,2] {zoned};\n  d: date {date_format='%dd/%mm/%yyyy'};\n  \
         r: nullable decimal[5,2] {packed};\n  b: int16 {binary, little_endian};\n)\n";
    let delimited = b"    7Chan  123456724/01/2026\x00\x12\x3C\x01\x02\n   -8      000000024/12/2026\x00\x10\x0D\xFF\xFF\n".to_vec();
    for (text, encoding, data, written) in [
        (cpy, "cp037", mainframe.concat(), None),
        // Outside a mainframe a sign is written in front of the digits.
        (ascii_cpy, "ascii", b"ab 1234E007\nc  0001}999\n".to_vec(), Some(b"ab 12345007\nc  -0010999\n".to_vec())),
        (schema, "ascii", delimited, None),
    ] {
        let mut j = Job::new().format("l", text, &format!("encoding = \"{encoding}\""));
        let dir = j.path().display().to_string().replace('\\', "/");
        fs::write(j.path().join("in.dat"), &data).unwrap();
        j = j.node("r", "source.file", &format!("uri = \"{dir}/in.dat\"\nformat_file = \"formats/l.format.md\""));
        j = j.node("w", "sink.file", &format!("input = \"r\"\nuri = \"{dir}/out.dat\"\nformat_file = \"formats/l.format.md\""));
        let s = j.run().await.unwrap();
        assert!(s.warnings.is_empty(), "{:?}", s.warnings);
        let out = fs::read(j.path().join("out.dat")).unwrap();
        assert_eq!(hex(&out), hex(&written.unwrap_or(data)), "{text}");
    }
}

/// PIC X with shifts, PIC G and PIC N, read and written again.
#[tokio::test]
async fn mainframe_chinese_is_read_and_written() {
    let cpy = "       01 R.\n          05 ID PIC X(2).\n          05 NAME PIC X(10).\n          05 SO PIC X.\n          \
        05 CITY PIC G(3) USAGE DISPLAY-1.\n          05 SI PIC X.\n          05 NOTE PIC N(3) USAGE IS NATIONAL.\n";
    // 陳中文 is 5DBF 4C84 4CC5 in code page 937.
    let row = |id: &[u8], name: &[u8], city: &[u8], note: &[u8]| [id, name, &[0x0E], city, &[0x0F], note].concat();
    let good = [
        row(&[0xC1, 0xF1], b"\xC1\x0E\x4C\x84\x4C\xC5\x0F\xF1\x40\x40", b"\x4C\x84\x4C\xC5\x40\x40", b"\x4E\x2D\0\x31\0 "),
        row(&[0xC2, 0xF2], &[0x40; 10], &[0x40; 6], b"\0 \0 \0 "),
    ]
    .concat();
    let job = |data: &[u8], settings: &str| {
        let j = Job::new().format("l", cpy, settings).format("w", cpy, "encoding = \"cp937\"");
        let dir = j.path().display().to_string().replace('\\', "/");
        fs::write(j.path().join("in.dat"), data).unwrap();
        j.node("r", "source.file", &format!("uri = \"{dir}/in.dat\"\nformat_file = \"formats/l.format.md\""))
            .out("o", "r")
            .node("w", "sink.file", &format!("input = \"r\"\nuri = \"{dir}/out.dat\"\nformat_file = \"formats/w.format.md\""))
    };
    let mut j = job(&good, "");
    let s = j.run().await.unwrap();
    assert!(s.warnings.iter().any(|w| w.contains("was read as cp937")), "{:?}", s.warnings);
    assert!(j.read("o").contains("\nA1,A中文1,\x0e,中文,\x0f,中1\n"), "{}", j.read("o"));
    assert_eq!(hex(&fs::read(j.path().join("out.dat")).unwrap()), hex(&good));
    j = job(&good, "encoding = \"cp937\"");
    let s = j.run().await.unwrap();
    assert!(s.warnings.is_empty(), "{:?}", s.warnings);
    // The same bytes are other characters elsewhere.
    j = job(&good[..26], "encoding = \"cp935\"");
    let e = format!("{:#}", j.run().await.unwrap_err());
    assert!(e.contains("does not exist in cp937"), "{e}");
    // Characters of the company's own keep their place.
    let own = row(&[0xC1, 0xF1], &[0x40; 10], b"\xC2\x41\x40\x40\x40\x40", b"\0 \0 \0 ");
    j = job(&own, "encoding = \"cp937\"");
    let s = j.run().await.unwrap();
    assert!(s.warnings.iter().any(|w| w.contains("company's own")), "{:?}", s.warnings);
    assert_eq!(hex(&fs::read(j.path().join("out.dat")).unwrap()), hex(&own));
    // A name cut off in the middle, and a code that is no character.
    for (name, why) in [(b"\x0E\x4C\x84\x4C\xC5\x4C\x84\x4C\xC5\x4C", "does not end (0x0F)"), (b"\x0E\xFE\xFE\x0F\x40\x40\x40\x40\x40\x40", "0xFEFE does not exist")] {
        let e = job(&row(&[0xC1, 0xF1], name, &[0x40; 6], b"\0 \0 \0 "), "").run().await.unwrap_err();
        assert!(format!("{e:#}").contains(why), "{e:#}");
    }
    // Writing.
    for (text, columns, why) in [
        ("中", "a = \"string(3)\"", "the text takes 4 bytes, but the field has 3"),
        ("嘅", "a = \"string(9)\"", "'嘅' (U+5605) does not exist in cp937"),
        ("中A", "a = \"graphic(3)\"", "'A' is a single-byte character"),
    ] {
        let how = format!("format = \"fixed\"\nencoding = \"cp937\"\n[columns]\n{columns}");
        let e = write("a = \"string\"", &format!("a\n{text}\n"), "sink.file", &how).await.unwrap_err();
        assert!(e.contains(why), "{e}");
    }
    let e = format!("{:#}", connectors::parse_copybook("01 R.\n 05 A PIC N(3).").unwrap_err());
    assert!(e.contains("USAGE NATIONAL or USAGE DISPLAY-1"), "{e}");
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02X}")).collect()
}

#[tokio::test]
async fn fixed_width_output_refuses_what_does_not_fit() {
    let schema = "a = \"string?\"\nn = \"int?\"\nx = \"decimal(9, 3)?\"\nd = \"date?\"\nt = \"timestamp?\"";
    let long = "a = \"string(3)\"";
    for (row, columns, why) in [
        ("abcd,,,,", long, "row 2, column 'a': the text takes 4 bytes, but the field has 3"),
        (",,,,", long, "row 2, column 'a': it is NULL"),
        ("\"a\nb\",,,,", long, "line break"),
        (",123456,,,", "n = \"int(5)?\"", "123456 has more than the 5 digits"),
        (",-12345,,,", "n = \"int(5)?\"", "-12345 and its sign need more than 5 bytes"),
        (",,1.234,,", "x = \"decimal(9, 2)?\"", "1.234 has more than 2 decimals"),
        (",,-12345.6,,", "x = \"decimal(9, 2) width 7?\"", "-12345.60 takes 9 characters"),
        (",,,2050-01-01,", "d = \"date(yyMMdd)?\"", "cannot be written whole as yyMMdd"),
        (",,,,2026-01-01 01:00:00", "t = \"date(yyyyMMdd)?\"", "cannot be written whole"),
        (",1,,,", "n = \"date(yyyyMMdd)?\"", "the layout wants a date, but the input has Int64"),
        ("x,,,,", "a = \"int(3)\"", "the layout wants a number"),
        ("x,,,,", "b = \"string(3)\"", "columns that the input lacks: b (the input has: a, n, x, d, t)"),
    ] {
        let data = format!("a,n,x,d,t\nabc,1,1,2026-01-01,2026-01-01 00:00:00\n{row}\n");
        let e = write(schema, &data, "sink.file", &format!("format = \"fixed\"\n[columns]\n{columns}")).await.unwrap_err();
        assert!(e.contains(why), "{row} {columns}: {e}");
    }
    let e = write("a = \"string\"", "a\nx\n", "sink.file", "format = \"fixed\"\ncopybook = \"x.cpy\"").await.unwrap_err();
    assert!(e.contains("'copybook' is no longer a setting") && e.contains("clearpipe format new"), "{e}");
    let j = Job::new().format("l", "01 R.\n 05 A PIC X.", "").csv("s", "a = \"string\"", "a\nx\n");
    let uri = j.path().join("x.dat").display().to_string().replace('\\', "/");
    let e = j.node("w", "sink.file", &format!("input = \"s\"\nuri = \"{uri}\"\nformat_file = \"formats/l.format.md\"")).error().await;
    assert!(e.contains("does not say which encoding"), "{e}");
    let e = write("a = \"string\"", "a\nx\n", "sink.file", "format = \"fixed\"\nblank_if_null = [\"q\"]\ncolumns = { a = \"string(1)\" }").await.unwrap_err();
    assert!(e.contains("no column 'q'"), "{e}");
}

#[tokio::test]
async fn columns_left_out_are_mentioned_and_nulls_can_be_blank() {
    let j = Job::new().csv("s", "a = \"string?\"\nb = \"int\"", "a,b\nx,1\n,2\n");
    let out = j.path().join("o.txt").display().to_string().replace('\\', "/");
    let j = j.node("w", "sink.file", &format!("input = \"s\"\nuri = \"{out}\"\nformat = \"fixed\"\nblank_if_null = \"all\"\ncolumns = {{ a = \"string(2)\" }}"));
    let s = j.run().await.unwrap();
    assert!(s.warnings.iter().any(|w| w.contains("not written: b")), "{:?}", s.warnings);
    assert_eq!(fs::read_to_string(&out).unwrap(), "x \n  \n");
}

#[tokio::test]
async fn one_file_node_stands_for_every_format() {
    let schema = "id = \"int\"\nname = \"string?\"";
    for (ext, format, columns) in [("csv", "", "schema"), ("parquet", "", ""), ("json", "", "columns"), ("xml", "", "columns"), ("txt", "format = \"csv\"\n", "schema")] {
        let mut j = Job::new().csv("s", schema, "id,name\n1,a\n2,\n");
        let f = j.path().join(format!("f.{ext}")).display().to_string().replace('\\', "/");
        j = j.node("w", "sink.file", &format!("input = \"s\"\nuri = \"{f}\"\n{format}"));
        j.run().await.unwrap();
        j.body.clear();
        let rows = if ext == "xml" { "rows = \"rows/row\"\n" } else { "" };
        let columns = if columns.is_empty() { String::new() } else { format!("[{columns}]\n{schema}") };
        let j = j.node("r", "source.file", &format!("uri = \"{f}\"\n{format}{rows}{columns}")).out("o", "r");
        j.run().await.unwrap();
        assert_eq!(j.read("o"), "id,name\n1,a\n2,\n", "{ext}");
    }
    for (ty, settings, why) in [
        ("sink.file", "uri = \"x.dat\"", "the file name does not tell the format"),
        ("sink.file", "uri = \"x.csv\"\nformat = \"word\"", "is not one of: csv, fixed"),
        ("sink.file", "uri = \"x.json\"\ndelimiter = \"|\"", "unknown setting 'delimiter'"),
        ("sink.fixed", "uri = \"x.dat\"", "type = \"sink.file\" with format = \"fixed\""),
        ("source.copybook", "uri = \"x.dat\"", "type = \"source.file\" with format = \"fixed\""),
        ("lookup.range", "eq_keys = [\"id\"]", "type = \"transform.lookup\""),
        ("sink.csv", "uri = \"x.csv\"", "type = \"sink.file\" with format = \"csv\""),
    ] {
        let e = Job::new().csv("s", schema, "").node("w", ty, &format!("input = \"s\"\n{settings}")).build().unwrap_err();
        assert!(format!("{e:#}").contains(why), "{settings}: {e:#}");
    }
}

#[tokio::test]
async fn csv_is_read_in_the_encoding_it_was_written_in() {
    // 許, 功 and 蓋 have bytes in Big5 that mean \, | and a quote elsewhere.
    let data = "id,name\n1,\"許功蓋,\"\"陳\"\"\"\n2,嘅咗\n3,\n";
    let schema = "id = \"int\"\nname = \"string?\"";
    for encoding in ["big5-hkscs", "gb18030", "utf-8", "utf-8-bom"] {
        let j = Job::new().csv("s", schema, data);
        let f = j.path().join("f.csv").display().to_string().replace('\\', "/");
        let how = format!("uri = \"{f}\"\nencoding = \"{encoding}\"\ndelimiter = \"|\"");
        let mut j = j.node("w", "sink.file", &format!("input = \"s\"\n{how}"));
        j.run().await.unwrap();
        for schema in ["", "[schema]\nid = \"int\"\nname = \"string?\""] {
            j.body.clear();
            j = j.node("r", "source.file", &format!("{how}\n{schema}")).out("o", "r");
            j.run().await.unwrap();
            assert_eq!(j.read("o"), data, "{encoding} {schema}");
        }
    }
    let read = async |bytes: &[u8], settings: &str| {
        let j = Job::new();
        let f = j.path().join("f.csv");
        fs::write(&f, bytes).unwrap();
        let j = j.node("r", "source.file", &format!("uri = \"{}\"\n{settings}", f.display().to_string().replace('\\', "/"))).out("o", "r").out("bad", "r.reject");
        j.run().await.map_err(|e| format!("{e:#}"))?;
        Ok::<_, String>((j.read("o"), j.read("bad")))
    };
    // Half a character spoils its own row only.
    let bytes = b"id,name\n1,\xb3\xaf\n2,\xb3\n3,\xa4\xa4\n";
    let strict = "[schema]\nid = \"int\"\nname = \"string\"\n[on_parse_error]\nroute_to = \"reject\"";
    let (good, bad) = read(bytes, &format!("encoding = \"big5\"\n{strict}")).await.unwrap();
    assert!(good.contains("1,陳,") && good.contains("3,中,") && !good.contains("\n2,"), "{good}");
    assert!(bad.contains("INVALID_TEXT: column 2 is not valid Big5 text"), "{bad}");
    let (_, bad) = read(bytes, strict).await.unwrap();
    assert!(bad.contains("set 'encoding'") && bad.contains("big5"), "{bad}");
    for (settings, why) in [
        ("encoding = \"big5\"", "not valid Big5"),
        ("encoding = \"cp937\"", "EBCDIC is for fixed-width"),
        ("encoding = \"big6\"", "unknown encoding"),
    ] {
        let e = read(bytes, settings).await.unwrap_err();
        assert!(e.contains(why), "{settings}: {e}");
    }
}

#[tokio::test]
async fn gzip_files_are_read_and_written_like_any_other() {
    let data: String = std::iter::once("id,name,amt\n".to_string())
        .chain((0..60_000).map(|i| format!("{i},name {},{}.25\n", i % 97, i * 7919 % 10007)))
        .collect();
    let schema = "id = \"int\"\nname = \"string\"\namt = \"decimal(9, 2)\"";
    let columns = "[columns]\nid = \"int(9)\"\nname = \"string(10)\"\namt = \"decimal(9, 2)\"";
    let tree = "[columns]\nid = \"int\"\nname = \"string\"\namt = \"decimal(9, 2)\"";
    let as_schema = format!("[schema]\n{schema}");
    for (name, write, read) in [
        ("f.csv", "", as_schema.as_str()),
        ("f.csv", "", ""),
        ("f.csv", "encoding = \"big5\"", "encoding = \"big5\""),
        ("f.dat", &format!("format = \"fixed\"\n{columns}"), &format!("format = \"fixed\"\n{columns}")),
        ("f.json", "", tree),
        ("f.jsonl", "format = \"json\"\nlayout = \"lines\"", &format!("format = \"json\"\n{tree}")),
        ("f.xml", "", &format!("rows = \"rows/row\"\n{tree}")),
    ] {
        let mut files = Vec::new();
        for (dir, end) in [("a", ""), ("b", ".gz"), ("c", ".gz")] {
            let j = Job::new().csv("s", schema, &data);
            let f = j.path().join(dir).join(format!("{name}{end}"));
            let uri = format!("uri = \"{}\"", f.display().to_string().replace('\\', "/"));
            let mut j = j.node("w", "sink.file", &format!("input = \"s\"\n{uri}\n{write}"));
            j.run().await.unwrap_or_else(|e| panic!("{name}{end}: {e:#}"));
            files.push(fs::read(&f).unwrap());
            j.body.clear();
            let j = j
                .node("r", "source.file", &format!("{uri}\n{read}"))
                .node("q", "transform.sql", "sql = \"SELECT id, name, CAST(amt AS DECIMAL(9, 2)) AS amt FROM r ORDER BY id\"\n[inputs]\nr = \"r\"")
                .out("o", "q");
            j.run().await.unwrap_or_else(|e| panic!("{name}{end}: {e:#}"));
            assert!(j.read("o") == data, "{name}{end}: {}", &j.read("o")[..200]);
        }
        let mut text = Vec::new();
        std::io::Read::read_to_end(&mut flate2::read::GzDecoder::new(&files[1][..]), &mut text).unwrap();
        assert!(text == files[0], "{name}: the .gz holds the same file");
        assert!(files[1] == files[2], "{name}: written twice, the same bytes");
    }
}

#[tokio::test]
async fn gzip_edge_cases() {
    // Without rows there is still a header; formats that are compressed already refuse .gz.
    let j = Job::new().csv("s", "a = \"string\"", "a\n");
    let f = j.path().join("e.csv.gz").display().to_string().replace('\\', "/");
    let mut j = j.node("w", "sink.file", &format!("input = \"s\"\nuri = \"{f}\""));
    j.run().await.unwrap();
    j.body.clear();
    let j = j.node("r", "source.file", &format!("uri = \"{f}\"\n[schema]\na = \"string\"")).out("o", "r");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "a\n");
    fs::write(&f, "a\nplain text\n").unwrap();
    let e = format!("{:#}", j.run().await.unwrap_err());
    assert!(e.contains("BAD_GZIP"), "{e}");
    let j = Job::new().csv("s", "a = \"string\"", "a\n").node("w", "sink.file", "input = \"s\"\nuri = \"x.parquet.gz\"");
    assert!(format!("{:#}", j.run().await.unwrap_err()).contains("compressed already"));
}

/// A pipeline whose project has these scripts.
#[cfg(unix)]
fn scripted(files: &[(&str, &str)]) -> Job {
    use std::os::unix::fs::PermissionsExt;
    let j = Job::new();
    fs::create_dir(j.path().join("scripts")).unwrap();
    for (name, text) in files {
        let p = j.path().join("scripts").join(name);
        fs::write(&p, format!("#!/bin/sh\n{text}\n")).unwrap();
        fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
    }
    j
}

#[cfg(unix)]
#[tokio::test]
async fn files_go_through_a_script() {
    // Swaps letters, which stands for encryption; it needs a parameter and a secret to work.
    let swap = "[ \"$1|$PARAM_BIZ_DATE|$FILES_TEST_PW\" = '20261223|20261223|hush' ] || exit 9\ntr 'a-m1-4n-z5-8' 'n-z5-8a-m1-4'";
    std::env::set_var("FILES_TEST_PW", "hush");
    let data: String =
        std::iter::once("id,name\n".to_string()).chain((0..200_000).map(|i| format!("{i},name {}\n", i % 97))).collect();
    let schema = "id = \"int\"\nname = \"string\"";
    let through = "command = [\"swap.sh\", \"${param.biz_date}\"]\nsecret = [\"FILES_TEST_PW\"]";
    for (name, format, columns) in [
        ("f.csv", "", format!("[schema]\n{schema}")),
        ("f.csv.gz", "", String::new()),
        ("f.enc", "format = \"json\"", format!("[columns]\n{schema}")),
        ("f.xml", "", format!("[columns]\n{schema}")),
        ("f.dat.gz", "format = \"fixed\"\nencoding = \"ascii\"", "[columns]\nid = \"int(9)\"\nname = \"string(10)\"".to_string()),
    ] {
        let mut j = scripted(&[("swap.sh", swap)]).csv("s", schema, &data);
        let f = j.path().join(name);
        let how = format!("uri = \"{}\"\n{format}\n{through}", f.display().to_string().replace('\\', "/"));
        let sink = if format.contains("fixed") { &columns } else { "" };
        j = j.node("w", "sink.file", &format!("input = \"s\"\n{how}\n{sink}"));
        j.run().await.unwrap_or_else(|e| panic!("{name}: {e:#}"));
        assert!(!String::from_utf8_lossy(&fs::read(&f).unwrap()).contains("name"), "{name} is encrypted");
        j.body.clear();
        let rows = if name == "f.xml" { "rows = \"rows/row\"\n" } else { "" };
        let sql = "sql = \"SELECT id, name FROM r ORDER BY id\"\n[inputs]\nr = \"r\"";
        let j = j.node("r", "source.file", &format!("{how}\n{rows}{columns}")).node("q", "transform.sql", sql).out("o", "q");
        j.run().await.unwrap_or_else(|e| panic!("{name}: {e:#}"));
        assert!(j.read("o") == data, "{name}");
    }
}

/// A script gets a parameter in the same form as an argument and as a variable. Only a date is
/// written differently, not a text that looks like one.
#[cfg(unix)]
#[tokio::test]
async fn a_script_gets_a_text_parameter_as_it_is() {
    let j = scripted(&[("see.sh", "[ \"$1|$PARAM_LABEL|$PARAM_BIZ_DATE\" = '2026-12-22|2026-12-22|20261223' ] || exit 9\ncat")]);
    let uri = j.path().join("o.csv").display().to_string().replace('\\', "/");
    let j = j.csv("s", "id = \"int\"", "id\n1\n").node(
        "o",
        "sink.file",
        &format!("input = \"s\"\nuri = \"{uri}\"\ncommand = [\"see.sh\", \"${{param.label}}\"]"),
    );
    let (ir, mut resolved) = j.build().unwrap();
    let mut label = resolved.params["biz_date"].clone();
    (label.value, label.param_type) = ("2026-12-22".into(), ir::FieldType::String);
    resolved.params.insert("label".into(), label);
    engine::run_pipeline_with_config(&ir, &resolved, &engine::EngineConfig::default()).await.unwrap();
    assert_eq!(j.read("o"), "id\n1\n");
}

#[cfg(unix)]
#[tokio::test]
async fn a_failing_script_publishes_nothing() {
    let data: String = std::iter::once("a\n".to_string()).chain((0..100_000).map(|i| format!("text {i}\n"))).collect();
    let scripts = [
        ("late.sh", "cat\necho 'wrong key' >&2\nexit 3"),
        ("early.sh", "echo 'no key' >&2\nexit 2"),
        ("lazy.sh", "head -c 10"),
    ];
    for (script, why) in [("late.sh", "wrong key"), ("early.sh", "no key"), ("lazy.sh", "before it had read all rows"), ("none.sh", "none.sh"), ("../x.sh", "traversal")] {
        let j = scripted(&scripts).csv("s", "a = \"string\"", &data);
        let command = format!("command = [\"{script}\"]");
        let out = j.path().join("w.csv");
        let j = j.node("w", "sink.file", &format!("input = \"s\"\nuri = \"{}\"\n{command}", out.display().to_string().replace('\\', "/")));
        let e = j.error().await;
        assert!(e.contains(why), "{script}: {e}");
        assert!(!out.exists(), "{script}");
        if script == "lazy.sh" {
            continue;
        }
        let from = j.path().join("s.in").display().to_string().replace('\\', "/");
        for schema in ["", "[schema]\na = \"string\""] {
            let mut j = scripted(&scripts);
            j = j.node("r", "source.file", &format!("format = \"csv\"\nuri = \"{from}\"\n{command}\n{schema}")).out("o", "r");
            let e = j.error().await;
            assert!(e.contains(why), "{script}: {e}");
            assert!(!j.path().join("o.csv").exists());
        }
    }
    for (settings, why) in [
        ("uri = \"x.csv\"\ncommand = \"a.sh -v\"", "must be a list"),
        ("uri = \"x.csv\"\ncommand = [\"${param.biz_date}\"]", "without parameters"),
        ("uri = \"x.csv\"\nsecret = [\"A\"]", "goes with 'command'"),
        ("uri = \"x.parquet\"\ncommand = [\"a.sh\"]", "not possible with parquet"),
    ] {
        let e = Job::new().node("r", "source.file", settings).build().unwrap_err();
        assert!(format!("{e:#}").contains(why), "{settings}: {e:#}");
    }
}

#[tokio::test]
async fn header_and_trailer_stand_around_the_rows() {
    let rows = "id,amt,name\n1,10.10,a\n2,-0.30,\"b|c\"\n3,,陳\n";
    let schema = "id = \"int\"\namt = \"decimal(9, 2)?\"\nname = \"string\"";
    let write = |rows: &str, settings: &str| {
        let j = Job::new().csv("s", schema, rows);
        let uri = j.path().join("w.txt").display().to_string().replace('\\', "/");
        j.node("w", "sink.file", &format!("input = \"s\"\nuri = \"{uri}\"\n{settings}"))
    };
    let bytes = |j: &Job| fs::read(j.path().join("w.txt")).unwrap();
    let frame = "header = \"H|${param.biz_date}|${param.biz_date:yyyy-MM-dd}\"\ntrailer = \"T|{count}|{sum(AMT)}|{sum(id):int(5)}\"";
    let j = write(rows, &format!("format = \"csv\"\ndelimiter = \"|\"\n{frame}"));
    assert_eq!(j.run().await.unwrap().sinks[0].rows, 3);
    assert_eq!(String::from_utf8(bytes(&j)).unwrap(), "H|20261223|2026-12-23\nid|amt|name\n1|10.10|a\n2|-0.30|\"b|c\"\n3||陳\nT|3|9.80|00006\n");
    // Each works alone, without rows, and in the encoding and with the line end of the file.
    let j = write("id,amt,name\n", "format = \"csv\"\nhas_header = false\ntrailer = \"總數{count} {sum(amt)}\"\nencoding = \"big5\"\nline_end = \"crlf\"");
    j.run().await.unwrap();
    assert_eq!(bytes(&j), b"\xC1\x60\xBC\xC60 0.00\r\n");
    let j = write(rows, "format = \"csv\"\nencoding = \"utf-8-bom\"\nheader = \"x\"");
    j.run().await.unwrap();
    assert!(bytes(&j).starts_with(b"\xEF\xBB\xBFx\nid,amt,name\n"));

    let fixed = "format = \"fixed\"\nheader = \"HDR${param.biz_date}\"\ntrailer = \"TRL{count:int(4)}{sum(amt):decimal(9, 2)}\"\nblank_if_null = \"all\"";
    let layout = "[columns]\nid = \"int(5)\"\namt = \"decimal(9, 2)\"\nname = \"string(6)\"";
    let j = write(rows, &format!("{fixed}\nencoding = \"big5\"\n{layout}"));
    j.run().await.unwrap();
    let text = bytes(&j);
    assert!(text.starts_with(b"HDR20261223\n00001000001010a     \n") && text.ends_with(b"\nTRL0003000000980\n"), "{}", text.escape_ascii());
    // Without line ends the lines take the length of a record, or they could not be told apart.
    let j = write("id,amt,name\n1,10.10,a\n", &format!("{fixed}\nencoding = \"cp037\"\n{layout}"));
    j.run().await.unwrap();
    let text = bytes(&j);
    assert!(text.len() == 60 && text.starts_with(b"\xC8\xC4\xD9\xF2") && text[40..].starts_with(b"\xE3\xD9\xD3\xF0\xF0\xF0\xF1"), "{}", text.escape_ascii());
    let long = fixed.replace("HDR", "a header longer than the record");
    let e = write(rows, &format!("{long}\nencoding = \"cp037\"\n{layout}")).error().await;
    assert!(e.contains("is shorter than"), "{e}");

    for (settings, why) in [
        ("format = \"csv\"\nheader = \"H{count}\"", "put them in 'trailer'"),
        ("format = \"csv\"\ntrailer = \"T{rows}\"", "write {count} or {sum(column)}"),
        ("format = \"csv\"\ntrailer = \"T{sum(total)}\"", "has no column 'total'; it has: amt, id, name"),
        ("format = \"csv\"\ntrailer = \"T{sum(name)}\"", "exact sum"),
        ("format = \"csv\"\ntrailer = \"T{sum(id):int(0)}\"", "in 'int(0)'"),
        ("format = \"csv\"\ntrailer = \"T{count:packed(5)}\"", "for fixed-width files"),
        ("format = \"csv\"\ntrailer = \"T{sum(amt):int(9)}\"", "header or trailer"),
        ("format = \"csv\"\nheader = \"${param.none}\"", "none"),
        ("format = \"json\"\nheader = \"H\"", "for CSV and fixed-width files, not for json"),
        ("format = \"parquet\"\ntrailer = \"T\"", "not for parquet"),
        ("format = \"csv\"\ncommit_protocol = \"direct\"\ndone = true", "not possible with commit_protocol"),
        ("format = \"csv\"\ndone = \"x.ok\"", "true or false"),
    ] {
        let j = write(rows, settings);
        let e = j.error().await;
        assert!(e.contains(why), "{settings}: {e}");
        assert!(!j.path().join("w.txt").exists(), "{settings}");
    }
    let e = write(rows, &format!("format = \"fixed\"\ntrailer = \"T{{count}}\"\n{layout}")).error().await;
    assert!(e.contains("say how wide"), "{e}");
}

#[tokio::test]
async fn a_done_file_comes_only_after_everything_is_published() {
    let j = Job::new().csv("s", "id = \"int\"", "id\n1\n");
    let dir = j.path().to_path_buf();
    let at = |n: &str| dir.join(n).display().to_string().replace('\\', "/");
    let (a, b) = (at("a.csv"), at("b.parquet"));
    let mut j = j
        .node("a", "sink.file", &format!("input = \"s\"\nuri = \"{a}\"\ndone = true"))
        .node("b", "sink.file", &format!("input = \"s\"\nuri = \"{b}\"\ndone = true"));
    j.run().await.unwrap();
    assert!([&a, &b].iter().all(|f| fs::read(format!("{f}.done")).unwrap().is_empty()));
    // Whoever waits must not see an old mark next to a new file, nor lose the mark of a file that stays.
    let body = j.body.clone();
    j.body += "~~~~toml test\nid = \"none\"\ntype = \"contract\"\nassert = \"s.COUNT() == 0\"\n~~~~\n";
    assert!(j.error().await.contains("RECONCILIATION_CONTRACT_FAILED"));
    assert!(Path::new(&format!("{a}.done")).exists());
    j.body = body;
    fs::remove_file(&b).unwrap();
    fs::remove_file(format!("{b}.done")).unwrap();
    // `b` cannot be published: something else has its place and the folder cannot be moved into itself.
    let blocked = at("a.csv/x.parquet");
    j.body = j.body.replace(&b, &blocked);
    fs::write(&a, "old").unwrap();
    j.error().await;
    assert_eq!(fs::read_to_string(&a).unwrap(), "old");
    assert!(Path::new(&format!("{a}.done")).exists());
    // The reading side waits for the same name.
    let r = Job { body: String::new(), dir: j.dir, head: None, sets: String::new() }.node("r", "source.file", &format!("uri = \"{a}\"\npreflight = {{ require_done_file = true }}\n[schema]\nold = \"string\"")).out("o", "r");
    r.run().await.unwrap();
}

/// 9999-12-31 stands for "no end yet" in many warehouses. It goes through the nodes and into every file.
#[tokio::test]
async fn the_last_day_of_9999_goes_through_a_pipeline() {
    let rows = "id,day,at\n1,9999-12-31,9999-12-31 23:59:59.123456\n2,2020-01-01,2020-01-01 00:00:00\n";
    let j = Job::new().csv("s", "id = \"int\"\nday = \"date\"\nat = \"timestamp\"", rows);
    let to = |name: &str| j.path().join(name).display().to_string().replace('\\', "/");
    let (parquet, excel, text, json) = (to("o.parquet"), to("o.xlsx"), to("text.csv"), to("o.json"));
    let again = format!("format = \"parquet\"\nuri = \"{parquet}\"\n[schema]\nid = \"int\"\nday = \"date\"\nat = \"timestamp\"\nopened = \"timestamp\"");
    let j = j
        .node("m", "transform.map", "input = \"s\"\n[outputs.main]\nwhen = \"day > now() AND at > now()\"\n[outputs.rest]\notherwise = true")
        .node("q", "transform.sql", "sql = \"SELECT id, day, at, CAST(day AS TIMESTAMP) AS opened, date_trunc('month', at) AS month FROM t WHERE day > now() AND at > day\"\n[inputs]\nt = \"s\"")
        .node("p", "sink.file", &format!("input = \"q\"\nformat = \"parquet\"\nuri = \"{parquet}\""))
        .node("days", "transform.sql", "sql = \"SELECT day, opened FROM t\"\n[inputs]\nt = \"q\"")
        .node("x", "sink.file", &format!("input = \"days\"\nformat = \"excel\"\nuri = \"{excel}\""))
        .node("n", "sink.file", &format!("input = \"q\"\nformat = \"json\"\nuri = \"{json}\""))
        .node("w", "sink.file", &format!("input = \"q\"\nuri = \"{text}\"\nformat = \"csv\"\ntimestamp_format = \"dd/MM/yyyy HH:mm:ss.SSSSSS\""))
        .out("o", "q");
    let j = Job { body: j.body.replace("[outputs.rest]\notherwise = true\n~~~~\n", "[outputs.rest]\notherwise = true\n~~~~\n\n#### Mapping: `m.main`\n\n| target | type | expr | note |\n| :--- | :--- | :--- | :--- |\n| `id` | `int` | `id` | |\n| `ends` | `timestamp` | `day` | |\n\n#### Mapping: `m.rest`\n\n| target | type | expr | note |\n| :--- | :--- | :--- | :--- |\n| `id` | `int` | `id` | |\n"), ..j }
        .out("mapped", "m.main")
        .out("left", "m.rest");
    j.run().await.unwrap();
    assert_eq!(j.read("mapped"), "id,ends\n1,9999-12-31T00:00:00\n");
    assert_eq!(j.read("left"), "id\n2\n");
    assert_eq!(j.read("o"), "id,day,at,opened,month\n1,9999-12-31,9999-12-31T23:59:59.123456,9999-12-31T00:00:00,9999-12-01T00:00:00\n");
    assert!(j.read("text").ends_with("\n1,9999-12-31,31/12/9999 23:59:59.123456,31/12/9999 00:00:00.000000,01/12/9999 00:00:00.000000\n"), "{}", j.read("text"));
    assert!(fs::read_to_string(j.path().join("o.json")).unwrap().contains("9999-12-31T23:59:59.123456"));
    let back = Job::new().node("s", "source.file", &again).out("o", "s");
    back.run().await.unwrap();
    assert_eq!(back.read("o").lines().nth(1), Some("1,9999-12-31,9999-12-31T23:59:59.123456,9999-12-31T00:00:00"));
}

/// A timestamp column wants the time too; a day alone is a bad row and not midnight.
#[tokio::test]
async fn a_day_is_not_a_timestamp() {
    for day in ["9999-12-31", "2020-01-01"] {
        let e = Job::new().csv("s", "t = \"timestamp\"", &format!("t\n{day}\n")).out("o", "s").error().await;
        assert!(e.contains("INVALID_TIMESTAMP:t"), "{e}");
    }
}

#[tokio::test]
async fn text_can_be_kept_as_it_is_written() {
    let read = |more: &str| {
        let j = Job::new();
        fs::write(j.path().join("a.csv"), "id,t,n\n1, a , 5 \n2,NULL,NULL\n3,null,\n4,,\n5,\"\",6\n6,\"  \",7\n").unwrap();
        let uri = j.path().join("a.csv").display().to_string().replace('\\', "/");
        j.node("s", "source.file", &format!("format = \"csv\"\nuri = \"{uri}\"\n{more}\n[schema]\nid = \"int\"\nt = \"string?\"\nn = \"int?\""))
            .node("q", "transform.sql", "sql = \"SELECT id, concat('[', t, ']') AS a, t IS NULL AS b, n FROM x ORDER BY id\"\n[inputs]\nx = \"s\"")
            .out("o", "q")
    };
    let j = read("");
    j.run().await.unwrap();
    let usual = j.read("o");
    assert_eq!(usual, "id,a,b,n\n1,[a],false,5\n2,[],true,\n3,[],true,\n4,[],true,\n5,[],true,6\n6,[],true,7\n");
    let j = read("keep_text = true");
    j.run().await.unwrap();
    let kept = j.read("o");
    assert_eq!(kept, "id,a,b,n\n1,[ a ],false,5\n2,[NULL],false,\n3,[null],false,\n4,[],true,\n5,[],true,6\n6,[  ],false,7\n");
}

/// A double comes back from every kind of file as the same number.
#[tokio::test]
async fn doubles_go_through_every_kind_of_file() {
    let rows = "id,rate\n1,0.1\n2,-1.5e-10\n3,\n4,0.30000000000000004\n5,1e300\n";
    let j = Job::new().csv("s", "id = \"int\"\nrate = \"double?\"", rows);
    let to = |name: &str| j.path().join(name).display().to_string().replace('\\', "/");
    let files = [to("o.parquet"), to("o.json"), to("o.xml"), to("o.xlsx")];
    let (mut j, mut back) = (j.out("csv", "s"), Job::new());
    for (i, f) in files.iter().enumerate() {
        j = j.node(&format!("w{i}"), "sink.file", &format!("input = \"s\"\nuri = \"{f}\""));
        let columns = if f.ends_with("parquet") { "schema" } else { "columns" };
        let more = if f.ends_with("xml") { "rows = \"rows/row\"\n" } else { "" };
        back = back.node(&format!("r{i}"), "source.file", &format!("uri = \"{f}\"\n{more}[{columns}]\nid = \"int\"\nrate = \"double?\"")).out(&format!("o{i}"), &format!("r{i}"));
    }
    j.run().await.unwrap();
    let want = "id,rate\n1,0.1\n2,-1.5e-10\n3,\n4,0.30000000000000004\n5,1e300\n";
    assert_eq!(j.read("csv"), want);
    back.run().await.unwrap();
    for (i, f) in files.iter().enumerate() {
        assert_eq!(back.read(&format!("o{i}")), want, "{f}");
    }
    // A Parquet file of doubles is no file of amounts, and one of whole numbers may be read as doubles only if they are short.
    let read = |column: &str| Job::new().node("s", "source.file", &format!("uri = \"{}\"\n[schema]\n{column}", files[0])).out("o", "s");
    let e = read("rate = \"decimal(18, 2)?\"").error().await;
    assert!(e.contains("column 'rate' is double") && e.contains("write double for a rate"), "{e}");
    let e = read("id = \"double\"").error().await;
    assert!(e.contains("column 'id' is int, not double"), "{e}");
}
