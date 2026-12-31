//! `clearpipe dictionary` and the record that each run leaves for it.
use std::fs;
use std::path::Path;
use std::process::Command;

const LOAD: &str = r#"
~~~~toml pipeline
id = "load"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

~~~~toml node
id = "src"
type = "source.file"
uri = "data/cust.csv"

[schema]
cust = "string! pii"  # 客戶編號
region = "string"
balance = "decimal(18, 2)"
~~~~

~~~~toml node
id = "ren"
type = "transform.sql"
inputs = { src = "src" }
sql = "SELECT cust AS customer, region, balance FROM src"
~~~~

~~~~toml node
id = "out"
type = "sink.file"
format = "parquet"
input = "ren"
uri = "out/cust_${param.biz_date}.parquet"
~~~~
"#;

const TOTAL: &str = r#"
~~~~toml pipeline
id = "total"
version = "1.0.0"

[params]
file = { type = "string", default = "cust_20261226.parquet" }
~~~~

~~~~toml node
id = "cust"
type = "source.file"
format = "parquet"
uri = "out/${param.file}"
~~~~

~~~~toml node
id = "tot"
type = "transform.sql"
inputs = { cust = "cust" }
sql = "SELECT customer AS customer_name, SUM(balance) AS total FROM cust GROUP BY customer ORDER BY customer"
~~~~

~~~~toml node
id = "out"
type = "sink.file"
input = "tot"
uri = "out/total.csv"
~~~~
"#;

fn clearpipe(root: &Path, args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_clearpipe")).arg("--project").arg(root).args(args).output().unwrap();
    let text = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    assert!(out.status.success(), "{args:?}: {text}");
    text
}

#[test]
fn columns_are_followed_and_a_run_connects_paths_that_are_written_differently() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::create_dir_all(root.join("pipelines")).unwrap();
    fs::create_dir_all(root.join("data")).unwrap();
    fs::write(root.join("clearpipe.toml"), "").unwrap();
    fs::write(root.join("pipelines/load.pipe.md"), LOAD).unwrap();
    fs::write(root.join("pipelines/total.pipe.md"), TOTAL).unwrap();
    fs::write(root.join("data/cust.csv"), "cust,region,balance\nA1,HK,10.50\nA1,HK,1.00\nB2,KLN,3.00\n").unwrap();

    clearpipe(root, &["dictionary"]);
    let before = fs::read_to_string(root.join("data_dictionary.md")).unwrap();
    assert!(before.contains("| customer | string | 客戶編號 | data/cust.csv: cust |  | yes |"), "{before}");
    // Nothing in the pipelines says that these two are the same file.
    assert!(before.contains("| customer_name |  |  | out/${param.file}: customer |  |  |"), "{before}");

    clearpipe(root, &["run", "pipelines/load.pipe.md", "--param", "biz_date=2026-12-26"]);
    clearpipe(root, &["run", "pipelines/total.pipe.md"]);
    clearpipe(root, &["dictionary", "--out", "docs"]);
    let after = fs::read_to_string(root.join("docs/data_dictionary.md")).unwrap();
    assert!(after.contains("| customer_name | string | 客戶編號 | data/cust.csv: cust |  | yes |"), "{after}");
    assert!(after.contains("| total | decimal(28, 2) |  | data/cust.csv: balance | SUM(balance) |  |"), "{after}");
    assert!(!after.contains("### out/${param.file}"), "it is no source of its own: {after}");
    assert_eq!(&fs::read(root.join("docs/data_dictionary.xlsx")).unwrap()[..2], b"PK");

    // The record itself.
    let folder = root.join("state/dev/runs/load");
    let record = fs::read_dir(&folder).unwrap().next().unwrap().unwrap().path();
    let text = fs::read_to_string(record).unwrap();
    for part in ["data/cust.csv", "out/cust_20261226.parquet", "\"rows\": 3", "\"customer\"", "decimal(18, 2)"] {
        assert!(text.contains(part), "no {part} in {text}");
    }
    assert!(!text.contains("A1"), "no data in it");

    // Again gives the same text.
    clearpipe(root, &["dictionary", "--out", "docs"]);
    assert_eq!(after, fs::read_to_string(root.join("docs/data_dictionary.md")).unwrap());
}
