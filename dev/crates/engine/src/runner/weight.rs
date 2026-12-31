//! How much a pipeline has to read and to keep, seen from outside: before its first run nobody
//! knows how much memory it takes.

use super::*;

/// What can be told without reading any data.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Weight {
    /// The files it reads, unpacked, in bytes.
    pub sources: u64,
    /// The largest source.
    pub largest: u64,
    /// The size of a source cannot be seen, because it is in a database or on a server.
    pub unknown: bool,
    /// A step has to keep its rows, such as a sort. The others let them pass.
    pub keeps: bool,
}

pub fn weight(ir: &PipelineIR, resolved: &ResolvedParams) -> Weight {
    let mut out = Weight::default();
    for s in ir.stages.values() {
        out.keeps |= keeps(&s.kind);
        let (uri, ext) = match &s.kind {
            StageKind::SourceDb { .. } => {
                out.unknown = true;
                continue;
            }
            StageKind::SourceCsv { uri, .. } => (uri, "csv"),
            StageKind::SourceParquet { uri, .. } => (uri, "parquet"),
            StageKind::SourceFixed { uri, .. } => (uri, "dat"),
            StageKind::SourceFormat { uri, .. } => (uri, if s.kind.file_format() == Some("fixed") { "dat" } else { "csv" }),
            StageKind::SourceTree { uri, xml, .. } => (uri, if *xml { "xml" } else { "json" }),
            StageKind::SourceExcel { uri, .. } => (uri, "xlsx"),
            _ => continue,
        };
        let files = match (s.remote.is_none(), expand_uri_template(uri, resolved)) {
            (true, Ok(path)) => match &s.dataset {
                Some(d) => dataset::files_of(d, &path).ok(),
                None => files(Path::new(&path), ext),
            },
            _ => None,
        };
        let Some(files) = files else {
            out.unknown = true;
            continue;
        };
        let size = files.iter().map(|f| unpacked(f)).sum();
        out.sources += size;
        out.largest = out.largest.max(size);
    }
    out
}

fn files(path: &Path, ext: &str) -> Option<Vec<PathBuf>> {
    if path.is_file() {
        return Some(vec![path.to_path_buf()]);
    }
    let (dir, pattern) = match path.is_dir() {
        true => (path, format!("*.{ext}")),
        false => (path.parent()?, path.file_name()?.to_str().filter(|n| n.contains('*'))?.to_string()),
    };
    let wanted = connectors::remote::name_filter(&pattern).ok()?;
    let all = fs::read_dir(if dir.as_os_str().is_empty() { Path::new(".") } else { dir }).ok()?;
    let found: Vec<PathBuf> = all.flatten().filter(|e| e.file_name().to_str().is_some_and(&wanted)).map(|e| e.path()).collect();
    (!found.is_empty()).then_some(found)
}

/// About as much as its rows are without compression.
fn unpacked(file: &Path) -> u64 {
    let times = match file.extension().and_then(|x| x.to_str()).unwrap_or_default().to_ascii_lowercase().as_str() {
        "gz" | "zst" | "bz2" | "xz" | "zip" => 6,
        "xlsx" | "xlsm" => 6,
        "parquet" => 4,
        _ => 1,
    };
    fs::metadata(file).map_or(0, |m| m.len()) * times
}

fn keeps(kind: &StageKind) -> bool {
    match kind {
        StageKind::TransformChangeCapture { .. }
        | StageKind::TransformPivot { .. }
        | StageKind::TransformAggregate { .. }
        | StageKind::TransformDedup { .. }
        | StageKind::TransformScd2 { .. }
        | StageKind::TransformWaterfall { .. } => true,
        StageKind::TransformSurrogateKey { key_map, .. } => key_map.is_some(),
        StageKind::TransformUnion { distinct, .. } => *distinct,
        StageKind::TransformSql { compiled_sql, .. } => {
            let sql = compiled_sql.to_ascii_lowercase();
            [" by ", " by\n", "distinct", " over", "join"].iter().any(|w| sql.contains(w))
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_files_count_for_more_and_a_pattern_finds_all_of_them() {
        let t = tempfile::tempdir().unwrap();
        for (name, n) in [("a.csv", 10), ("b.csv", 20), ("b.csv.gz", 30), ("_c.csv", 40), ("d.txt", 50)] {
            fs::write(t.path().join(name), vec![0u8; n]).unwrap();
        }
        let size = |p: &str| files(&t.path().join(p), "csv").map(|f| f.iter().map(|f| unpacked(f)).sum::<u64>());
        assert_eq!([size(""), size("b.*"), size("b.csv"), size("none.csv"), size("x*.csv")], [Some(30), Some(200), Some(20), None, None]);
    }
}
