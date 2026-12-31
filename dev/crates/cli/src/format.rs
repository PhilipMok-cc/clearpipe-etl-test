//! `clearpipe format`: draft, look at and try the format files of incoming files.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use clap::Subcommand;
use devx::format_draft::{from_csv, from_layout_text, new_version, plain_name, Draft};
use engine::{try_format, Trial, TrialOptions};
use ir::fixed::FixedKind;
use ir::format::{ColumnSource, Fit, FormatBody, FormatFiles, FormatFolder, PartValue};
use ir::pieces::Parts;
use ir::ProjectDefaults;

use crate::from_root;

const ENDING: &str = ".format.md";

#[derive(Subcommand)]
pub enum FormatCommand {
    /// Draft a format file from a copybook, a DataStage schema file or a CSV sample; when the format file exists, draft a new version
    New {
        /// A copybook, schema file, CSV sample, or a folder of copybooks
        #[arg(value_name = "FILE OR FOLDER")]
        from: PathBuf,
        /// Name of the format file; the name of the file when left out
        #[arg(long, value_name = "NAME")]
        name: Option<String>,
        /// The first day whose files use the new version, e.g. 20270401; not needed when the name of the CSV sample has a date
        #[arg(long, value_name = "YYYYMMDD")]
        since: Option<String>,
        /// Folder for the format file
        #[arg(long, default_value = "formats", value_name = "FOLDER")]
        formats: PathBuf,
    },
    /// List the position, length and type of each column, to check line by line against the document of the sender
    Show {
        /// Name or path of the format file
        #[arg(value_name = "FORMAT")]
        format: PathBuf,
        /// Folder for the format file
        #[arg(long, default_value = "formats", value_name = "FOLDER")]
        formats: PathBuf,
    },
    /// Read a whole file with the format file and show the first rows before and after cleaning, the range of each column and the bad rows; writes nothing
    Try {
        /// The data file to try
        #[arg(value_name = "DATA FILE")]
        file: PathBuf,
        /// Name or path of the format file; found by the file name when left out
        #[arg(long, value_name = "FORMAT")]
        format: Option<PathBuf>,
        /// Folder for the format file
        #[arg(long, default_value = "formats", value_name = "FOLDER")]
        formats: PathBuf,
        /// The day of the file, when its name has no date
        #[arg(long, value_name = "YYYY-MM-DD")]
        date: Option<String>,
        /// Show this many rows
        #[arg(long, default_value_t = 3, value_name = "ROWS")]
        rows: usize,
        /// Show at most this many bad rows
        #[arg(long, default_value_t = 20, value_name = "ROWS")]
        bad: usize,
    },
}

pub async fn run(cmd: FormatCommand, cwd: &Path, root: &Path, defaults: &ProjectDefaults) -> Result<()> {
    let at = |p: PathBuf| from_root(cwd, root, p);
    match cmd {
        FormatCommand::New { from, name, since, formats } => {
            let how = New { formats, since: since.map(|s| version_date(&s)).transpose()? };
            let from = at(from);
            if !from.is_dir() {
                return how.draft(&from, name, defaults);
            }
            if name.is_some() || how.since.is_some() {
                bail!("--name and --since are for one file, not for a folder");
            }
            let mut files: Vec<PathBuf> = fs::read_dir(&from)?.flatten().map(|e| e.path()).filter(|p| p.is_file()).collect();
            files.sort();
            let mut failed = Vec::new();
            for f in &files {
                if let Err(e) = how.draft(f, None, defaults) {
                    println!("Cannot convert {}: {e:#}\n", f.display());
                    failed.push(f);
                }
            }
            println!("{} files, {} done, {} could not be converted", files.len(), files.len() - failed.len(), failed.len());
            if !failed.is_empty() {
                std::process::exit(1);
            }
            Ok(())
        }
        FormatCommand::Show { format, formats } => show(&format_path(&format, &formats, at)?, defaults),
        FormatCommand::Try { file, format, formats, date, rows, bad } => {
            let file = at(file);
            let format = match format {
                Some(f) => format_path(&f, &formats, at)?,
                None => find(&file, &formats, defaults)?,
            };
            let trial = try_format(root, defaults, &file, &format, &TrialOptions { samples: rows, bad_rows: bad, day: date }).await?;
            println!("{} uses {format}\n", file.display());
            print_trial(&trial);
            if trial.bad > 0 || trial.problem.is_some() {
                std::process::exit(1);
            }
            Ok(())
        }
    }
}

fn version_date(text: &str) -> Result<String> {
    let plain = text.replace('-', "");
    chrono::NaiveDate::parse_from_str(&plain, "%Y%m%d")
        .ok()
        .filter(|_| plain.len() == 8)
        .with_context(|| format!("'{text}' is not a date; write it as YYYYMMDD, such as 20270401"))?;
    Ok(plain)
}

/// `cust`, or the path of a format file, as a path from the project's directory without a version.
fn format_path(typed: &Path, formats: &Path, at: impl Fn(PathBuf) -> PathBuf) -> Result<String> {
    let path = if typed.components().count() > 1 || at(typed.to_path_buf()).is_file() {
        at(typed.to_path_buf()).to_string_lossy().into_owned()
    } else {
        formats.join(typed).to_string_lossy().into_owned()
    };
    let stem = path.strip_suffix(ENDING).unwrap_or(&path);
    let stem = match stem.rsplit_once('.') {
        Some((s, v)) if v.len() == 8 && v.bytes().all(|b| b.is_ascii_digit()) => s,
        _ => stem,
    };
    Ok(format!("{stem}{ENDING}"))
}

fn file_name(p: &Path) -> String {
    p.file_name().unwrap_or_default().to_string_lossy().into_owned()
}

fn find(file: &Path, formats: &Path, defaults: &ProjectDefaults) -> Result<String> {
    let all = FormatFolder::load(&formats.to_string_lossy(), defaults)?;
    let name = file_name(file);
    match all.find(&name) {
        Fit::One(n) => Ok(all.formats[n].path.clone()),
        Fit::Several(n) => bail!("'{name}' fits several format files: {}; say which one with --format", n.join(", ")),
        Fit::None => bail!("no format file in '{}' has a 'name' that fits '{name}'; say which one with --format, or draft one with `clearpipe format new`", formats.display()),
    }
}

struct New {
    formats: PathBuf,
    since: Option<String>,
}

impl New {
    fn draft(&self, from: &Path, name: Option<String>, defaults: &ProjectDefaults) -> Result<()> {
        let file = file_name(from);
        let ending = file.strip_suffix(".gz").unwrap_or(&file).rsplit_once('.').map_or("", |(_, e)| e).to_ascii_lowercase();
        if ["xlsx", "xls", "json", "xml", "parquet"].contains(&ending.as_str()) {
            bail!("format files are for CSV and fixed-width files; '{file}' is read with source.file and [columns] or [schema]");
        }
        let layout = match ending.as_str() {
            "csv" | "tsv" | "txt" | "dat" => None,
            _ => Some(fs::read(from).with_context(|| format!("cannot read '{}'", from.display()))?).map(|b| String::from_utf8_lossy(&b).into_owned()),
        };
        let folder = self.formats.to_string_lossy().into_owned();
        // A sample that an existing format takes is a new version of it.
        let mut taken = None;
        if layout.is_none() && name.is_none() && self.formats.is_dir() {
            match FormatFolder::load(&folder, defaults)?.find(&file) {
                Fit::One(n) => taken = Some(n.to_string()),
                Fit::Several(n) => bail!("'{file}' fits several format files: {}; say which one with --name", n.join(", ")),
                Fit::None => {}
            }
        }
        let title = name.or(taken).unwrap_or_else(|| {
            let stem = file.split('.').next().unwrap_or(&file);
            let date = regex::Regex::new(r"\d{8}|\d{4}-\d{2}-\d{2}").expect("valid regex");
            plain_name(&if layout.is_none() { date.replace_all(stem, "").into_owned() } else { stem.to_string() })
        });
        if title.is_empty() || title.contains(['/', '\\', '.']) {
            bail!("give the format file a name with --name");
        }
        let draft = match &layout {
            Some(text) => from_layout_text(text, &file, &title)?,
            None => from_csv(from, &title)?,
        };
        let path = format!("{folder}/{title}{ENDING}");
        let known = fs::read_dir(&self.formats).into_iter().flatten().flatten().any(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            n.strip_prefix(&title).and_then(|n| n.strip_suffix(ENDING)).is_some_and(|v| v.is_empty() || v.starts_with('.') && v[1..].bytes().all(|b| b.is_ascii_digit()))
        });
        if known {
            return self.next_version(&path, &file, &title, &draft, defaults);
        }
        fs::create_dir_all(&self.formats)?;
        write_new(Path::new(&path), &draft.render())?;
        println!("Drafted {path}");
        remarks(&draft.remarks);
        println!("Next: clearpipe format show {title}, then try a real file with clearpipe format try <DATA FILE> --format {title}\n");
        // A draft that cannot be read is a mistake here, not of the person.
        FormatFiles::load(&path, defaults, &path).map(|_| ()).or_else(|e| if draft.records.iter().any(|r| r.when == "?") { Ok(()) } else { Err(e.into()) })
    }

    fn next_version(&self, path: &str, file: &str, title: &str, draft: &Draft, defaults: &ProjectDefaults) -> Result<()> {
        let formats = FormatFiles::load(path, defaults, path)?;
        let day = |f: &ir::format::FormatFile| {
            let parts = f.name.as_ref()?.read(file)?;
            parts.into_iter().find_map(|(n, v)| match v {
                PartValue::Date(d) if n == "biz_date" => Some(d.format("%Y%m%d").to_string()),
                _ => None,
            })
        };
        let since = self.since.clone().or_else(|| formats.versions.iter().rev().find_map(day));
        // The version in use at that time is the one to start from.
        let base = formats
            .versions
            .iter()
            .rev()
            .find(|v| match (&since, v.from) {
                (Some(s), Some(f)) => f.format("%Y%m%d").to_string() <= *s,
                _ => true,
            })
            .unwrap_or_else(|| formats.newest());
        let old = fs::read_to_string(defaults.root.join(&base.path))?;
        let Some(new) = new_version(&old, draft)? else {
            println!("{file} has the same columns as {}, so no new version is needed\n", base.path);
            return Ok(());
        };
        println!("Differences between {file} and {}:", base.path);
        for c in &new.changes {
            println!("  {c}");
        }
        let Some(since) = since else {
            bail!("say from which day the files are in the new format: --since YYYYMMDD");
        };
        let to = format!("{}/{title}.{since}{ENDING}", self.formats.display());
        write_new(Path::new(&to), &new.text)?;
        println!("Drafted {to} for files from {since}; types, cleaning, checks and notes are kept by column name");
        remarks(&new.remarks);
        println!();
        Ok(())
    }
}

fn write_new(path: &Path, text: &str) -> Result<()> {
    use std::io::Write;
    let mut f = fs::OpenOptions::new().write(true).create_new(true).open(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::AlreadyExists => anyhow::anyhow!("'{}' exists already; it is not overwritten", path.display()),
        _ => anyhow::Error::from(e).context(format!("cannot write '{}'", path.display())),
    })?;
    Ok(f.write_all(text.as_bytes())?)
}

fn remarks(all: &[String]) {
    if !all.is_empty() {
        println!("Please check:");
    }
    for r in all {
        println!("  - {r}");
    }
}

/// Columns side by side; Chinese characters take the room of two.
fn print_table(rows: &[Vec<String>]) {
    let wide = |s: &str| s.chars().map(|c| if (c as u32) < 0x1100 { 1 } else { 2 }).sum::<usize>();
    let widths: Vec<usize> = (0..rows[0].len()).map(|i| rows.iter().map(|r| wide(&r[i])).max().unwrap_or(0)).collect();
    for r in rows {
        let line: String = r.iter().zip(&widths).map(|(c, w)| format!("{c}{}  ", " ".repeat(w - wide(c)))).collect();
        println!("  {}", line.trim_end());
    }
}

fn row<const N: usize>(cells: [&str; N]) -> Vec<String> {
    cells.map(String::from).to_vec()
}

fn show(path: &str, defaults: &ProjectDefaults) -> Result<()> {
    let all = FormatFiles::load(path, defaults, path)?;
    for v in &all.versions {
        let from = v.from.map_or(String::new(), |d| format!(" (files from {d})"));
        println!("{}{from}", v.path);
        if let Some(n) = &v.name {
            println!("  File name: {}", n.text);
        }
        if let Some(p) = &v.parts {
            let when = match p {
                Parts::Count(n) => format!("when all {n} files are there"),
                Parts::Named(all) => format!("when {} are all there", all.join(", ")),
                Parts::InName(of) => format!("when every {{{of}}} in the file names is there"),
                Parts::Done => format!("when {} arrives last", v.name.as_ref().and_then(|n| n.marker_text()).unwrap_or_default()),
            };
            println!("  Several files make one: loaded {when}");
        }
        for r in &v.records {
            if !r.name.is_empty() {
                println!("\n  {}: kind {}", r.name, r.when.join(", "));
            }
            let kind = |c: &ir::format::FormatColumn| match &c.output {
                None => "not loaded".to_string(),
                Some(o) => format!("{}{}", o.spec.field_type.to_sql_type(), if o.spec.nullable { "" } else { " NOT NULL" }),
            };
            let mut rows = Vec::new();
            if let (Some(l), FormatBody::Fixed { .. }) = (&r.layout, &v.body) {
                rows.push(row(["Column", "From", "To", "bytes", "In the file", "Type"]));
                let mut end = 0;
                for f in &l.columns {
                    if f.offset > end {
                        rows.push(row(["(not used)", &(end + 1).to_string(), &f.offset.to_string(), &(f.offset - end).to_string(), "", ""]));
                    }
                    let own = r.columns.iter().find(|c| c.name == f.name && matches!(c.source, ColumnSource::File(_)));
                    rows.push(vec![
                        f.name.clone(),
                        (f.offset + 1).to_string(),
                        (f.offset + f.len).to_string(),
                        f.len.to_string(),
                        f.layout_text(f.offset).unwrap_or_default(),
                        own.map_or(String::new(), kind),
                    ]);
                    if let FixedKind::List { item, .. } = &f.kind {
                        let mut next = 0;
                        for i in &item.columns {
                            let at = f.offset + i.offset;
                            let layout = i.layout_text(next).unwrap_or_default();
                            next = i.offset + i.len;
                            rows.push(row([&format!("{}.{}", f.name, i.name), &(at + 1).to_string(), &(at + i.len).to_string(), &i.len.to_string(), &layout, ""]));
                        }
                    }
                    end = end.max(f.offset + f.len);
                }
                if l.record_len > end {
                    rows.push(row(["(not used)", &(end + 1).to_string(), &l.record_len.to_string(), &(l.record_len - end).to_string(), "", ""]));
                }
                rows.extend(r.columns.iter().filter(|c| matches!(c.source, ColumnSource::Added(_))).map(|c| {
                    let ColumnSource::Added(sql) = &c.source else { unreachable!("filtered") };
                    vec![c.name.clone(), String::new(), String::new(), String::new(), format!("= {sql}"), kind(c)]
                }));
                print_table(&rows);
                match l.has_lists() {
                    false => println!("  {} bytes in each record", l.record_len),
                    true => {
                        let lists: usize = l.columns.iter().filter(|c| matches!(c.kind, FixedKind::List { .. })).map(|c| c.len).sum();
                        println!("  {} to {} bytes in each record, by the number of items; the positions above are for the most items, and only the first item is listed", l.record_len - lists, l.record_len);
                    }
                }
            } else if !r.columns.is_empty() {
                rows.push(row(["Column", "Comes from", "Type"]));
                rows.extend(r.columns.iter().map(|c| {
                    let from = match &c.source {
                        ColumnSource::File(h) => h.clone(),
                        ColumnSource::Added(sql) => format!("= {sql}"),
                    };
                    vec![c.name.clone(), from, kind(c)]
                }));
                print_table(&rows);
            }
        }
        println!();
    }
    Ok(())
}

fn print_trial(t: &Trial) {
    for (i, s) in t.samples.iter().enumerate() {
        let n = t.samples[..=i].iter().filter(|o| o.record == s.record).count();
        println!("{}Row {n}", if s.record.is_empty() { String::new() } else { format!("{} ", s.record) });
        let mut rows = vec![row(["Column", "In the file", "Cleaned"])];
        let after = s.after.as_ref().ok();
        let mut shown = Vec::new();
        for (name, v) in &s.before {
            let done = after.and_then(|a| a.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)));
            shown.extend(done.map(|(n, _)| n.clone()));
            rows.push(vec![name.clone(), v.clone(), done.map_or(String::new(), |(_, v)| v.clone())]);
        }
        rows.extend(after.into_iter().flatten().filter(|(n, _)| !shown.contains(n)).map(|(n, v)| vec![n.clone(), String::new(), v.clone()]));
        print_table(&rows);
        if let Err(why) = &s.after {
            println!("  Bad row: {why}");
        }
        println!();
    }
    for o in &t.outputs {
        println!("{}{} rows can be loaded", if o.record.is_empty() { String::new() } else { format!("{}:", o.record) }, o.rows);
        let mut rows = vec![row(["Column", "Smallest", "Largest", "Empty"])];
        let share = |n: u64| if n == 0 { "0".to_string() } else { format!("{n} ({:.1}%)", n as f64 * 100.0 / o.rows.max(1) as f64) };
        rows.extend(o.columns.iter().map(|c| vec![c.name.clone(), c.least.clone(), c.most.clone(), share(c.empty)]));
        print_table(&rows);
        println!();
    }
    if t.bad > 0 {
        println!("Bad rows: {} of {} rows read; without a reject connection the whole file is not loaded", t.bad, t.rows);
        for (why, n) in t.reasons.iter().take(20) {
            println!("  {n} rows: {why}");
        }
        println!("  First {}: {}", t.bad_rows.len(), t.bad_rows.iter().map(|(n, _)| format!("row {n}")).collect::<Vec<_>>().join(", "));
    }
    for w in &t.warnings {
        println!("Note: {w}");
    }
    match &t.problem {
        Some(p) => println!("Cannot load: {p}"),
        None if t.bad == 0 => println!("No bad rows, {} rows in all", t.rows),
        None => {}
    }
}
