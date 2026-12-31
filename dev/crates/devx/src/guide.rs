//! The guide for AI assistants and the reference pages, inside the program: a machine without the
//! internet has them, and they always belong to this version.

use anyhow::{bail, Result};

macro_rules! pages {
    ($($name:literal => $file:literal),* $(,)?) => { &[$(($name, include_str!(concat!("../../../../docs/", $file)))),*] };
}

/// What a new project gets as AGENTS.md: the rules, and which page to read for which task.
pub const PROJECT: &str = include_str!("../../../../docs/ai/project.md");

/// Name and text. The short pages come first; those in capitals have every option.
const PAGES: &[(&str, &str)] = pages! {
    "flow" => "ai/flow.md",
    "nodes" => "ai/nodes.md",
    "nodes-more" => "ai/nodes-more.md",
    "nodes-db" => "ai/nodes-db.md",
    "nodes-remote" => "ai/nodes-remote.md",
    "windows" => "ai/windows.md",
    "waterfall" => "ai/waterfall.md",
    "formats" => "ai/formats.md",
    "rules" => "ai/rules.md",
    "datasets" => "ai/datasets.md",
    "subflow" => "ai/subflow.md",
    "tests" => "ai/tests.md",
    "compare" => "ai/compare.md",
    "schedule" => "ai/schedule.md",
    "schedule-more" => "ai/schedule-more.md",
    "service" => "ai/service.md",
    "errors" => "ai/errors.md",
    "data/guide_cust.format" => "ai/data/guide_cust.format.md",
    "data/guide_order.format" => "ai/data/guide_order.format.md",
    "data/guide_pay.format" => "ai/data/guide_pay.format.md",
    "data/guide_payment.format" => "ai/data/guide_payment.format.md",
    "data/guide_region.pipe" => "ai/data/guide_region.pipe.md",
    "data/split_amount.pipe" => "ai/data/split_amount.pipe.md",
    "BASELINE" => "BASELINE.md",
    "BACKUP" => "BACKUP.md",
    "CLI" => "CLI.md",
    "DATASETS" => "DATASETS.md",
    "DICTIONARY" => "DICTIONARY.md",
    "HISTORY" => "HISTORY.md",
    "LOGIN" => "LOGIN.md",
    "NODES" => "NODES.md",
    "PROJECTS" => "PROJECTS.md",
    "SCHEDULES" => "SCHEDULES.md",
    "SERVICES" => "SERVICES.md",
    "SETTINGS" => "SETTINGS.md",
    "WORKERS" => "WORKERS.md",
};

/// The names of all pages.
pub fn names() -> String {
    PAGES.iter().map(|p| p.0).collect::<Vec<_>>().join(", ")
}

/// A page, or the sections of it that a heading names. A link as it is written in a page works as
/// well: `nodes-more.md#json-get`, `../NODES.md`.
pub fn read(page: Option<&str>, section: Option<&str>) -> Result<String> {
    let Some(asked) = page else { return Ok(PROJECT.to_string()) };
    let (name, anchor) = asked.split_once('#').map_or((asked, None), |(n, a)| (n, Some(a)));
    let name = name.trim_start_matches("./").trim_start_matches("../").trim_start_matches("docs/").trim_start_matches("ai/").trim_end_matches(".md");
    let found = PAGES.iter().find(|p| p.0 == name).or_else(|| PAGES.iter().find(|p| p.0.eq_ignore_ascii_case(name)));
    let Some((name, text)) = found else { bail!("the guide has no page '{asked}'; its pages: {}", names()) };
    let Some(section) = section.or(anchor) else { return Ok(text.to_string()) };
    let parts = sections(text, section);
    if parts.is_empty() {
        let all: Vec<&str> = headings(text).into_iter().map(|h| h.title).collect();
        bail!("the page '{name}' has no section '{section}'; its sections:\n  {}", all.join("\n  "));
    }
    Ok(parts.join("\n"))
}

struct Heading<'a> {
    at: usize,
    level: usize,
    title: &'a str,
    id: Option<&'a str>,
}

/// The headings of a page, without the lines that only look like one inside a block of code.
fn headings(text: &str) -> Vec<Heading<'_>> {
    let (mut all, mut fence, mut at) = (Vec::new(), None::<(char, usize)>, 0);
    for line in text.split_inclusive('\n') {
        let start = at;
        at += line.len();
        let line = line.trim_end();
        let mark = line.chars().next().filter(|c| matches!(c, '`' | '~'));
        let long = mark.map_or(0, |m| line.chars().take_while(|c| *c == m).count());
        match (fence, mark) {
            (Some((m, n)), Some(c)) if c == m && long >= n && line.len() == long => fence = None,
            (Some(_), _) => {}
            (None, Some(c)) if long >= 3 => fence = Some((c, long)),
            _ => {
                let level = line.bytes().take_while(|b| *b == b'#').count();
                if let (1..=6, Some(title)) = (level, line[level..].strip_prefix(' ')) {
                    let (title, id) = title.strip_suffix('}').and_then(|t| t.split_once("{#")).map_or((title, None), |(t, i)| (t, Some(i)));
                    all.push(Heading { at: start, level, title: title.trim(), id });
                }
            }
        }
    }
    all
}

/// The sections with this name, each with those below it; when there are none, those whose heading has it in it.
fn sections<'a>(text: &'a str, name: &str) -> Vec<&'a str> {
    let plain = |s: &str| s.chars().filter(|c| c.is_alphanumeric()).flat_map(char::to_lowercase).collect::<String>();
    let name = plain(name);
    if name.is_empty() {
        return Vec::new();
    }
    let all = headings(text);
    let pick = |fits: &dyn Fn(&Heading) -> bool| {
        let (mut out, mut done) = (Vec::new(), 0);
        for (i, h) in all.iter().enumerate().filter(|(_, h)| fits(h)) {
            if h.at < done {
                continue;
            }
            done = all[i + 1..].iter().find(|n| n.level <= h.level).map_or(text.len(), |n| n.at);
            out.push(&text[h.at..done]);
        }
        out
    };
    let exact = pick(&|h| h.id.is_some_and(|i| plain(i) == name) || plain(h.title) == name);
    // The title of the page would be all of it.
    if exact.is_empty() { pick(&|h| h.level > 1 && plain(h.title).contains(&name)) } else { exact }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn a_page_is_found_as_it_is_written_in_a_link() {
        assert_eq!(read(None, None).unwrap(), PROJECT);
        let short = read(Some("nodes"), None).unwrap();
        for n in ["nodes.md", "docs/ai/nodes.md", "./nodes.md", "Nodes"] {
            assert_eq!(read(Some(n), None).unwrap(), short, "{n}");
        }
        assert_ne!(read(Some("../NODES.md"), None).unwrap(), short);
        assert!(read(Some("nope"), None).unwrap_err().to_string().contains("nodes-more"));
    }

    #[test]
    fn a_section_ends_where_the_next_one_begins() {
        let text = "# Page\n\n## One.a {#x}\n1\n~~~~toml\n## not one\n~~~\n~~~~\n### Below\n2\n## Two one\n3\n";
        assert_eq!(sections(text, "x"), ["## One.a {#x}\n1\n~~~~toml\n## not one\n~~~\n~~~~\n### Below\n2\n"]);
        assert_eq!(sections(text, "two-one"), ["## Two one\n3\n"]);
        assert_eq!(sections(text, "one").len(), 2);
        assert!(sections(text, "not one").is_empty() && sections(text, "#").is_empty());
        let map = read(Some("nodes"), Some("transform.join")).unwrap();
        assert!(map.starts_with("## transform.join") && !map.contains("## transform.lookup"), "{map}");
        assert!(read(Some("nodes"), Some("nope")).unwrap_err().to_string().contains("transform.join"));
    }

    /// Every page of the guide is in here, and what the pages send the reader to as well.
    #[test]
    fn the_guide_is_whole() {
        let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs");
        for e in std::fs::read_dir(docs.join("ai")).unwrap().flatten() {
            let file = e.file_name().into_string().unwrap();
            // The first is about changing ClearPipe itself; the second is what is shown without a name.
            if let Some(name) = file.strip_suffix(".md").filter(|n| !["engine", "project"].contains(n)) {
                assert!(PAGES.iter().any(|p| p.0 == name), "{file} is not in the program");
            }
        }
        let link = regex::Regex::new(r"\]\(([^)\s]+)\)").unwrap();
        for (page, text) in PAGES.iter().filter(|p| p.0 != p.0.to_uppercase()) {
            for l in link.captures_iter(text).map(|c| c[1].to_string()).filter(|l| !l.contains("://")) {
                let l = if l.starts_with('#') { format!("{page}{l}") } else { l };
                read(Some(&l), None).unwrap_or_else(|e| panic!("{page}: {l}: {e:#}"));
            }
        }
        let command = regex::Regex::new(r"clearpipe guide ([\w-]+)(?: ([\w.-]+))?").unwrap();
        let named: Vec<_> = command.captures_iter(PROJECT).collect();
        assert!(named.len() > 15);
        for c in named {
            read(Some(&c[1]), c.get(2).map(|s| s.as_str())).unwrap();
        }
    }
}
