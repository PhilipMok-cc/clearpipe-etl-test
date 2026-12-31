//! The languages of the pages. The code holds English; `web/lang/<language>.json` has the
//! translations, for the texts of the pages (`words`) and for the messages of the program that
//! the pages show (`messages`). The key is the English, with {0}, {1} for the values in it.

/// What `/lang/<language>.js` gives to the page.
pub fn script(json: &str) -> Vec<u8> {
    format!("(({{ words, messages }}) => {{ window.WORDS = words; window.MESSAGES = messages; window.translatePage(); }})({json});\n").into_bytes()
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::fs;
    use std::path::{Path, PathBuf};

    const WEB: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../web");
    const CRATES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
    /// The crates whose messages reach the pages.
    const SPEAKING: [&str; 11] = ["compare", "ir", "pipemd", "engine", "operators", "connectors", "scheduler", "service", "devx", "versions", "ui"];

    #[derive(Debug, PartialEq, Clone, Copy)]
    enum Kind {
        /// tx`…`
        Marked,
        /// `…` with anything else before it, or nothing
        Template,
        Text,
    }

    struct Found {
        line: usize,
        kind: Kind,
        text: String,
    }

    /// The texts of a script. A value in a template is {0}, {1} and so on; texts in the value are found too.
    struct Script<'a> {
        s: &'a [char],
        at: usize,
        out: Vec<Found>,
    }

    impl Script<'_> {
        fn read(source: &str) -> Vec<Found> {
            let s: Vec<char> = source.chars().collect();
            let mut p = Script { s: &s, at: 0, out: Vec::new() };
            p.code(false);
            p.out
        }

        fn next(&self, n: usize) -> char {
            self.s.get(self.at + n).copied().unwrap_or('\0')
        }

        fn line(&self) -> usize {
            self.s[..self.at.min(self.s.len())].iter().filter(|c| **c == '\n').count() + 1
        }

        /// To the end, or to the brace that closes a value of a template.
        fn code(&mut self, value: bool) {
            let (mut depth, mut word, mut last) = (0, String::new(), '\0');
            while self.at < self.s.len() {
                let c = self.next(0);
                match c {
                    '}' if value && depth == 0 => return,
                    '/' if self.next(1) == '/' => {
                        while self.at < self.s.len() && self.next(0) != '\n' {
                            self.at += 1;
                        }
                        continue;
                    }
                    '/' if self.next(1) == '*' => {
                        while self.at < self.s.len() && !(self.next(0) == '*' && self.next(1) == '/') {
                            self.at += 1;
                        }
                        self.at += 2;
                        continue;
                    }
                    '"' | '\'' => {
                        let line = self.line();
                        let text = self.quoted(c);
                        self.out.push(Found { line, kind: Kind::Text, text });
                        (word, last) = (String::new(), 'x');
                        continue;
                    }
                    '`' => {
                        self.template(if word == "tx" { Kind::Marked } else { Kind::Template });
                        (word, last) = (String::new(), 'x');
                        continue;
                    }
                    '/' if "\0(,=:[!&|?{};+".contains(last) || ["return", "typeof", "case"].contains(&word.as_str()) => {
                        let mut set = false;
                        self.at += 1;
                        while set || self.next(0) != '/' {
                            match self.next(0) {
                                '\\' => self.at += 1,
                                '[' => set = true,
                                ']' => set = false,
                                _ => {}
                            }
                            self.at += 1;
                        }
                        self.at += 1;
                        (word, last) = (String::new(), 'x');
                        continue;
                    }
                    '{' => depth += 1,
                    '}' => depth -= 1,
                    _ => {}
                }
                if c.is_alphanumeric() || c == '_' || c == '$' || c == '.' {
                    if !self.at.checked_sub(1).is_some_and(|i| self.s[i].is_alphanumeric() || "_$.".contains(self.s[i])) {
                        word.clear();
                    }
                    word.push(c);
                } else if !c.is_whitespace() {
                    word.clear();
                }
                if !c.is_whitespace() {
                    last = c;
                }
                self.at += 1;
            }
        }

        fn escaped(&mut self) -> Option<char> {
            self.at += 1;
            let c = self.next(0);
            self.at += 1;
            match c {
                'n' => Some('\n'),
                't' => Some('\t'),
                '\n' => None,
                'u' => {
                    let hex: String = self.s[self.at..self.at + 4].iter().collect();
                    self.at += 4;
                    u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32)
                }
                c => Some(c),
            }
        }

        fn quoted(&mut self, end: char) -> String {
            let mut text = String::new();
            self.at += 1;
            while self.next(0) != end {
                if self.next(0) == '\\' {
                    text.extend(self.escaped());
                } else {
                    text.push(self.next(0));
                    self.at += 1;
                }
            }
            self.at += 1;
            text
        }

        fn template(&mut self, kind: Kind) {
            let (line, mut text, mut n) = (self.line(), String::new(), 0);
            self.at += 1;
            while self.next(0) != '`' {
                if self.next(0) == '\\' {
                    text.extend(self.escaped());
                } else if self.next(0) == '$' && self.next(1) == '{' {
                    text += &format!("{{{n}}}");
                    n += 1;
                    self.at += 2;
                    self.code(true);
                    self.at += 1;
                } else {
                    text.push(self.next(0));
                    self.at += 1;
                }
            }
            self.at += 1;
            self.out.push(Found { line, kind, text });
        }
    }

    fn one_line(text: &str) -> String {
        text.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    fn plain(text: &str) -> String {
        text.replace("&lt;", "<").replace("&gt;", ">").replace("&nbsp;", "\u{a0}").replace("&quot;", "\"").replace("&amp;", "&")
    }

    fn has_words(text: &str) -> bool {
        text.chars().any(char::is_alphabetic)
    }

    /// The texts of a page or of a piece of one: between the tags, and in the attributes that people read.
    fn markup(html: &str) -> Vec<String> {
        let (mut out, mut rest) = (Vec::new(), html);
        while let Some(open) = rest.find('<') {
            out.push(plain(&one_line(&rest[..open])));
            rest = &rest[open..];
            if let Some(tail) = rest.strip_prefix("<!--") {
                rest = tail.split_once("-->").map_or("", |x| x.1);
                continue;
            }
            // A `>` inside quotes does not end the tag.
            let mut quote = None;
            let end = rest.char_indices().find(|(_, c)| match (quote, c) {
                (Some(q), c) if q == *c => {
                    quote = None;
                    false
                }
                (None, '"' | '\'') => {
                    quote = Some(*c);
                    false
                }
                (None, '>') => true,
                _ => false,
            });
            let Some((end, _)) = end else { break };
            let tag = &rest[..end];
            rest = &rest[end + 1..];
            for a in [" title=\"", " placeholder=\"", " aria-label=\"", " alt=\""] {
                if let Some((_, v)) = tag.split_once(a) {
                    out.push(plain(v.split('"').next().unwrap_or_default()));
                }
            }
            let name = tag[1..].split(|c: char| c.is_whitespace()).next().unwrap_or_default().to_string();
            if name == "script" || name == "style" {
                rest = rest.split_once(&format!("</{name}>")).map_or("", |x| x.1);
            } else if tag.split_whitespace().any(|a| a == "data-t") {
                let (inner, after) = rest.split_once(&format!("</{name}>")).unwrap_or((rest, ""));
                out.push(one_line(inner));
                rest = after;
            }
        }
        out.push(plain(&one_line(rest)));
        out.retain(|t| has_words(t));
        out
    }

    fn files(dir: &Path, ending: &str) -> Vec<PathBuf> {
        let mut out = Vec::new();
        for e in fs::read_dir(dir).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                out.extend(files(&p, ending));
            } else if p.to_string_lossy().ends_with(ending) {
                out.push(p);
            }
        }
        out.sort();
        out
    }

    fn name(p: &Path) -> String {
        p.file_name().unwrap_or_default().to_string_lossy().into_owned()
    }

    /// Every text of the pages, with the place where it is first used.
    fn words() -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        for p in files(Path::new(WEB), ".js") {
            for f in Script::read(&fs::read_to_string(&p).unwrap()) {
                if f.kind == Kind::Marked && (f.text == ", " || has_words(&f.text.replace(|c: char| c == '{' || c == '}', ""))) {
                    out.entry(f.text).or_insert(format!("{}:{}", name(&p), f.line));
                }
            }
        }
        for p in files(Path::new(WEB), ".html") {
            for t in markup(&fs::read_to_string(&p).unwrap()) {
                out.entry(t).or_insert(name(&p));
            }
        }
        out
    }

    /// The text literals of a source file up to its tests, with what stands before each.
    fn literals(source: &str) -> Vec<(usize, String, String)> {
        let end = source.find("#[cfg(test)]\nmod ").unwrap_or(source.len());
        let (s, mut i, mut out) = (source[..end].chars().collect::<Vec<_>>(), 0, Vec::new());
        let mut line = 1;
        while i < s.len() {
            let from = i;
            match s[i] {
                '/' if s.get(i + 1) == Some(&'/') => {
                    while i < s.len() && s[i] != '\n' {
                        i += 1;
                    }
                }
                '\'' if s.get(i + 2) == Some(&'\'') && s[i + 1] != '\\' => i += 3,
                '\'' if s.get(i + 1) == Some(&'\\') && s.get(i + 3) == Some(&'\'') => i += 4,
                'r' if (s.get(i + 1) == Some(&'"') || s.get(i + 1) == Some(&'#') && matches!(s.get(i + 2), Some('"' | '#'))) && !(i > 0 && (s[i - 1].is_alphanumeric() || s[i - 1] == '_')) => {
                    let hashes = s[i + 1..].iter().take_while(|c| **c == '#').count();
                    i += 2 + hashes;
                    while i < s.len() && !(s[i] == '"' && s[i + 1..].iter().take(hashes).filter(|c| **c == '#').count() == hashes) {
                        i += 1;
                    }
                    i += 1 + hashes;
                }
                '"' => {
                    let mut text = String::new();
                    i += 1;
                    while s[i] != '"' {
                        if s[i] != '\\' {
                            text.push(s[i]);
                            i += 1;
                            continue;
                        }
                        i += 2;
                        match s[i - 1] {
                            'n' => text.push('\n'),
                            't' => text.push('\t'),
                            '\n' => {
                                while s[i].is_whitespace() {
                                    i += 1;
                                }
                            }
                            'u' => {
                                while s[i - 1] != '}' {
                                    i += 1;
                                }
                            }
                            c => text.push(c),
                        }
                    }
                    i += 1;
                    out.push((line, s[from.saturating_sub(90)..from].iter().collect(), text));
                }
                _ => i += 1,
            }
            line += s[from..i.min(s.len())].iter().filter(|c| **c == '\n').count();
        }
        out
    }

    /// The text of format!, with its values as {0}, {1} in the order in which they are first used.
    fn numbered(text: &str) -> String {
        let (mut out, mut seen, mut nth) = (String::new(), Vec::<String>::new(), 0);
        let mut rest = text;
        while let Some(i) = rest.find(['{', '}']) {
            out += &rest[..i];
            if rest[i..].starts_with("{{") || rest[i..].starts_with("}}") {
                out.push_str(&rest[i..i + 1]);
                rest = &rest[i + 2..];
                continue;
            }
            let Some(end) = rest[i..].find('}').filter(|_| rest[i..].starts_with('{')) else {
                out.push_str(&rest[i..i + 1]);
                rest = &rest[i + 1..];
                continue;
            };
            let mut id = rest[i + 1..i + end].split(':').next().unwrap_or_default().to_string();
            if id.is_empty() {
                id = nth.to_string();
                nth += 1;
            }
            let n = seen.iter().position(|s| *s == id).unwrap_or_else(|| {
                seen.push(id);
                seen.len() - 1
            });
            out += &format!("{{{n}}}");
            rest = &rest[i + end + 1..];
        }
        out + rest
    }

    /// Not for people on a page: SQL, settings, addresses, and what only a command prints.
    fn is_message(before: &str, text: &str) -> bool {
        let before = before.trim_end();
        let silent = ["println!(", "print!(", "eprintln!(", "eprint!(", "expect(", "panic!(", "unreachable!(", "info!(", "warn!(", "debug!(", "error!(", "writeln!(f,", "about =", "help =", "contains(", "starts_with(", "ends_with(", "find(", "strip_prefix(", "assert!("];
        let sql = ["SELECT ", "INSERT ", "UPDATE ", "DELETE ", "CREATE ", "DROP ", "ALTER ", "WITH ", "MERGE ", "TRUNCATE ", "PRAGMA ", "BEGIN", "EXEC ", "COPY ", "SET ", " AND ", " OR ", " WHERE ", " FROM ", " ORDER ", " LIMIT ", " ON ", "LOCK ", "DECLARE ", "COMMENT ", "GRANT "];
        let bare: String = {
            let (mut out, mut depth) = (String::new(), 0);
            for c in text.chars() {
                match c {
                    '{' => depth += 1,
                    '}' => depth -= 1,
                    c if depth == 0 => out.push(c),
                    _ => {}
                }
            }
            out
        };
        // A line of settings, such as `quote = "single"`.
        let setting = text.split_once(" = ").is_some_and(|(k, _)| k.bytes().all(|b| b.is_ascii_alphanumeric() || b"_.[]\n#".contains(&b)));
        // Two words next to each other, or a word with a value.
        let words = bare.split(|c: char| !c.is_ascii_alphabetic() && c != '\'').filter(|w| w.len() > 1 && w.chars().skip(1).any(|c| c.is_ascii_lowercase())).count();
        let spaced = text.trim().contains(' ');
        let code = [
            "~~~~", "####", "#!/bin", "HTTP/1.1", "CREATE TABLE IF", "ALTER TABLE batches", "CASE WHEN", "CAST(", "COLLATE ", "LOAD DATA", "DISTINCT {", "FILTER (", "OVER (", "NULLS LAST", "WHEN COALESCE(",
            "DEFAULT CHARSET", "-c timezone", "ANALYZE", "-- it's", "/* ", "btrim(", "* EXCEPT", "__risk", "min({", "count(distinct {", "coalesce(trim({", "} is not null", "} between DATE '", "| :---", "| --- |",
            "303 See", "304 Not", "ETag: ", "401 Un", "403 For", "429 Too", "; Secure", "Content-Disposition: ", "Location: /", "Retry-After: ", "Set-Cookie: ", "sign-in: ", "default-src ",
        ];
        // Parts that a message is recognised by.
        let known = [" by itself", ". Tries again", ". No more tries by itself", "stage '", "sink '"];
        let written = ["# ", "## ", "### ", "> **", "(error ", "| "];
        !known.contains(&text) && !silent.iter().any(|s| before.ends_with(s)) && !sql.iter().any(|s| text.starts_with(s)) && !code.iter().any(|s| text.contains(s)) && !written.iter().any(|s| text.starts_with(s)) && !text.starts_with('<') && spaced && !setting && words >= 1
    }

    /// Every message of the program that a page may show.
    fn messages() -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        for c in SPEAKING {
            for p in files(&Path::new(CRATES).join(c).join("src"), ".rs") {
                if ["lsp.rs", "mcp.rs", "coverage.rs", "languages.rs"].contains(&name(&p).as_str()) {
                    continue;
                }
                for (line, before, text) in literals(&fs::read_to_string(&p).unwrap()) {
                    if is_message(&before, &text) {
                        out.entry(numbered(&text)).or_insert(format!("{c}/{}:{line}", name(&p)));
                    }
                }
            }
        }
        out
    }

    fn values(text: &str) -> BTreeSet<&str> {
        text.split('{').skip(1).filter_map(|p| p.split_once('}')).map(|p| p.0).filter(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())).collect()
    }

    /// Writes what is there to translate, for the person who does it:
    /// `CLEARPIPE_TEXTS=/tmp/texts.json cargo test -p ui languages`.
    #[test]
    fn list_the_texts() {
        if let Ok(to) = std::env::var("CLEARPIPE_TEXTS") {
            fs::write(to, serde_json::to_string_pretty(&serde_json::json!({ "words": words(), "messages": messages() })).unwrap()).unwrap();
        }
    }

    fn catalogue(language: &str) -> serde_json::Value {
        serde_json::from_str(&fs::read_to_string(format!("{WEB}/lang/{language}.json")).unwrap()).unwrap()
    }

    fn tags(text: &str) -> Vec<String> {
        let mut out: Vec<String> = text.split('<').skip(1).filter_map(|t| t.split(|c: char| c == '>' || c.is_whitespace()).next()).filter(|t| t.trim_start_matches('/').starts_with(|c: char| c.is_ascii_lowercase())).map(String::from).collect();
        out.sort();
        out
    }

    fn chinese(text: &str) -> bool {
        text.chars().any(|c| ('\u{3000}'..='\u{30ff}').contains(&c) || ('\u{4e00}'..='\u{9fff}').contains(&c) || ('\u{ff00}'..='\u{ffef}').contains(&c))
    }

    fn report(what: &str, wrong: &[String]) {
        assert!(wrong.is_empty(), "{what}\n{}\n{} in all. How to put it right: docs/LANGUAGES.md", wrong.iter().take(200).cloned().collect::<Vec<_>>().join("\n"), wrong.len());
    }

    /// Every text has a translation with the same values and tags, and no translation is left over.
    #[test]
    fn every_text_is_translated() {
        let mut wrong = Vec::new();
        for language in ["zh", "ja"] {
            let all = catalogue(language);
            for (part, texts) in [("words", words()), ("messages", messages())] {
                let have = all[part].as_object().unwrap();
                for (text, place) in &texts {
                    match have.get(text).and_then(|v| v.as_str()) {
                        None | Some("") => wrong.push(format!("{language} {part}: no translation of {text:?} ({place})")),
                        Some(t) if values(t) != values(text) => wrong.push(format!("{language} {part}: other values than {text:?} ({place})")),
                        Some(t) if part == "words" && tags(t) != tags(text) => wrong.push(format!("{language} {part}: other tags than {text:?} ({place})")),
                        _ => {}
                    }
                }
                wrong.extend(have.keys().filter(|k| !texts.contains_key(*k)).map(|k| format!("{language} {part}: {k:?} is not used any more")));
            }
        }
        report("The translations in web/lang are not complete.", &wrong);
    }

    /// Texts on the pages stand in tx`…`, so that they can be translated.
    #[test]
    fn no_text_is_written_straight_into_a_page() {
        // Names and code, the same in every language.
        const NAMES: [&str; 13] = ["The condition does not hold: {0}", "ClearPipe", "Markdown", "PII", "FSM", "Lint", "PII: {0}", "otherwise = true", "when: {0}", "node: {0}", "$score", "param.region = 'HK'", "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec"];
        let mut wrong = Vec::new();
        for p in files(Path::new(WEB), ".js") {
            let source = fs::read_to_string(&p).unwrap();
            for (n, l) in source.lines().enumerate().filter(|(_, l)| chinese(l) && name(&p) != "lang.js") {
                wrong.push(format!("{}:{}: not in English: {:?}", name(&p), n + 1, l.trim()));
            }
            for f in Script::read(&source) {
                let place = format!("{}:{}", name(&p), f.line);
                let html = f.text.contains('<');
                let texts = match f.kind {
                    Kind::Marked => continue,
                    _ if html => markup(&f.text),
                    _ => vec![f.text.clone()],
                };
                for t in texts {
                    let bare: String = t.split('{').enumerate().map(|(i, x)| if i == 0 { x } else { x.split_once('}').map_or(x, |x| x.1) }).collect();
                    let word = |w: &str| w.len() > 1 && w.bytes().all(|b| b.is_ascii_alphabetic());
                    let read: Vec<&str> = bare.split_whitespace().map(|w| w.trim_matches(|c: char| c.is_ascii_punctuation())).filter(|w| word(w)).collect();
                    // In a piece of a page every word is read. Alone, a text is one that starts like a sentence.
                    let shown = if html { !read.is_empty() } else { read.len() > 1 && bare.trim_start().starts_with(|c: char| c.is_ascii_uppercase()) };
                    // SQL: IS NOT NULL, OTHERWISE.
                    let sql = read.iter().all(|w| w.bytes().all(|b| b.is_ascii_uppercase())) || bare.starts_with("SELECT ");
                    if shown && !sql && !NAMES.contains(&t.as_str()) {
                        wrong.push(format!("{place}: not in tx`…`: {t:?}"));
                    }
                }
            }
        }
        for p in files(Path::new(WEB), ".html") {
            if chinese(&fs::read_to_string(&p).unwrap()) {
                wrong.push(format!("{}: not in English", name(&p)));
            }
        }
        report("Texts that cannot be translated.", &wrong);
    }

    /// The program speaks English; the pages translate what it says.
    #[test]
    fn the_program_speaks_english() {
        // Older schedule files have Chinese headings, which are still read.
        const READ: [&str; 22] = ["（`", "## 2. 工作一覽", "## 3. 工作定義", "> **上游**", "> **開始**", "）",
            // Names of columns, for the overview of data.
            "編號", "號碼", "代碼", "代號", "编号", "号码", "代码", "番号", "コード", "到期", "結束", "终", "終", "屆滿", "满期", "満期"];
        let mut wrong = Vec::new();
        for c in fs::read_dir(CRATES).unwrap().flatten() {
            for p in files(&c.path().join("src"), ".rs") {
                if ["coverage.rs", "languages.rs"].contains(&name(&p).as_str()) {
                    continue;
                }
                for (line, _, text) in literals(&fs::read_to_string(&p).unwrap()) {
                    if chinese(&text) && !READ.contains(&text.as_str()) {
                        wrong.push(format!("{}:{line}: {text:?}", p.display()));
                    }
                }
            }
        }
        report("Messages that are not in English.", &wrong);
    }
}
