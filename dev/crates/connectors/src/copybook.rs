use std::collections::HashMap;
use std::sync::OnceLock;

use anyhow::{bail, Context, Result};
use ir::fixed::{FixedColumn, FixedKind, FixedLayout, NullRule};
use regex::Regex;

use crate::host::HostPage;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopybookField {
    pub level: u8,
    pub name: String,
    pub offset: usize,
    pub byte_len: usize,
    /// The field, or the group around it, that it shares its bytes with.
    pub redefines: Option<String>,
    pub kind: FixedKind,
    /// Read as a 64-bit integer; other numbers become decimals.
    pub integer: bool,
    pub filler: bool,
    pub blank_when_zero: bool,
    /// `VALUE`, without quotes.
    pub value: Option<String>,
    pub conditions: Vec<CopybookCondition>,
    /// The fields of one item of an `OCCURS … DEPENDING ON`, whose kind is a list.
    pub items: Vec<CopybookField>,
    /// The fewest items there can be.
    pub least: usize,
}

impl CopybookField {
    pub fn column(&self) -> FixedColumn {
        let null = if self.blank_when_zero { NullRule::Blank } else { NullRule::Never };
        FixedColumn { name: self.name.clone(), offset: self.offset, len: self.byte_len, kind: self.kind.clone(), integer: self.integer, null }
    }
}

/// A level 88 name with its values; a second value of a pair is the end of `THRU`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopybookCondition {
    pub name: String,
    pub values: Vec<(String, Option<String>)>,
}

/// One record, level 01.
#[derive(Debug, Clone)]
pub struct CopybookLayout {
    pub name: String,
    pub fields: Vec<CopybookField>,
    pub record_len: usize,
}

struct Item {
    level: u8,
    name: Option<String>,
    redefines: Option<String>,
    pic: Option<(FixedKind, usize)>,
    blank_when_zero: bool,
    occurs: Option<usize>,
    /// The field with the number of items, and the fewest there can be.
    depending: Option<(String, usize)>,
    value: Option<String>,
    conditions: Vec<CopybookCondition>,
    children: Vec<Item>,
}

/// Parse a COBOL copybook supporting `PIC X(n)`, `PIC [S]9(n)[V9(m)]` as zoned, `COMP-3` and `COMP`,
/// `SIGN`, `PIC G(n)` and `PIC N(n)`, `REDEFINES <field>` and `OCCURS n` on fields and groups.
/// `OCCURS n TO m DEPENDING ON <field>` becomes one field with a list.
///
/// Any clause that affects the record layout but is not supported (`SYNC`, `COMP-1`, ...) is an
/// error: skipping it would shift every later field.
pub fn parse_copybook(src: &str) -> Result<Vec<CopybookLayout>> {
    // The groups that are still open, the innermost last.
    let mut open: Vec<(Item, Usage)> = Vec::new();
    let mut roots: Vec<Item> = Vec::new();
    fn close(open: &mut Vec<(Item, Usage)>, roots: &mut Vec<Item>, level: u8) {
        while open.last().is_some_and(|(g, _)| g.level >= level) {
            let (g, _) = open.pop().expect("checked above");
            open.last_mut().map_or(&mut *roots, |(p, _)| &mut p.children).push(g);
        }
    }
    for statement in copybook_statements(src)? {
        let mut words = words(&statement);
        let level: u8 = words[0]
            .parse()
            .with_context(|| format!("copybook statement has no level number: '{statement}'"))?;
        words.remove(0);
        if level == 88 {
            let Some((field, _)) = open.last_mut() else { bail!("copybook level 88 without a field before it: '{statement}'") };
            field.conditions.push(condition(&words).with_context(|| format!("copybook: '{statement}'"))?);
            continue;
        }
        if level == 66 || level == 77 {
            bail!("copybook level {level} is not supported: '{statement}'");
        }
        close(&mut open, &mut roots, level);
        let outer = open.last().map(|(_, u)| *u);
        let (item, usage) = item(level, &words, &statement, outer)?;
        if let Some((parent, _)) = open.last() {
            if parent.pic.is_some() {
                bail!("copybook field '{}' has a PIC and fields of its own", parent.name.as_deref().unwrap_or("filler"));
            }
        }
        open.push((item, usage));
    }
    close(&mut open, &mut roots, 0);

    // Fields that stand outside any level 01 make up one record together.
    let mut records: Vec<Vec<Item>> = Vec::new();
    for item in roots {
        match records.last_mut() {
            Some(last) if item.level != 1 && last[0].level != 1 => last.push(item),
            _ => records.push(vec![item]),
        }
    }
    let mut out = Vec::new();
    for items in &records {
        let name = match &items[..] {
            [one] if one.pic.is_none() => one.name.clone().unwrap_or_default(),
            _ => String::new(),
        };
        let mut place = Placing { fields: Vec::new(), record_len: 0 };
        place.items(items, 0, &Around::default())?;
        if place.fields.is_empty() {
            bail!("copybook contains no elementary PIC fields");
        }
        out.push(CopybookLayout { name, fields: place.fields, record_len: place.record_len });
    }
    if out.is_empty() {
        bail!("copybook contains no elementary PIC fields");
    }
    Ok(out)
}

fn ident(w: &str) -> String {
    w.to_ascii_lowercase().replace('-', "_")
}

/// One statement without its level number. `outer` is the USAGE or SIGN of the group around it.
fn item(level: u8, words: &[String], statement: &str, outer: Option<Usage>) -> Result<(Item, Usage)> {
    let mut words = words.iter().map(String::as_str).peekable();
    const CLAUSES: &[&str] = &["PIC", "PICTURE", "REDEFINES", "OCCURS", "USAGE", "COMP", "COMP-3", "VALUE", "SIGN"];
    let name = words.next_if(|w| !CLAUSES.contains(w)).filter(|w| *w != "FILLER").map(ident);
    let shown = name.as_deref().unwrap_or("filler");
    let (mut redefines, mut pic, mut usage, mut occurs, mut value, mut blank_when_zero) = (None, None, outer, None, None, false);
    let mut depending = None;
    while let Some(w) = words.next() {
        match w {
            "REDEFINES" => redefines = words.next().map(ident),
            "PIC" | "PICTURE" => {
                words.next_if_eq(&"IS");
                pic = words.next();
            }
            "USAGE" | "IS" | "EXTERNAL" | "GLOBAL" => {}
            "DISPLAY" => usage = Some(Usage::Display { leading: false, separate: false }),
            "DISPLAY-1" => usage = Some(Usage::Graphic),
            "NATIONAL" => usage = Some(Usage::National),
            "COMP-3" | "COMPUTATIONAL-3" | "PACKED-DECIMAL" => usage = Some(Usage::Packed),
            "COMP" | "COMP-4" | "COMP-5" | "COMPUTATIONAL" | "COMPUTATIONAL-4" | "COMPUTATIONAL-5" | "BINARY" => {
                usage = Some(Usage::Binary);
            }
            "SIGN" => {
                words.next_if_eq(&"IS");
                let leading = match words.next() {
                    Some("LEADING") => true,
                    Some("TRAILING") => false,
                    _ => bail!("copybook SIGN clause in '{statement}' needs LEADING or TRAILING"),
                };
                let separate = words.next_if_eq(&"SEPARATE").is_some();
                words.next_if_eq(&"CHARACTER");
                usage = Some(Usage::Display { leading, separate });
            }
            "OCCURS" => {
                let times = words.next().and_then(|n| n.parse::<usize>().ok()).filter(|n| *n <= 10_000);
                let mut times = times.with_context(|| format!("copybook OCCURS needs a number: '{statement}'"))?;
                let mut least = 0;
                let to = words.next_if_eq(&"TO").is_some();
                if to {
                    let n = words.next().and_then(|n| n.parse::<usize>().ok()).filter(|n| (1..=10_000).contains(n) && *n >= times);
                    least = times;
                    times = n.with_context(|| format!("copybook OCCURS needs a number after TO: '{statement}'"))?;
                }
                words.next_if_eq(&"TIMES");
                if words.next_if_eq(&"DEPENDING").is_some() {
                    words.next_if_eq(&"ON");
                    let field = words.next().with_context(|| format!("copybook DEPENDING ON needs a field: '{statement}'"))?;
                    while words.next_if(|w| ["OF", "IN"].contains(w)).is_some() {
                        words.next();
                    }
                    depending = Some((ident(field), least));
                } else if to {
                    bail!("copybook field '{shown}': OCCURS … TO … needs DEPENDING ON: '{statement}'");
                }
                if times == 0 {
                    bail!("copybook OCCURS needs a number: '{statement}'");
                }
                occurs = Some(times);
            }
            // The order and the index of a table: names follow, up to the next clause.
            "ASCENDING" | "DESCENDING" | "INDEXED" => {
                while words.next_if(|w| !CLAUSES.contains(w) && !["ASCENDING", "DESCENDING", "INDEXED"].contains(w)).is_some() {}
            }
            "JUST" | "JUSTIFIED" => {
                words.next_if_eq(&"RIGHT");
            }
            "BLANK" => {
                words.next_if_eq(&"WHEN");
                if !matches!(words.next(), Some("ZERO" | "ZEROS" | "ZEROES")) {
                    bail!("copybook BLANK WHEN ZERO is not complete in '{statement}'");
                }
                blank_when_zero = true;
            }
            "VALUE" | "VALUES" => {
                words.next_if(|w| ["IS", "ARE"].contains(w));
                value = words.next().and_then(literal);
            }
            other => bail!(
                "copybook clause '{other}' is not supported in '{statement}'; the record layout would be wrong"
            ),
        }
    }
    let usage = usage.unwrap_or(Usage::Display { leading: false, separate: false });
    let pic = pic.map(|p| parse_pic(p, usage).with_context(|| format!("copybook field '{shown}'"))).transpose()?;
    Ok((Item { level, name, redefines, pic, blank_when_zero, occurs, depending, value, conditions: vec![], children: vec![] }, usage))
}

/// The groups around a field.
#[derive(Clone, Default)]
struct Around {
    /// `_2` in the second element of an OCCURS.
    suffix: String,
    redefines: Option<String>,
    group: Option<String>,
}

struct Placing {
    fields: Vec<CopybookField>,
    record_len: usize,
}

impl Placing {
    /// Place `items` one after the other from `start` and return where they end.
    fn items(&mut self, items: &[Item], start: usize, around: &Around) -> Result<usize> {
        let mut starts: HashMap<&str, usize> = HashMap::new();
        let mut cur = start;
        for i in items {
            let shown = i.name.as_deref().unwrap_or("filler");
            let mut at = match &i.redefines {
                None => cur,
                Some(target) => *starts.get(target.as_str()).with_context(|| {
                    format!("copybook REDEFINES target '{target}' not declared before '{shown}' at the same level")
                })?,
            };
            if let Some(n) = &i.name {
                starts.insert(n, at);
            }
            if let Some((count, least)) = &i.depending {
                at = self.list(i, at, around, count, *least)?;
                cur = cur.max(at);
                continue;
            }
            for n in 1..=i.occurs.unwrap_or(1) {
                let mut inner = around.clone();
                if i.occurs.is_some() {
                    inner.suffix += &format!("_{n}");
                }
                if i.redefines.is_some() {
                    inner.redefines = i.redefines.clone();
                }
                at = match i.pic {
                    Some(_) => self.field(i, at, &inner)?,
                    None if i.children.is_empty() => bail!("copybook field '{shown}' has no PIC"),
                    None => {
                        inner.group = i.name.clone().or(inner.group);
                        self.items(&i.children, at, &inner)?
                    }
                };
            }
            // An overlay longer than its target extends the record, like the compiler does.
            cur = cur.max(at);
        }
        Ok(cur)
    }

    /// `OCCURS … DEPENDING ON`, with room for the most items there can be.
    fn list(&mut self, i: &Item, start: usize, around: &Around, count: &str, least: usize) -> Result<usize> {
        let name = i.name.clone().context("copybook: a FILLER with OCCURS DEPENDING ON has no name to give to its items")?;
        if !around.suffix.is_empty() || i.redefines.is_some() || around.redefines.is_some() {
            bail!("copybook field '{name}': OCCURS DEPENDING ON inside another OCCURS or a REDEFINES is not supported");
        }
        let whole = |f: &CopybookField| {
            matches!(f.kind, FixedKind::Zoned { scale: 0, .. } | FixedKind::Packed { scale: 0, .. } | FixedKind::Binary { scale: 0, .. })
        };
        if !self.fields.iter().any(|f| f.name == count && whole(f)) {
            bail!("copybook field '{name}': OCCURS DEPENDING ON {count}, but there is no whole number '{count}' before it in the record");
        }
        if self.fields.iter().any(|f| f.name == name) {
            bail!("copybook field '{name}' is declared twice");
        }
        let mut one = Placing { fields: Vec::new(), record_len: 0 };
        if i.pic.is_some() {
            one.field(i, 0, &Around::default())?;
        } else {
            one.items(&i.children, 0, &Around::default())?;
        }
        if one.fields.iter().any(|f| matches!(f.kind, FixedKind::List { .. })) {
            bail!("copybook field '{name}': OCCURS DEPENDING ON inside another one is not supported");
        }
        if one.fields.iter().all(|f| f.filler) {
            bail!("copybook field '{name}' has no fields");
        }
        let most = i.occurs.unwrap_or(1);
        let columns = one.fields.iter().filter(|f| !f.filler).map(CopybookField::column).collect();
        let item = FixedLayout { columns, record_len: one.record_len };
        let byte_len = one.record_len * most;
        self.fields.push(CopybookField {
            level: i.level,
            name,
            offset: start,
            byte_len,
            redefines: None,
            kind: FixedKind::List { count: count.to_string(), most, item: Box::new(item) },
            integer: false,
            filler: false,
            blank_when_zero: false,
            value: None,
            conditions: Vec::new(),
            items: one.fields,
            least,
        });
        self.record_len = self.record_len.max(start + byte_len);
        Ok(start + byte_len)
    }

    fn field(&mut self, i: &Item, start: usize, around: &Around) -> Result<usize> {
        let (kind, byte_len) = i.pic.clone().expect("a field");
        let integer = matches!(kind, FixedKind::Zoned { digits, scale: 0, .. } | FixedKind::Binary { digits, scale: 0, .. } if digits <= 18);
        let taken = |n: &str| self.fields.iter().any(|f| f.name == n);
        let name = match &i.name {
            None if taken("filler") => (2..).map(|n| format!("filler_{n}")).find(|n| !taken(n)).expect("endless"),
            None => "filler".to_string(),
            Some(n) => {
                let own = format!("{n}{}", around.suffix);
                // COBOL tells them apart as `name OF group`.
                match &around.group {
                    Some(g) if taken(&own) => format!("{g}_{own}"),
                    _ => own,
                }
            }
        };
        if taken(&name) {
            bail!("copybook field '{name}' is declared twice");
        }
        self.fields.push(CopybookField {
            level: i.level,
            name,
            offset: start,
            byte_len,
            redefines: around.redefines.clone(),
            kind,
            integer,
            filler: i.name.is_none(),
            blank_when_zero: i.blank_when_zero,
            value: i.value.clone(),
            conditions: i.conditions.clone(),
            items: Vec::new(),
            least: 0,
        });
        let end = start + byte_len;
        self.record_len = self.record_len.max(end);
        Ok(end)
    }
}

/// `ACTIVE VALUES ARE 'A' 'B' THRU 'D'`.
fn condition(words: &[String]) -> Result<CopybookCondition> {
    let mut words = words.iter().map(String::as_str).peekable();
    let name = ident(words.next().context("the name is missing")?);
    if !matches!(words.next(), Some("VALUE" | "VALUES")) {
        bail!("VALUE is missing");
    }
    words.next_if(|w| ["IS", "ARE"].contains(w));
    let mut values: Vec<(String, Option<String>)> = Vec::new();
    while let Some(w) = words.next() {
        if ["THRU", "THROUGH"].contains(&w) {
            let to = words.next().and_then(literal).context("THRU needs a value")?;
            values.last_mut().context("THRU needs a value before it")?.1 = Some(to);
        } else {
            values.push((literal(w).with_context(|| format!("the value {w} is not supported"))?, None));
        }
    }
    if values.is_empty() {
        bail!("it has no value");
    }
    Ok(CopybookCondition { name, values })
}

/// The value of `'A'`, `12` or `SPACES`; `None` for a value that is not text, such as `X'00'`.
fn literal(w: &str) -> Option<String> {
    match w {
        "SPACE" | "SPACES" => return Some(String::new()),
        "ZERO" | "ZEROS" | "ZEROES" => return Some("0".to_string()),
        _ => {}
    }
    for q in ['\'', '"'] {
        if let Some(inside) = w.strip_prefix(q).and_then(|w| w.strip_suffix(q)) {
            return Some(inside.replace(&format!("{q}{q}"), &q.to_string()));
        }
    }
    w.parse::<f64>().is_ok().then(|| w.trim_start_matches('+').to_string())
}

/// Words in capitals, separated by spaces or commas; a text in quotes stays as it is.
fn words(statement: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut quote = None;
    let mut cur = String::new();
    for c in statement.chars() {
        match quote {
            Some(q) => {
                cur.push(c);
                if c == q {
                    quote = None;
                }
            }
            None if c == '\'' || c == '"' => {
                quote = Some(c);
                cur.push(c);
            }
            None if c.is_whitespace() || c == ',' => out.extend((!cur.is_empty()).then(|| std::mem::take(&mut cur))),
            None => cur.push(c.to_ascii_uppercase()),
        }
    }
    out.extend((!cur.is_empty()).then_some(cur));
    out
}

/// Split into statements: comments removed, continuation lines joined, ended by a full stop.
fn copybook_statements(src: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    let mut cur = String::new();
    for raw in src.lines() {
        // Fixed-format sources number columns 1-6 and put `*` in column 7; 73-80 are remarks.
        let fixed = raw.len() > 6
            && raw.is_char_boundary(6)
            && raw[..6].bytes().all(|b| b.is_ascii_digit());
        let body = match fixed {
            true => raw.get(6..72).unwrap_or(&raw[6..]),
            false => raw,
        };
        let body = body.split("*>").next().unwrap_or("");
        if body.trim_start().starts_with(['*', '/']) {
            continue;
        }
        cur.push(' ');
        let mut quote = None;
        let mut chars = body.trim_end().chars().peekable();
        while let Some(c) = chars.next() {
            match quote {
                Some(q) if c == q => quote = None,
                None if c == '\'' || c == '"' => quote = Some(c),
                // A full stop ends the statement only before a space or the end of the line.
                None if c == '.' && chars.peek().is_none_or(|n| n.is_whitespace()) => {
                    if !cur.trim().is_empty() {
                        out.push(cur.trim().to_string());
                    }
                    cur.clear();
                    continue;
                }
                _ => {}
            }
            cur.push(c);
        }
    }
    if !cur.trim().is_empty() {
        bail!("copybook statement has no closing full stop: '{}'", cur.trim());
    }
    Ok(out)
}

#[derive(Clone, Copy)]
enum Usage {
    Display { leading: bool, separate: bool },
    Packed,
    Binary,
    /// Two bytes for each character, without shifts.
    Graphic,
    /// UTF-16.
    National,
}

fn parse_pic(pic: &str, usage: Usage) -> Result<(FixedKind, usize)> {
    static WIDE_RE: OnceLock<Regex> = OnceLock::new();
    let wide_re = WIDE_RE.get_or_init(|| Regex::new(r"^(?:(G+|N+)|([GN])\((\d+)\))$").expect("valid regex"));
    if let Some(caps) = wide_re.captures(pic) {
        let n = match (caps.get(1), caps.get(3)) {
            (Some(all), _) => all.len(),
            (_, n) => n.map_or("0", |n| n.as_str()).parse::<usize>()?,
        };
        let kind = match (pic.starts_with('G'), usage) {
            (true, Usage::Graphic | Usage::Display { separate: false, .. }) | (false, Usage::Graphic) => FixedKind::Graphic,
            (false, Usage::National) => FixedKind::National,
            // Whether it is one or the other depends on how the program was compiled (NSYMBOL).
            (false, Usage::Display { .. }) => bail!(
                "PIC {pic} is UTF-16 or double-byte EBCDIC, depending on how the program was compiled; add USAGE NATIONAL or USAGE DISPLAY-1 to it"
            ),
            _ => bail!("PIC {pic} does not go with its USAGE"),
        };
        return match n.checked_mul(2) {
            Some(len) if len > 0 => Ok((kind, len)),
            _ => bail!("PIC {pic} has no valid length"),
        };
    }
    if matches!(usage, Usage::Graphic | Usage::National) {
        bail!("PIC {pic} does not go with USAGE DISPLAY-1 or NATIONAL");
    }

    static ALPHA_RE: OnceLock<Regex> = OnceLock::new();
    let alpha_re = ALPHA_RE.get_or_init(|| Regex::new(r"^[XA](?:\((\d+)\)|[XA]*)$").expect("valid regex"));
    if let Some(caps) = alpha_re.captures(pic) {
        let len = match caps.get(1) {
            Some(m) => m.as_str().parse()?,
            None => pic.len(),
        };
        if len == 0 {
            bail!("PIC {pic} has no length");
        }
        return Ok((FixedKind::Text, len));
    }

    static NUM_RE: OnceLock<Regex> = OnceLock::new();
    let num_re = NUM_RE.get_or_init(|| Regex::new(r"^(S)?((?:9(?:\(\d+\))?)*)(?:V((?:9(?:\(\d+\))?)*))?$").expect("valid regex"));
    let Some(caps) = num_re.captures(pic) else { bail!("PIC {pic} is not supported") };
    let signed = caps.get(1).is_some();
    let scale = count_nines(caps.get(3).map_or("", |m| m.as_str()))?;
    let digits = count_nines(&caps[2])? + scale;
    if digits == 0 || digits > 38 {
        bail!("PIC {pic} has {digits} digits; 1 to 38 are supported");
    }
    Ok(match usage {
        Usage::Packed => (FixedKind::Packed { digits, scale, signed }, digits / 2 + 1),
        Usage::Binary => {
            let len = match digits {
                1..=4 => 2,
                5..=9 => 4,
                10..=18 => 8,
                _ => bail!("PIC {pic}: a COMP field has at most 18 digits"),
            };
            (FixedKind::Binary { digits, scale, signed, little_endian: false }, len)
        }
        Usage::Display { leading, separate } => {
            let separate = separate && signed;
            (FixedKind::Zoned { digits, scale, signed, leading, separate }, digits + separate as usize)
        }
        Usage::Graphic | Usage::National => unreachable!("handled above"),
    })
}

/// Digits in `9(5)99`.
fn count_nines(s: &str) -> Result<usize> {
    let (mut n, mut rest) = (0usize, s);
    while let Some(after) = rest.strip_prefix('9') {
        let times = after.strip_prefix('(').and_then(|r| r.split_once(')'));
        n = n.saturating_add(times.map_or(Ok(1), |(t, _)| t.parse())?);
        rest = times.map_or(after, |(_, r)| r);
    }
    Ok(n)
}

/// Encode an ASCII string into fixed-width EBCDIC CP037 bytes padded with spaces (`0x40`).
pub fn encode_ebcdic_cp037(s: &str, width: usize) -> Vec<u8> {
    let mut out = vec![0x40u8; width];
    for (i, ch) in s.chars().take(width).enumerate() {
        out[i] = HostPage::CP037.byte(ch).unwrap_or(0x40);
    }
    out
}

/// Decode IBM COMP-3 packed decimal bytes into scaled `i128`.
/// Validates every digit nibble (`0..=9`) and trailing sign nibble (`0xC`/`0xF` = +, `0xD` = -).
pub fn decode_comp3(bytes: &[u8]) -> Result<i128> {
    if bytes.is_empty() {
        bail!("empty COMP-3 slice");
    }
    let mut value: i128 = 0;
    for (i, &byte) in bytes.iter().enumerate() {
        let hi = byte >> 4;
        let lo = byte & 0x0F;
        if hi > 9 {
            bail!("invalid COMP-3 high nibble 0x{hi:X} at byte {i}");
        }
        value = value * 10 + hi as i128;
        if i + 1 == bytes.len() {
            match lo {
                0x0C | 0x0F | 0x0A | 0x0E => return Ok(value),
                0x0D | 0x0B => return Ok(-value),
                _ => bail!("invalid COMP-3 sign nibble 0x{lo:X}"),
            }
        } else {
            if lo > 9 {
                bail!("invalid COMP-3 low nibble 0x{lo:X} at byte {i}");
            }
            value = value * 10 + lo as i128;
        }
    }
    Ok(value)
}

/// Encode a signed scaled integer into IBM COMP-3 packed decimal bytes.
pub fn encode_comp3(val: i128, total_digits: usize) -> Vec<u8> {
    let negative = val < 0;
    let abs_str = format!("{:0width$}", val.unsigned_abs(), width = total_digits);
    let byte_len = (total_digits + 2) / 2;
    let mut nibbles: Vec<u8> = Vec::with_capacity(byte_len * 2);
    if (total_digits + 1) % 2 == 1 {
        nibbles.push(0);
    }
    for ch in abs_str.chars() {
        nibbles.push(ch.to_digit(10).unwrap_or(0) as u8);
    }
    nibbles.push(if negative { 0x0D } else { 0x0C });

    nibbles
        .chunks(2)
        .map(|pair| (pair[0] << 4) | pair.get(1).copied().unwrap_or(0))
        .collect()
}
