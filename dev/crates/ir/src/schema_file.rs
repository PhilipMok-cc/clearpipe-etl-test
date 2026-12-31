//! DataStage schema files: `record { properties } ( name: type { properties }; ... )`.
//!
//! What cannot be carried over is an error with its line number, never a guess: a property that is
//! skipped silently would read the file differently from DataStage.

use crate::dates::DatePattern;
use crate::fixed::{FixedColumn, FixedKind, FixedLayout, NullRule};
use crate::schema::{ColumnSpec, FieldType};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    Word(String),
    Text(String),
    Mark(char),
}

#[derive(Debug, Clone)]
struct Property {
    name: String,
    /// Lower case for a bare word, as written for a quoted text.
    value: Option<String>,
    line: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum FieldKind {
    Text { len: Option<usize> },
    Integer { bytes: usize, signed: bool },
    Decimal { digits: usize, scale: usize },
    Date,
    Time,
    Timestamp,
}

#[derive(Debug, Clone)]
struct Field {
    name: String,
    kind: FieldKind,
    nullable: bool,
    properties: Vec<Property>,
    line: usize,
}

#[derive(Debug, Clone)]
pub struct SchemaFile {
    record: Vec<Property>,
    fields: Vec<Field>,
}

/// How fixed-width records follow each other.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RecordEnd {
    /// Look at the file.
    #[default]
    Auto,
    Newline,
    None,
    /// A four-byte length before each record (mainframe RECFM=VB).
    Length,
}

#[derive(Debug, Clone)]
pub struct FixedFromSchema {
    pub layout: FixedLayout,
    pub record_end: RecordEnd,
    /// `Some(true)` for EBCDIC, `None` when the file does not say.
    pub ebcdic: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct CsvColumn {
    pub spec: ColumnSpec,
    pub null: NullRule,
    pub pattern: Option<DatePattern>,
    pub point: char,
}

/// How to read a delimited file, taken from a schema file.
#[derive(Debug, Clone)]
pub struct CsvFromSchema {
    pub columns: Vec<CsvColumn>,
    pub delimiter: u8,
    pub quote: Option<u8>,
    /// The last field also ends with a delimiter.
    pub final_delimiter: bool,
    pub record_end: Option<u8>,
}

/// Properties that only matter for writing a file, or that ask for the checks made here anyway.
const WITHOUT_EFFECT: &[&str] = &[
    "fill", "padchar", "actual_length", "print_field", "c_format", "out_format", "round", "check", "check_intact",
    "nofix_zero", "max_width", "null_field_sep", "text", "ascii", "export_ebcdic_as_ascii",
];

pub fn parse_schema_file(src: &str) -> Result<SchemaFile, String> {
    let mut p = Parser { tokens: tokens(src)?, at: 0 };
    p.word("record")?;
    let record = p.properties()?;
    p.mark('(')?;
    let mut fields: Vec<Field> = Vec::new();
    while !p.next_is(')') {
        let f = p.field()?;
        if fields.iter().any(|o| o.name.eq_ignore_ascii_case(&f.name)) {
            return Err(format!("line {}: field '{}' is declared twice", f.line, f.name));
        }
        fields.push(f);
        if !p.next_is(')') {
            p.mark(';')?;
        }
    }
    p.mark(')')?;
    if p.next_is(';') {
        p.at += 1;
    }
    if let Some((line, _)) = p.tokens.get(p.at) {
        return Err(format!("line {line}: unexpected text after the record"));
    }
    if fields.is_empty() {
        return Err("the record has no fields".to_string());
    }
    Ok(SchemaFile { record, fields })
}

fn tokens(src: &str) -> Result<Vec<(usize, Token)>, String> {
    let c: Vec<char> = src.trim_start_matches('\u{feff}').chars().collect();
    let (mut out, mut i, mut line) = (Vec::new(), 0, 1);
    while i < c.len() {
        match c[i] {
            '\n' => {
                line += 1;
                i += 1;
            }
            w if w.is_whitespace() => i += 1,
            '/' if c.get(i + 1) == Some(&'/') => {
                while i < c.len() && c[i] != '\n' {
                    i += 1;
                }
            }
            '/' if c.get(i + 1) == Some(&'*') => {
                let start = line;
                i += 2;
                while !(c.get(i) == Some(&'*') && c.get(i + 1) == Some(&'/')) {
                    match c.get(i) {
                        Some('\n') => line += 1,
                        Some(_) => {}
                        None => return Err(format!("line {start}: a comment is not closed")),
                    }
                    i += 1;
                }
                i += 2;
            }
            q @ ('\'' | '"') => {
                let mut text = String::new();
                i += 1;
                loop {
                    match c.get(i) {
                        None | Some('\n') => return Err(format!("line {line}: a quote is not closed")),
                        Some(&x) if x == q => break,
                        Some('\\') => {
                            i += 1;
                            text.push(escape(&c, &mut i).ok_or_else(|| format!("line {line}: unknown escape"))?);
                        }
                        Some(&x) => {
                            text.push(x);
                            i += 1;
                        }
                    }
                }
                i += 1;
                out.push((line, Token::Text(text)));
            }
            w if w.is_alphanumeric() || "_-$%.".contains(w) => {
                let start = i;
                while i < c.len() && (c[i].is_alphanumeric() || "_-$%.".contains(c[i])) {
                    i += 1;
                }
                out.push((line, Token::Word(c[start..i].iter().collect())));
            }
            m => {
                out.push((line, Token::Mark(m)));
                i += 1;
            }
        }
    }
    Ok(out)
}

/// The character after a backslash; `i` moves behind it.
fn escape(c: &[char], i: &mut usize) -> Option<char> {
    let e = *c.get(*i)?;
    *i += 1;
    let mut code = |radix, max| {
        let digits: String = c[*i..].iter().take(max).take_while(|x| x.is_digit(radix)).collect();
        *i += digits.len();
        u8::from_str_radix(&digits, radix).ok().map(char::from)
    };
    match e {
        'n' | 'N' => Some('\n'),
        'r' | 'R' => Some('\r'),
        't' | 'T' => Some('\t'),
        'x' => code(16, 2),
        '0'..='7' => {
            *i -= 1;
            let digits: String = c[*i..].iter().take(3).take_while(|x| x.is_digit(8)).collect();
            *i += digits.len();
            u8::from_str_radix(&digits, 8).ok().map(char::from)
        }
        '\\' | '\'' | '"' => Some(e),
        _ => None,
    }
}

struct Parser {
    tokens: Vec<(usize, Token)>,
    at: usize,
}

impl Parser {
    fn line(&self) -> usize {
        self.tokens.get(self.at).or(self.tokens.last()).map_or(1, |t| t.0)
    }

    fn next_is(&self, m: char) -> bool {
        matches!(self.tokens.get(self.at), Some((_, Token::Mark(c))) if *c == m)
    }

    fn mark(&mut self, m: char) -> Result<(), String> {
        if !self.next_is(m) {
            return Err(format!("line {}: expected '{m}'", self.line()));
        }
        self.at += 1;
        Ok(())
    }

    fn any_word(&mut self) -> Result<String, String> {
        match self.tokens.get(self.at) {
            Some((_, Token::Word(w))) => {
                self.at += 1;
                Ok(w.clone())
            }
            _ => Err(format!("line {}: expected a name", self.line())),
        }
    }

    fn word(&mut self, expected: &str) -> Result<(), String> {
        let line = self.line();
        match self.any_word() {
            Ok(w) if w.eq_ignore_ascii_case(expected) => Ok(()),
            _ => Err(format!("line {line}: expected '{expected}'")),
        }
    }

    /// `{ a, b=1, c='x' }`, or nothing.
    fn properties(&mut self) -> Result<Vec<Property>, String> {
        let mut out = Vec::new();
        if !self.next_is('{') {
            return Ok(out);
        }
        self.at += 1;
        while !self.next_is('}') {
            let line = self.line();
            let name = self.any_word()?.to_ascii_lowercase();
            if self.next_is('=') {
                self.at += 1;
                if self.next_is('{') {
                    // `record_format={type=implicit}`
                    for p in self.properties()? {
                        out.push(Property { name: format!("{name}.{}", p.name), ..p });
                    }
                } else {
                    let value = match self.tokens.get(self.at) {
                        Some((_, Token::Text(t))) => t.clone(),
                        Some((_, Token::Word(w))) => w.to_ascii_lowercase(),
                        _ => return Err(format!("line {line}: '{name}' has no value")),
                    };
                    self.at += 1;
                    out.push(Property { name, value: Some(value), line });
                }
            } else {
                out.push(Property { name, value: None, line });
            }
            if !self.next_is('}') {
                self.mark(',')?;
            }
        }
        self.at += 1;
        Ok(out)
    }

    fn field(&mut self) -> Result<Field, String> {
        let line = self.line();
        let name = self.any_word()?;
        if self.next_is('[') {
            return Err(format!("line {line}: field '{name}' is a vector, which is not supported"));
        }
        self.mark(':')?;
        let mut ty = self.any_word()?.to_ascii_lowercase();
        let nullable = ty == "nullable";
        if nullable || ty == "not_nullable" {
            ty = self.any_word()?.to_ascii_lowercase();
        }
        let mut args = String::new();
        if self.next_is('[') {
            self.at += 1;
            while !self.next_is(']') {
                match self.tokens.get(self.at) {
                    Some((_, Token::Word(w))) => args.push_str(w),
                    Some((_, Token::Mark(m @ ('=' | ',')))) => args.push(*m),
                    _ => return Err(format!("line {line}: field '{name}': cannot read the length")),
                }
                self.at += 1;
            }
            self.at += 1;
        }
        let bad_length = || format!("line {line}: field '{name}': wrong length '{ty}[{args}]'");
        let number = |s: &str| s.parse::<usize>().ok().filter(|n| *n > 0).ok_or_else(bad_length);
        let kind = match ty.as_str() {
            // `string[max=20]` has no fixed length.
            "string" if args.is_empty() || args.starts_with("max=") => FieldKind::Text { len: None },
            "string" => FieldKind::Text { len: Some(number(&args)?) },
            // The length of a ustring counts characters, not bytes.
            "ustring" => FieldKind::Text { len: None },
            "int8" | "uint8" => FieldKind::Integer { bytes: 1, signed: !ty.starts_with('u') },
            "int16" | "uint16" => FieldKind::Integer { bytes: 2, signed: !ty.starts_with('u') },
            "int32" | "uint32" => FieldKind::Integer { bytes: 4, signed: !ty.starts_with('u') },
            "int64" | "uint64" => FieldKind::Integer { bytes: 8, signed: !ty.starts_with('u') },
            "decimal" => {
                let (p, s) = args.split_once(',').unwrap_or((&args, "0"));
                let (digits, scale) = (number(p)?, s.parse().map_err(|_| bad_length())?);
                if digits > 38 || scale > digits {
                    return Err(bad_length());
                }
                FieldKind::Decimal { digits, scale }
            }
            "date" => FieldKind::Date,
            "time" => FieldKind::Time,
            "timestamp" => FieldKind::Timestamp,
            "sfloat" | "dfloat" => {
                return Err(format!("line {line}: field '{name}': {ty} is not supported; use decimal[p,s]"))
            }
            "subrec" | "tagged" => {
                return Err(format!("line {line}: field '{name}': {ty} is not supported; list its fields one by one"))
            }
            other => return Err(format!("line {line}: field '{name}': type '{other}' is not supported")),
        };
        let properties = self.properties()?;
        if self.next_is('=') {
            return Err(format!("line {line}: field '{name}': default values are not supported"));
        }
        Ok(Field { name, kind, nullable, properties, line })
    }
}

/// Properties of one field, falling back to those of the record. Remembers which were asked for,
/// so that the rest can be refused.
struct Settings<'a> {
    field: &'a [Property],
    record: &'a [Property],
    known: std::cell::RefCell<Vec<&'static str>>,
}

impl<'a> Settings<'a> {
    fn new(field: &'a [Property], record: &'a [Property]) -> Self {
        Self { field, record, known: Default::default() }
    }

    fn find(&self, name: &'static str) -> Option<&'a Property> {
        self.known.borrow_mut().push(name);
        self.field.iter().rev().chain(self.record.iter().rev()).find(|p| p.name == name)
    }

    fn value(&self, name: &'static str) -> Option<&'a str> {
        self.find(name).map(|p| p.value.as_deref().unwrap_or(""))
    }

    fn has(&self, name: &'static str) -> bool {
        self.find(name).is_some()
    }

    fn number(&self, name: &'static str) -> Result<Option<usize>, String> {
        let Some(p) = self.find(name) else { return Ok(None) };
        let n = p.value.as_deref().and_then(|v| v.parse().ok());
        n.map(Some).ok_or_else(|| format!("line {}: '{name}' needs a number", p.line))
    }

    /// Refuse properties nothing asked for.
    fn finish(&self, properties: &[Property]) -> Result<(), String> {
        let known = self.known.borrow();
        match properties.iter().find(|p| !known.contains(&p.name.as_str()) && !WITHOUT_EFFECT.contains(&p.name.as_str())) {
            Some(p) => Err(format!("line {}: property '{}' is not supported here", p.line, p.name)),
            None => Ok(()),
        }
    }
}

impl SchemaFile {
    pub fn column_names(&self) -> Vec<String> {
        self.fields.iter().map(|f| f.name.clone()).collect()
    }

    /// Read the file as fixed-width records.
    pub fn fixed(&self) -> Result<FixedFromSchema, String> {
        let r = Settings::new(&[], &self.record);
        let ebcdic = match r.value("charset") {
            Some(c) => Some(c.eq_ignore_ascii_case("ebcdic")),
            None if r.has("ebcdic") => Some(true),
            None if self.record.iter().any(|p| p.name == "ascii") => Some(false),
            None => None,
        };
        let record_end = if let Some(p) = r.find("record_delim").or(r.find("record_delim_string")) {
            match p.value.as_deref() {
                Some("\n" | "\r\n" | "newline") => RecordEnd::Newline,
                _ => return Err(format!("line {}: only newline is supported as the end of a fixed-width record", p.line)),
            }
        } else if let Some(kind) = r.value("record_format.type") {
            match (kind, r.value("record_format.format").map(str::to_ascii_lowercase).as_deref()) {
                ("implicit", _) => RecordEnd::None,
                ("varying", Some("v" | "vb")) => RecordEnd::Length,
                (k, f) => return Err(format!("record_format {k} {} is not supported", f.unwrap_or("without a format"))),
            }
        } else {
            RecordEnd::Auto
        };
        let length = match r.find("record_length") {
            Some(p) if p.value.as_deref() != Some("fixed") => r.number("record_length")?,
            _ => None,
        };
        let mut layout = FixedLayout::default();
        let mut next = 0;
        for f in &self.fields {
            let s = Settings::new(&f.properties, &self.record);
            let at = |m: String| format!("line {}: field '{}': {m}", f.line, f.name);
            for name in ["delim", "final_delim", "delim_string", "final_delim_string"] {
                if let Some(v) = s.value(name) {
                    if !matches!(v, "none" | "end") {
                        return Err(at("the fields are separated by a delimiter; read this file with format = \"csv\"".into()));
                    }
                }
            }
            if matches!(s.value("quote"), Some(q) if q != "none") {
                return Err(at("quotes need delimiters; read this file with format = \"csv\"".into()));
            }
            let (kind, natural) = f.fixed_kind(&s).map_err(&at)?;
            let len = s
                .number("width")?
                .or(natural)
                .ok_or_else(|| at("the length is not fixed; add width=N".into()))?;
            let start = match (s.number("position")?, s.number("skip")?) {
                (Some(p), _) => p,
                (None, skip) => next + skip.unwrap_or(0),
            };
            next = start + len;
            let null = f.null_rule(&s);
            if !s.has("drop") {
                let integer = matches!(f.kind, FieldKind::Integer { .. });
                layout.columns.push(FixedColumn { name: f.name.clone(), offset: start, len, kind, integer, null });
            }
            layout.record_len = layout.record_len.max(next);
            s.finish(&f.properties)?;
            r.known.borrow_mut().extend(s.known.borrow().iter());
        }
        r.finish(&self.record)?;
        if let Some(n) = length {
            if n < layout.record_len {
                return Err(format!("record_length={n} is shorter than the fields, which take {}", layout.record_len));
            }
            layout.record_len = n;
        }
        Ok(FixedFromSchema { layout, record_end, ebcdic })
    }

    /// Read the file as delimited text.
    pub fn delimited(&self) -> Result<CsvFromSchema, String> {
        let r = Settings::new(&[], &self.record);
        let delimiter = |s: &Settings, line: usize| -> Result<Option<u8>, String> {
            let Some(p) = s.find("delim_string").or(s.find("delim")) else { return Ok(Some(b',')) };
            single(p.value.as_deref().unwrap_or(""))
                .map_err(|m| format!("line {}: delimiter {m}", p.line.max(line)))
        };
        let common = delimiter(&r, 0)?.ok_or("the fields have no delimiter; read this file with format = \"fixed\"")?;
        let quote = match r.value("quote") {
            None | Some("double") => Some(b'"'),
            Some("single") => Some(b'\''),
            Some("none") => None,
            Some(q) => single(q).map_err(|m| format!("quote {m}"))?,
        };
        let record_end = match r.find("record_delim_string").or(r.find("record_delim")) {
            None => None,
            Some(p) => match p.value.as_deref().unwrap_or("") {
                "\n" | "\r\n" | "newline" => None,
                other => single(other).map_err(|m| format!("line {}: record delimiter {m}", p.line))?,
            },
        };
        let mut columns = Vec::with_capacity(self.fields.len());
        let last = self.fields.len() - 1;
        let final_delimiter = match r.find("final_delim_string").or(r.find("final_delim")) {
            None => false,
            Some(p) => match single(p.value.as_deref().unwrap_or("")) {
                Ok(None) => false,
                Ok(Some(d)) if d == common => true,
                _ => return Err(format!("line {}: final_delim differs from the delimiter", p.line)),
            },
        };
        for (i, f) in self.fields.iter().enumerate() {
            let s = Settings::new(&f.properties, &self.record);
            let at = |m: String| format!("line {}: field '{}': {m}", f.line, f.name);
            let own = delimiter(&s, f.line)?;
            if own != Some(common) && !(i == last && own.is_none()) {
                return Err(at("a delimiter of its own is not supported".into()));
            }
            if s.has("ebcdic") || s.value("charset").is_some_and(|c| c.eq_ignore_ascii_case("ebcdic")) {
                return Err(at("EBCDIC text with delimiters is not supported".into()));
            }
            if s.has("binary") || s.has("packed") || s.has("drop") {
                return Err(at("only text is supported in a delimited file".into()));
            }
            s.has("quote");
            s.has("width");
            let field_type = match f.kind {
                FieldKind::Text { .. } | FieldKind::Time => FieldType::String,
                FieldKind::Integer { .. } => FieldType::Int64,
                FieldKind::Decimal { digits, scale } => {
                    FieldType::Decimal { precision: digits as u8, scale: scale as i8 }
                }
                FieldKind::Date => FieldType::Date,
                FieldKind::Timestamp => FieldType::Timestamp,
            };
            s.has("time_format");
            let spec = ColumnSpec { name: f.name.clone(), field_type, nullable: f.nullable, pii: false };
            let pattern = f.pattern(&s).map_err(&at)?;
            let point = f.point(&s).map_err(&at)?;
            columns.push(CsvColumn { spec, null: f.null_rule(&s), pattern, point });
            s.finish(&f.properties)?;
            r.known.borrow_mut().extend(s.known.borrow().iter());
        }
        r.finish(&self.record)?;
        Ok(CsvFromSchema { columns, delimiter: common, quote, final_delimiter, record_end })
    }
}

/// One character given by itself or by name; `None` for "no delimiter".
fn single(v: &str) -> Result<Option<u8>, String> {
    Ok(Some(match v {
        "comma" => b',',
        "tab" => b'\t',
        "null" => 0,
        "none" | "end" => return Ok(None),
        v if v.len() == 1 => v.as_bytes()[0],
        v => return Err(format!("'{}' is not supported, only a single character", v.escape_debug())),
    }))
}

impl Field {
    fn null_rule(&self, s: &Settings) -> NullRule {
        match (s.value("null_field"), self.nullable, &self.kind) {
            (Some(v), true, _) => NullRule::Text(v.to_string()),
            (None, true, k) if !matches!(k, FieldKind::Text { .. } | FieldKind::Time) => NullRule::Blank,
            _ => NullRule::Never,
        }
    }

    fn point(&self, s: &Settings) -> Result<char, String> {
        match s.value("decimal_separator") {
            None | Some("period") => Ok('.'),
            Some("comma") => Ok(','),
            Some(v) if v.chars().count() == 1 => Ok(v.chars().next().unwrap_or('.')),
            Some(v) => Err(format!("decimal_separator '{v}' must be one character")),
        }
    }

    fn pattern(&self, s: &Settings) -> Result<Option<DatePattern>, String> {
        for name in ["julian", "midnight_seconds", "days_since"] {
            if s.has(name) {
                return Err(format!("{name} is not supported"));
            }
        }
        let (date, timestamp) = (s.value("date_format"), s.value("timestamp_format"));
        match self.kind {
            FieldKind::Date => DatePattern::from_datastage(date.unwrap_or("%yyyy-%mm-%dd")).map(Some),
            FieldKind::Timestamp => {
                DatePattern::from_datastage(timestamp.unwrap_or("%yyyy-%mm-%dd %hh:%nn:%ss")).map(Some)
            }
            _ => Ok(None),
        }
    }

    /// The kind and the length it takes unless `width` says otherwise.
    fn fixed_kind(&self, s: &Settings) -> Result<(FixedKind, Option<usize>), String> {
        // Ask for all of them first: a default on the record may not concern this field.
        let binary = s.has("binary");
        let (big, little) = (s.has("big_endian"), s.has("little_endian"));
        s.has("native_endian");
        let (packed, zoned) = (s.has("packed"), s.has("zoned") || s.has("overpunch"));
        let separate = s.find("separate");
        let place = s.value("sign_position").or(separate.and_then(|p| p.value.as_deref()));
        let leading = s.has("leading") || place == Some("leading");
        let trailing = s.has("trailing") || place == Some("trailing");
        let (signed, unsigned) = (s.has("signed"), s.has("unsigned"));
        s.has("time_format");
        let pattern = self.pattern(s)?;
        let point = self.point(s)?;
        let endian = || match (big, little) {
            (true, _) => Ok(false),
            (false, true) => Ok(true),
            _ => Err("add big_endian (mainframe) or little_endian to a binary number".to_string()),
        };
        Ok(match self.kind {
            FieldKind::Text { len } => (FixedKind::Text, len),
            FieldKind::Time => (FixedKind::Text, Some(8)),
            FieldKind::Integer { bytes, signed } if binary => {
                let digits = [3, 5, 10, 19][bytes.trailing_zeros() as usize];
                (FixedKind::Binary { digits, scale: 0, signed, little_endian: bytes > 1 && endian()? }, Some(bytes))
            }
            FieldKind::Integer { bytes, .. } => {
                let width = [4, 6, 11, 21][bytes.trailing_zeros() as usize];
                (FixedKind::Number { digits: 19, scale: 0, point }, Some(width))
            }
            FieldKind::Decimal { digits, scale } => {
                if separate.is_some() {
                    if !leading && !trailing {
                        return Err("add sign_position=leading or trailing to 'separate'".to_string());
                    }
                    let kind = FixedKind::Zoned { digits, scale, signed: true, leading, separate: true };
                    (kind, Some(digits + 1))
                } else if zoned {
                    let kind = FixedKind::Zoned { digits, scale, signed: signed || !unsigned, leading, separate: false };
                    (kind, Some(digits))
                } else if packed || binary {
                    (FixedKind::Packed { digits, scale, signed: signed || !unsigned }, Some(digits / 2 + 1))
                } else {
                    // Sign and point.
                    (FixedKind::Number { digits, scale, point }, Some(digits + 2))
                }
            }
            FieldKind::Date | FieldKind::Timestamp if binary => {
                return Err("binary dates are not supported".to_string());
            }
            FieldKind::Date | FieldKind::Timestamp => {
                let p = pattern.ok_or("no date format")?;
                let w = p.width();
                (if self.kind == FieldKind::Date { FixedKind::Date(p) } else { FixedKind::Timestamp(p) }, w)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_width_schema() {
        let f = parse_schema_file(
            "// customer extract\nrecord {record_delim='\\n', delim=none, charset=ebcdic, date_format='%yyyy%mm%dd'}\n(\n  \
             id: string[4];\n  amt: nullable decimal[9,2] {packed, null_field='-1'}; /* COMP-3 */\n  z: decimal[5,0] {zoned};\n  \
             d: date;\n  n: int32 {binary, big_endian, skip=2};\n  t: decimal[7,2];\n  x: string[max=9] {width=9, drop};\n)",
        )
        .unwrap()
        .fixed()
        .unwrap();
        assert_eq!((f.record_end, f.ebcdic), (RecordEnd::Newline, Some(true)));
        let at: Vec<_> = f.layout.columns.iter().map(|c| (c.name.as_str(), c.offset, c.len)).collect();
        assert_eq!(at, [("id", 0, 4), ("amt", 4, 5), ("z", 9, 5), ("d", 14, 8), ("n", 24, 4), ("t", 28, 9)]);
        assert_eq!(f.layout.record_len, 46);
        assert_eq!(f.layout.columns[1].null, NullRule::Text("-1".into()));
    }

    #[test]
    fn delimited_schema() {
        let f = parse_schema_file(
            "record {final_delim=end, record_delim='\\n', delim='|', quote=none, null_field='NULL'}\n(\n  \
             Id: int32;\n  name: nullable string[max=30];\n  d: nullable date {date_format='%dd/%mm/%yyyy'};\n  a: decimal[18,2] {decimal_separator=','}\n)",
        )
        .unwrap()
        .delimited()
        .unwrap();
        assert_eq!((f.delimiter, f.quote, f.final_delimiter), (b'|', None, false));
        assert_eq!(f.columns[1].null, NullRule::Text("NULL".into()));
        assert_eq!(f.columns[0].null, NullRule::Never);
        assert_eq!(f.columns[3].point, ',');
    }

    #[test]
    fn what_is_not_supported_names_its_line() {
        let fixed = |s: &str| parse_schema_file(s).and_then(|f| f.fixed().map(|_| ())).unwrap_err();
        for (src, expected) in [
            ("record\n(\n a: string[3];\n b[3]: int32;\n)", "line 4"),
            ("record\n(\n a: subrec ( x: int8; );\n)", "line 3"),
            ("record\n(\n a: string[3] {tagcase=1};\n)", "line 3: property 'tagcase'"),
            ("record {prefix=2}\n(\n a: string[3];\n)", "line 1: property 'prefix'"),
            ("record {delim=','}\n(\n a: string[3];\n)", "format = \"csv\""),
            ("record\n(\n a: string;\n)", "width=N"),
            ("record\n(\n a: int32 {binary};\n)", "big_endian"),
            ("record\n(\n a: string[3]\n b: string[3];\n)", "line 4: expected ';'"),
        ] {
            let e = fixed(src);
            assert!(e.contains(expected), "{src}: {e}");
        }
        let e = parse_schema_file("record {delim='||'} ( a: int32; )").unwrap().delimited().unwrap_err();
        assert!(e.contains("single character"), "{e}");
    }
}
