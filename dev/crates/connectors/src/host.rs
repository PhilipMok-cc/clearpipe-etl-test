//! Mainframe code pages. Each byte is a character, except between shift-out (0x0E) and shift-in
//! (0x0F), where every two bytes are one: Chinese, Japanese or Korean.
//!
//! The tables are the text files in `host/`: a first code and the characters from there on, or
//! `4C41+3 E000` for a run of three that cannot be shown. What a table lacks is an error, in both
//! directions.

use std::collections::HashMap;
use std::sync::OnceLock;

const SHIFT_OUT: u8 = 0x0E;
const SHIFT_IN: u8 = 0x0F;

struct Info {
    name: &'static str,
    /// Empty: the Latin-1 characters of `CP037`.
    table: &'static str,
    /// The page whose double-byte characters go with the single bytes.
    double: &'static str,
}

macro_rules! page {
    ($n:literal) => {
        Info { name: concat!("cp", $n), table: include_str!(concat!("host/", $n, ".txt")), double: concat!("cp", $n) }
    };
}

static PAGES: [Info; 12] = [
    // These two have no double-byte characters of their own; Traditional Chinese is the default.
    Info { name: "cp037", table: "", double: "cp937" },
    Info { name: "cp1140", table: "", double: "cp1371" },
    page!("937"),
    page!("1371"),
    page!("935"),
    page!("1388"),
    page!("930"),
    page!("939"),
    page!("1390"),
    page!("1399"),
    page!("933"),
    page!("1364"),
];

/// A mainframe code page, as an index into `PAGES`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostPage(u8);

struct Single {
    read: [Option<char>; 256],
    write: HashMap<char, u8>,
}

#[derive(Default, Clone)]
struct Double {
    /// By code. `\0` where there is no character.
    read: Vec<char>,
    write: HashMap<char, u16>,
    /// Codes that stand for two characters, a letter and its mark.
    pairs: Vec<(u16, String)>,
}

impl HostPage {
    pub const CP037: Self = Self(0);

    pub fn find(name: &str) -> Option<Self> {
        let name = match name {
            "ebcdic" => "cp037".to_string(),
            n => n.replacen("ibm", "cp", 1),
        };
        PAGES.iter().position(|p| p.name == name).map(|i| Self(i as u8))
    }

    pub fn name(self) -> &'static str {
        PAGES[self.0 as usize].name
    }

    fn single(self) -> &'static Single {
        static TABLES: [OnceLock<Single>; PAGES.len()] = [const { OnceLock::new() }; PAGES.len()];
        TABLES[self.0 as usize].get_or_init(|| {
            let mut read = [None; 256];
            let info = &PAGES[self.0 as usize];
            if info.table.is_empty() {
                for (i, c) in CP037.iter().enumerate() {
                    read[i] = Some(*c as char);
                }
                if info.name == "cp1140" {
                    read[0x9F] = Some('€');
                }
                // They change the meaning of what follows, so they are not characters.
                (read[SHIFT_OUT as usize], read[SHIFT_IN as usize]) = (None, None);
            }
            for (code, _, text) in entries(info.table).filter(|e| e.1 == 2) {
                read[code as usize] = text.chars().next();
            }
            let write = read.iter().enumerate().filter_map(|(i, c)| Some(((*c)?, i as u8))).collect();
            Single { read, write }
        })
    }

    fn double(self) -> &'static Double {
        static TABLES: [OnceLock<Double>; PAGES.len()] = [const { OnceLock::new() }; PAGES.len()];
        let info = &PAGES[self.0 as usize];
        if info.name != info.double {
            return Self::find(info.double).expect("in PAGES").double();
        }
        TABLES[self.0 as usize].get_or_init(|| {
            let base = info.table.lines().find_map(|l| l.strip_prefix("base "));
            let mut t = match base {
                Some(n) => Self::find(&format!("cp{n}")).expect("in PAGES").double().clone(),
                None => Double { read: vec!['\0'; 1 << 16], ..Double::default() },
            };
            for (code, _, text) in entries(info.table).filter(|e| e.1 == 4) {
                let mut chars = text.chars();
                match (chars.next(), chars.next()) {
                    (Some(c), None) => {
                        let before = std::mem::replace(&mut t.read[code as usize], c);
                        if t.write.get(&before) == Some(&code) {
                            t.write.remove(&before);
                        }
                        t.write.entry(c).or_insert(code);
                    }
                    _ => t.pairs.push((code, text)),
                }
            }
            // Some characters have two codes; these are the ones to write.
            let chosen = info.table.lines().filter_map(|l| l.strip_prefix("write ")).flat_map(str::split_whitespace);
            for code in chosen.map(|c| u16::from_str_radix(c, 16).expect("a code")) {
                t.write.insert(t.read[code as usize], code);
            }
            t
        })
    }

    /// The byte of a single-byte character.
    pub fn byte(self, c: char) -> Option<u8> {
        self.single().write.get(&c).copied()
    }

    /// Text with shifts in it. Padding stays.
    pub fn decode(self, bytes: &[u8]) -> Result<String, String> {
        // Programs that keep the shifts in fields of their own are common.
        if let [b @ (SHIFT_OUT | SHIFT_IN), rest @ ..] = bytes {
            if rest.iter().all(|&b| b == 0x40) {
                return Ok((*b as char).to_string());
            }
        }
        let single = self.single();
        let mut out = String::with_capacity(bytes.len() * 3 / 2);
        let mut rest = bytes;
        while let Some((&b, after)) = rest.split_first() {
            rest = after;
            if let Some(c) = single.read[b as usize] {
                out.push(c);
            } else if b == SHIFT_OUT {
                let end = rest.chunks(2).position(|c| c[0] == SHIFT_IN).map(|i| i * 2).ok_or(
                    "double-byte text begins (0x0E) but does not end (0x0F); is the field cut off, or are its position and length wrong?",
                )?;
                self.decode_double(&rest[..end], &mut out)?;
                rest = &rest[end + 1..];
            } else if b == SHIFT_IN {
                return Err("double-byte text ends (0x0F) but did not begin (0x0E); are the field's position and length right?".into());
            } else {
                return Err(format!("byte 0x{b:02X} does not exist in {}", self.name()));
            }
        }
        Ok(out)
    }

    /// Double-byte text without shifts, as in PIC G.
    pub fn decode_double(self, bytes: &[u8], out: &mut String) -> Result<(), String> {
        let t = self.double();
        for pair in bytes.chunks(2) {
            let &[a, b] = pair else { return Err("double-byte text has an odd number of bytes".into()) };
            let code = u16::from_be_bytes([a, b]);
            match t.read[code as usize] {
                '\0' if code == 0 => out.push('\0'),
                '\0' => match t.pairs.iter().find(|(c, _)| *c == code) {
                    Some((_, text)) => out.push_str(text),
                    None => {
                        let shift = matches!(a, SHIFT_OUT | SHIFT_IN) || matches!(b, SHIFT_OUT | SHIFT_IN);
                        let hint = if shift { "; a PIC G field has no 0x0E and 0x0F, use PIC X" } else { "" };
                        return Err(format!("double-byte code 0x{code:04X} does not exist in {}{hint}", PAGES[self.0 as usize].double));
                    }
                },
                c => out.push(c),
            }
        }
        Ok(())
    }

    /// The code of the character `text` starts with, and how many bytes of `text` it stands for.
    fn double_code(self, text: &str, c: char) -> Option<(u16, usize)> {
        let t = self.double();
        let pair = t.pairs.iter().find(|(_, p)| text.starts_with(p.as_str()));
        pair.map(|(code, p)| (*code, p.len())).or_else(|| t.write.get(&c).map(|code| (*code, c.len_utf8())))
    }

    /// Add `text` with the shifts it needs. The first character that does not exist is the error.
    pub fn encode(self, text: &str, out: &mut Vec<u8>) -> Result<(), char> {
        if let "\x0E" | "\x0F" = text {
            out.extend_from_slice(text.as_bytes());
            return Ok(());
        }
        let single = self.single();
        let mut shifted = false;
        let mut rest = text;
        while let Some(c) = rest.chars().next() {
            if let Some(b) = single.write.get(&c) {
                if shifted {
                    out.push(SHIFT_IN);
                    shifted = false;
                }
                out.push(*b);
                rest = &rest[c.len_utf8()..];
            } else {
                let (code, len) = self.double_code(rest, c).ok_or(c)?;
                if !shifted {
                    out.push(SHIFT_OUT);
                    shifted = true;
                }
                out.extend(code.to_be_bytes());
                rest = &rest[len..];
            }
        }
        if shifted {
            out.push(SHIFT_IN);
        }
        Ok(())
    }

    /// Add `text` as double bytes without shifts.
    pub fn encode_double(self, text: &str, out: &mut Vec<u8>) -> Result<(), String> {
        let mut rest = text;
        while let Some(c) = rest.chars().next() {
            let (code, len) = match self.double_code(rest, c) {
                Some(found) => found,
                None if c == '\0' => (0, 1),
                None if self.single().write.contains_key(&c) => {
                    return Err(format!("'{c}' is a single-byte character, and the field holds double-byte characters only"));
                }
                None => return Err(format!("'{c}' (U+{:04X}) does not exist in {}", c as u32, PAGES[self.0 as usize].double)),
            };
            out.extend(code.to_be_bytes());
            rest = &rest[len..];
        }
        Ok(())
    }
}

/// `(code, digits in the code, characters)` of a table.
fn entries(table: &'static str) -> impl Iterator<Item = (u16, usize, String)> {
    table.split('\n').flat_map(|line| {
        let mut out = Vec::new();
        let digits = line.bytes().take_while(u8::is_ascii_hexdigit).count();
        let sep = line.as_bytes().get(digits);
        if !matches!(digits, 2 | 4) || !matches!(sep, Some(b' ' | b'+' | b'=')) {
            return out;
        }
        let code = u16::from_str_radix(&line[..digits], 16).expect("hexadecimal digits");
        let text = &line[digits + 1..];
        match sep {
            Some(b'=') => out.push((code, digits, text.to_string())),
            Some(b'+') => {
                let (n, first) = text.split_once(' ').expect("a count and a character");
                let first = u32::from_str_radix(first, 16).expect("a character");
                for i in 0..n.parse().expect("a count") {
                    out.push((code + i, digits, char::from_u32(first + i as u32).expect("a character").to_string()));
                }
            }
            _ => out.extend(text.chars().enumerate().map(|(i, c)| (code + i as u16, digits, c.to_string()))),
        }
        out
    })
}

/// Code page 037 as Latin-1 code points.
#[rustfmt::skip]
static CP037: [u8; 256] = [
    0x00, 0x01, 0x02, 0x03, 0x9C, 0x09, 0x86, 0x7F, 0x97, 0x8D, 0x8E, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F,
    0x10, 0x11, 0x12, 0x13, 0x9D, 0x85, 0x08, 0x87, 0x18, 0x19, 0x92, 0x8F, 0x1C, 0x1D, 0x1E, 0x1F,
    0x80, 0x81, 0x82, 0x83, 0x84, 0x0A, 0x17, 0x1B, 0x88, 0x89, 0x8A, 0x8B, 0x8C, 0x05, 0x06, 0x07,
    0x90, 0x91, 0x16, 0x93, 0x94, 0x95, 0x96, 0x04, 0x98, 0x99, 0x9A, 0x9B, 0x14, 0x15, 0x9E, 0x1A,
    0x20, 0xA0, 0xE2, 0xE4, 0xE0, 0xE1, 0xE3, 0xE5, 0xE7, 0xF1, 0xA2, 0x2E, 0x3C, 0x28, 0x2B, 0x7C,
    0x26, 0xE9, 0xEA, 0xEB, 0xE8, 0xED, 0xEE, 0xEF, 0xEC, 0xDF, 0x21, 0x24, 0x2A, 0x29, 0x3B, 0xAC,
    0x2D, 0x2F, 0xC2, 0xC4, 0xC0, 0xC1, 0xC3, 0xC5, 0xC7, 0xD1, 0xA6, 0x2C, 0x25, 0x5F, 0x3E, 0x3F,
    0xF8, 0xC9, 0xCA, 0xCB, 0xC8, 0xCD, 0xCE, 0xCF, 0xCC, 0x60, 0x3A, 0x23, 0x40, 0x27, 0x3D, 0x22,
    0xD8, 0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68, 0x69, 0xAB, 0xBB, 0xF0, 0xFD, 0xFE, 0xB1,
    0xB0, 0x6A, 0x6B, 0x6C, 0x6D, 0x6E, 0x6F, 0x70, 0x71, 0x72, 0xAA, 0xBA, 0xE6, 0xB8, 0xC6, 0xA4,
    0xB5, 0x7E, 0x73, 0x74, 0x75, 0x76, 0x77, 0x78, 0x79, 0x7A, 0xA1, 0xBF, 0xD0, 0xDD, 0xDE, 0xAE,
    0x5E, 0xA3, 0xA5, 0xB7, 0xA9, 0xA7, 0xB6, 0xBC, 0xBD, 0xBE, 0x5B, 0x5D, 0xAF, 0xA8, 0xB4, 0xD7,
    0x7B, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0xAD, 0xF4, 0xF6, 0xF2, 0xF3, 0xF5,
    0x7D, 0x4A, 0x4B, 0x4C, 0x4D, 0x4E, 0x4F, 0x50, 0x51, 0x52, 0xB9, 0xFB, 0xFC, 0xF9, 0xFA, 0xFF,
    0x5C, 0xF7, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5A, 0xB2, 0xD4, 0xD6, 0xD2, 0xD3, 0xD5,
    0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0xB3, 0xDB, 0xDC, 0xD9, 0xDA, 0x9F,
];

#[cfg(test)]
mod tests {
    use super::*;

    fn pages() -> impl Iterator<Item = HostPage> {
        (0..PAGES.len() as u8).map(HostPage)
    }

    #[test]
    fn every_character_comes_back_as_it_was() {
        for p in pages() {
            assert!(ir::output::is_ebcdic(p.name()) && HostPage::find(p.name()) == Some(p));
            let t = p.double();
            let mut double = 0;
            for code in 0..=u16::MAX {
                let mut text = String::new();
                if code != 0 && p.decode_double(&code.to_be_bytes(), &mut text).is_ok() {
                    double += 1;
                    let mut back = Vec::new();
                    p.encode_double(&text, &mut back).unwrap();
                    let mut again = String::new();
                    p.decode_double(&back, &mut again).unwrap();
                    assert_eq!(text, again, "{} {code:04X}", p.name());
                }
            }
            assert!(double > 9000 && t.write.len() > 9000, "{} has {double}", p.name());
            for b in (0..=255).filter(|b| !matches!(b, 0x0E | 0x0F)) {
                if let Ok(text) = p.decode(&[b]) {
                    let mut back = Vec::new();
                    p.encode(&text, &mut back).unwrap();
                    assert_eq!(p.decode(&back).unwrap(), text, "{} {b:02X}", p.name());
                }
            }
        }
    }

    #[test]
    fn shifts_stand_around_double_byte_text() {
        let p = HostPage::find("cp937").unwrap();
        let mut out = Vec::new();
        p.encode("A中文1", &mut out).unwrap();
        assert_eq!(out, [0xC1, 0x0E, 0x4C, 0x84, 0x4C, 0xC5, 0x0F, 0xF1]);
        assert_eq!(p.decode(&out).unwrap(), "A中文1");
        assert_eq!(p.decode(&[0x0E, 0x0F, 0x40]).unwrap(), " ");
        assert_eq!(p.decode(&[0x0E]).unwrap(), "\x0E");
        for bad in [&[0xC1, 0x0E, 0x4C, 0x84][..], &[0x0E, 0x4C, 0x0F], &[0xC1, 0x0F], &[0x51], &[0x0E, 0xFE, 0xFE, 0x0F]] {
            assert!(p.decode(bad).is_err(), "{bad:02X?}");
        }
        assert_eq!(p.encode("中é", &mut out), Err('é'));
    }
}
