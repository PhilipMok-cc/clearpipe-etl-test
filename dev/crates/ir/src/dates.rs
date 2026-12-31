//! Date and time patterns of text files, in the two notations people bring along: `yyyyMMdd` and
//! DataStage's `%yyyy%mm%dd`.

use std::fmt::Write;

use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Year,
    /// Two digits; the first year of the 100 they can mean.
    ShortYear(i32),
    Month(Zero),
    MonthName,
    Day(Zero),
    DayOfYear,
    Hour,
    Minute,
    Second,
    /// Up to this many digits after the seconds, with the point.
    Fraction { digits: usize, point: bool },
    Literal(char),
}

/// What stands in place of the leading zero of a month or day. Reading takes either of the last two
/// for the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Zero {
    Kept,
    Blank,
    Dropped,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatePattern {
    parts: Vec<Part>,
    text: String,
}

/// A date as people give it, `20261222` or `2026-12-22`, and in no other form, so that a day has one
/// name wherever it ends up.
pub fn parse_day(text: &str) -> Option<NaiveDate> {
    let form = if text.len() == 8 { "%Y%m%d" } else { "%Y-%m-%d" };
    NaiveDate::parse_from_str(text, form).ok().filter(|d| d.format(form).to_string() == text)
}

const MONTHS: [&str; 12] =
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];

impl DatePattern {
    /// `yyyy yy MM M MMM dd d DDD HH mm ss SSS`; anything else is literal, letters in `'…'`.
    pub fn from_letters(text: &str) -> Result<Self, String> {
        Self::checked(Self::letter_parts(text)?, text)
    }

    /// The same for a pattern that only writes, so that it may hold less than a date, as `yyyyMM` does.
    pub fn for_writing(text: &str) -> Result<Self, String> {
        Ok(Self { parts: Self::letter_parts(text)?, text: text.to_string() })
    }

    fn letter_parts(text: &str) -> Result<Vec<Part>, String> {
        let chars: Vec<char> = text.chars().collect();
        let mut parts = Vec::new();
        let mut i = 0;
        while i < chars.len() {
            let c = chars[i];
            if c == '\'' {
                let end = chars[i + 1..]
                    .iter()
                    .position(|&c| c == '\'')
                    .ok_or_else(|| format!("'{text}': a quote is not closed"))?;
                parts.extend(chars[i + 1..i + 1 + end].iter().map(|&c| Part::Literal(c)));
                i += end + 2;
                continue;
            }
            if !c.is_ascii_alphabetic() {
                parts.push(Part::Literal(c));
                i += 1;
                continue;
            }
            let n = chars[i..].iter().take_while(|&&x| x == c).count();
            parts.push(match (c, n) {
                ('y', 4) => Part::Year,
                ('y', 2) => Part::ShortYear(1950),
                ('M', 3) => Part::MonthName,
                ('M', 2) => Part::Month(Zero::Kept),
                ('M', 1) => Part::Month(Zero::Dropped),
                ('d', 2) => Part::Day(Zero::Kept),
                ('d', 1) => Part::Day(Zero::Dropped),
                ('D', 3) => Part::DayOfYear,
                ('H', 2) => Part::Hour,
                ('m', 2) => Part::Minute,
                ('s', 2) => Part::Second,
                ('S', 1..=9) => Part::Fraction { digits: n, point: false },
                _ => {
                    return Err(format!(
                        "'{}' in '{text}' is not known; use yyyy, yy, MM, dd, DDD, HH, mm, ss or SSS",
                        c.to_string().repeat(n)
                    ))
                }
            });
            i += n;
        }
        Ok(parts)
    }

    /// DataStage's format strings, such as `%yyyy-%mm-%dd %hh:%nn:%ss.6`.
    pub fn from_datastage(text: &str) -> Result<Self, String> {
        let mut parts = Vec::new();
        let mut rest = text;
        while let Some(c) = rest.chars().next() {
            rest = &rest[c.len_utf8()..];
            if c == '\\' {
                let e = rest.chars().next().ok_or_else(|| format!("'{text}' ends with a backslash"))?;
                rest = &rest[e.len_utf8()..];
                parts.push(Part::Literal(match e {
                    'n' => '\n',
                    't' => '\t',
                    other => other,
                }));
                continue;
            }
            if c != '%' {
                parts.push(Part::Literal(c));
                continue;
            }
            if let Some(r) = rest.strip_prefix('%') {
                parts.push(Part::Literal('%'));
                rest = r;
                continue;
            }
            // `%(m,s)` allows leading spaces, `%(ddd,v)` fewer digits.
            let (tag, options) = match rest.strip_prefix('(') {
                Some(r) => {
                    let (inside, after) =
                        r.split_once(')').ok_or_else(|| format!("'{text}': a bracket is not closed"))?;
                    rest = after;
                    let (t, o) = inside.split_once(',').unwrap_or((inside, ""));
                    (t.trim().to_string(), o.trim().to_string())
                }
                None => {
                    let digits = rest.chars().take_while(char::is_ascii_digit).count();
                    let first = rest[digits..].chars().next().unwrap_or(' ');
                    let n = rest[digits..].chars().take_while(|&x| x == first).count();
                    let tag = rest[..digits + n * first.len_utf8()].to_string();
                    rest = &rest[tag.len()..];
                    (tag, String::new())
                }
            };
            let zero = match options.as_str() {
                "" => Zero::Kept,
                "s" => Zero::Blank,
                "v" => Zero::Dropped,
                _ => return Err(format!("option '{options}' in '{text}' is not supported")),
            };
            let short = zero != Zero::Kept;
            let part = match tag.as_str() {
                "yyyy" => Part::Year,
                "yy" => Part::ShortYear(1900),
                "mm" => Part::Month(zero),
                "m" => Part::Month(if short { zero } else { Zero::Dropped }),
                "mmm" => Part::MonthName,
                "dd" => Part::Day(zero),
                "d" => Part::Day(if short { zero } else { Zero::Dropped }),
                "ddd" if !short => Part::DayOfYear,
                "hh" if !short => Part::Hour,
                "nn" if !short => Part::Minute,
                "ss" if !short => Part::Second,
                t if t.len() == 6 && t.ends_with("yy") => match t[..4].parse() {
                    Ok(from) => Part::ShortYear(from),
                    Err(_) => return Err(format!("'%{t}' in '{text}' is not known")),
                },
                other => return Err(format!("'%{other}' in '{text}' is not supported")),
            };
            let seconds = part == Part::Second;
            parts.push(part);
            // `%ss.3`: three digits of a second.
            let b = rest.as_bytes();
            if seconds && b.first() == Some(&b'.') && b.get(1).is_some_and(u8::is_ascii_digit) {
                let digits = (b[1] - b'0') as usize;
                if digits > 0 {
                    parts.push(Part::Fraction { digits, point: true });
                }
                rest = &rest[2..];
            }
        }
        Self::checked(parts, text)
    }

    fn checked(parts: Vec<Part>, text: &str) -> Result<Self, String> {
        let has = |f: fn(&Part) -> bool| parts.iter().filter(|p| f(p)).count();
        let year = has(|p| matches!(p, Part::Year | Part::ShortYear(_)));
        let month = has(|p| matches!(p, Part::Month(_) | Part::MonthName));
        let day = has(|p| matches!(p, Part::Day(_)));
        let of_year = has(|p| matches!(p, Part::DayOfYear));
        if year != 1 || !matches!((month, day, of_year), (1, 1, 0) | (0, 0, 1)) {
            return Err(format!("'{text}' must hold a year, a month and a day"));
        }
        Ok(Self { parts, text: text.to_string() })
    }

    /// In the notation of [`Self::from_letters`], which reads the same texts, unless it has something that notation lacks.
    pub fn letters(&self) -> Option<String> {
        let mut out = String::new();
        for p in &self.parts {
            match p {
                Part::Year => out += "yyyy",
                Part::ShortYear(1950) => out += "yy",
                Part::Month(Zero::Kept) => out += "MM",
                Part::Month(_) => out += "M",
                Part::MonthName => out += "MMM",
                Part::Day(Zero::Kept) => out += "dd",
                Part::Day(_) => out += "d",
                Part::DayOfYear => out += "DDD",
                Part::Hour => out += "HH",
                Part::Minute => out += "mm",
                Part::Second => out += "ss",
                Part::Fraction { digits, point } => {
                    if *point {
                        out.push('.');
                    }
                    out += &"S".repeat(*digits);
                }
                Part::Literal(c) if c.is_ascii_alphabetic() => out += &format!("'{c}'"),
                Part::Literal('\'') => return None,
                Part::Literal(c) => out.push(*c),
                Part::ShortYear(_) => return None,
            }
        }
        // Neighbours of the same letter would be read as one.
        Self::from_letters(&out).ok().filter(|p| p.parts.len() >= self.parts.len()).map(|_| out)
    }

    /// The number of characters, when it is always the same.
    pub fn width(&self) -> Option<usize> {
        self.parts
            .iter()
            .map(|p| match p {
                Part::Year => Some(4),
                Part::Month(Zero::Dropped) | Part::Day(Zero::Dropped) => None,
                Part::MonthName | Part::DayOfYear => Some(3),
                Part::Fraction { digits, point } => Some(digits + *point as usize),
                Part::Literal(_) => Some(1),
                _ => Some(2),
            })
            .sum()
    }

    pub fn has_time(&self) -> bool {
        self.parts.iter().any(|p| matches!(p, Part::Hour | Part::Minute | Part::Second))
    }

    pub fn parse(&self, s: &str) -> Option<NaiveDateTime> {
        let mut b = s.as_bytes();
        let (mut y, mut m, mut d, mut doy) = (0i32, 0u32, 0u32, None);
        let (mut hh, mut mi, mut ss, mut ns) = (0u32, 0u32, 0u32, 0u32);
        for p in &self.parts {
            match p {
                Part::Year => y = digits(&mut b, 4, false)? as i32,
                Part::ShortYear(from) => {
                    let v = digits(&mut b, 2, false)? as i32;
                    y = from + (v - from).rem_euclid(100);
                }
                Part::Month(z) => m = digits(&mut b, 2, *z != Zero::Kept)?,
                Part::Day(z) => d = digits(&mut b, 2, *z != Zero::Kept)?,
                Part::MonthName => {
                    let name = std::str::from_utf8(b.get(..3)?).ok()?.to_ascii_lowercase();
                    m = MONTHS.iter().position(|x| *x == name)? as u32 + 1;
                    b = &b[3..];
                }
                Part::DayOfYear => doy = Some(digits(&mut b, 3, false)?),
                Part::Hour => hh = digits(&mut b, 2, false)?,
                Part::Minute => mi = digits(&mut b, 2, false)?,
                Part::Second => ss = digits(&mut b, 2, false)?,
                Part::Fraction { digits: n, point } => {
                    if *point {
                        b = b.strip_prefix(b".")?;
                    }
                    ns = digits(&mut b, *n, false)? * 10u32.pow(9 - *n as u32);
                }
                Part::Literal(c) => {
                    let mut buf = [0; 4];
                    b = b.strip_prefix(c.encode_utf8(&mut buf).as_bytes())?;
                }
            }
        }
        if !b.is_empty() {
            return None;
        }
        let date = match doy {
            Some(n) => NaiveDate::from_yo_opt(y, n)?,
            None => NaiveDate::from_ymd_opt(y, m, d)?,
        };
        Some(date.and_time(NaiveTime::from_hms_nano_opt(hh, mi, ss, ns)?))
    }

    /// Add `t` to `out`. `false` if the pattern cannot hold all of it, such as a time of day in
    /// `yyyyMMdd` or a year outside the 100 that `yy` can mean; `out` is then of no use.
    #[must_use]
    pub fn write(&self, t: NaiveDateTime, out: &mut String) -> bool {
        let start = out.len();
        self.put(t, out);
        self.parse(&out[start..]) == Some(t)
    }

    /// Only what the pattern asks for, such as the month in `yyyyMM`.
    pub fn text_of(&self, t: NaiveDateTime) -> String {
        let mut out = String::new();
        self.put(t, &mut out);
        out
    }

    fn put(&self, t: NaiveDateTime, out: &mut String) {
        let two = |zero: &Zero, n: u32, out: &mut String| match zero {
            Zero::Kept => write!(out, "{n:02}"),
            Zero::Blank => write!(out, "{n:2}"),
            Zero::Dropped => write!(out, "{n}"),
        };
        for p in &self.parts {
            // Writing to a string cannot fail.
            let _ = match p {
                Part::Year => write!(out, "{:04}", t.year()),
                Part::ShortYear(_) => write!(out, "{:02}", t.year().rem_euclid(100)),
                Part::Month(z) => two(z, t.month(), out),
                Part::Day(z) => two(z, t.day(), out),
                Part::MonthName => {
                    let name = MONTHS[t.month0() as usize];
                    write!(out, "{}{}", name[..1].to_ascii_uppercase(), &name[1..])
                }
                Part::DayOfYear => write!(out, "{:03}", t.ordinal()),
                Part::Hour => write!(out, "{:02}", t.hour()),
                Part::Minute => write!(out, "{:02}", t.minute()),
                Part::Second => write!(out, "{:02}", t.second()),
                Part::Fraction { digits, point } => {
                    let n = t.nanosecond() % 1_000_000_000 / 10u32.pow(9 - *digits as u32);
                    write!(out, "{}{n:0width$}", if *point { "." } else { "" }, width = *digits)
                }
                Part::Literal(c) => write!(out, "{c}"),
            };
        }
    }
}

impl std::fmt::Display for DatePattern {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

/// Take exactly `n` digits, or with `short` one to `n` digits after optional spaces.
fn digits(b: &mut &[u8], n: usize, short: bool) -> Option<u32> {
    let mut left = n;
    if short {
        while left > 1 && b.first() == Some(&b' ') {
            *b = &b[1..];
            left -= 1;
        }
    }
    let found = b.iter().take(left).take_while(|c| c.is_ascii_digit()).count();
    if found == 0 || (!short && found != n) {
        return None;
    }
    let v = b[..found].iter().fold(0u32, |v, c| v * 10 + (c - b'0') as u32);
    *b = &b[found..];
    Some(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_notations_read_dates() {
        let day = |p: Result<DatePattern, String>, s: &str| p.unwrap().parse(s).map(|d| d.to_string());
        let (l, d) = (DatePattern::from_letters, DatePattern::from_datastage);
        assert_eq!(day(l("yyyyMMdd"), "20261224").unwrap(), "2026-12-24 00:00:00");
        assert_eq!(day(l("yyMMdd"), "490101").unwrap(), "2049-01-01 00:00:00");
        assert_eq!(day(l("yyMMdd"), "500101").unwrap(), "1950-01-01 00:00:00");
        assert_eq!(day(l("yyyyDDD"), "2026365").unwrap(), "2026-12-31 00:00:00");
        assert_eq!(day(l("dd-MMM-yyyy HH:mm:ss.SSS"), "24-Dec-2026 01:02:03.450").unwrap(), "2026-12-24 01:02:03.450");
        assert_eq!(day(d("%yyyy-%mm-%dd %hh:%nn:%ss.3"), "2026-12-24 01:02:03.450").unwrap(), "2026-12-24 01:02:03.450");
        assert_eq!(day(d("%1930yy%mm%dd"), "300101").unwrap(), "1930-01-01 00:00:00");
        assert_eq!(day(d("%1930yy%mm%dd"), "290101").unwrap(), "2029-01-01 00:00:00");
        assert_eq!(day(d("%(d,s)/%(m,s)/%yyyy"), " 1/ 2/2026").unwrap(), "2026-02-01 00:00:00");
        for bad in ["20261324", "2026122", "202612240", "2026 224"] {
            assert_eq!(day(l("yyyyMMdd"), bad), None, "{bad}");
        }
        assert!(l("yyyyMM").is_err() && l("yyyymmdd").is_err() && d("%yyyy%qq%dd").is_err());
        assert_eq!(l("yyyyMMdd").unwrap().width(), Some(8));
        assert_eq!(d("%d/%m/%yyyy").unwrap().width(), None);
    }

    #[test]
    fn dates_are_written_whole_or_not_at_all() {
        let (l, d) = (DatePattern::from_letters, DatePattern::from_datastage);
        let put = |p: Result<DatePattern, String>, t: &str| {
            let mut s = String::from("x");
            let t = NaiveDateTime::parse_from_str(t, "%Y-%m-%d %H:%M:%S%.f").unwrap();
            p.unwrap().write(t, &mut s).then(|| s[1..].to_string())
        };
        let (day, time) = ("2026-02-01 00:00:00", "2026-02-01 03:04:05.678");
        assert_eq!(put(l("yyyyMMdd"), day).unwrap(), "20260201");
        assert_eq!(put(l("d/M/yy"), day).unwrap(), "1/2/26");
        assert_eq!(put(d("%(d,s)/%(m,s)/%yyyy"), day).unwrap(), " 1/ 2/2026");
        assert_eq!(put(d("%(d,v)/%(m,v)/%yyyy"), day).unwrap(), "1/2/2026");
        assert_eq!(put(l("dd-MMM-yyyy"), day).unwrap(), "01-Feb-2026");
        assert_eq!(put(l("yyyyDDD"), day).unwrap(), "2026032");
        assert_eq!(put(l("yyyy-MM-dd HH:mm:ss.SSS"), time).unwrap(), "2026-02-01 03:04:05.678");
        assert_eq!(put(d("%yyyy-%mm-%dd %hh:%nn:%ss.6"), time).unwrap(), "2026-02-01 03:04:05.678000");
        for (p, t) in [("yyyyMMdd", time), ("yyyy-MM-dd HH:mm:ss", time), ("yyMMdd", "2050-01-01 00:00:00")] {
            assert_eq!(put(l(p), t), None, "{p}");
        }
    }
}
