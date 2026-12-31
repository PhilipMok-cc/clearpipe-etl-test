//! Files that come in several pieces: `{part}` in the `name` of a format file, and `parts`, which
//! says when all of them are there.
//!
//! Pieces belong together when their names are the same but for `{part}`. They are loaded as one
//! file or not at all.

use std::collections::BTreeMap;

use toml_edit::Item;

use crate::format::{FileName, FormatFile};

/// The part of a name that tells the pieces apart.
pub(crate) const PART: &str = "part";

/// When a file is complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Parts {
    /// `parts = 3`
    Count(usize),
    /// `parts = ["HK", "KLN"]`
    Named(Vec<String>),
    /// `parts = "file.total"`: the name says how many there are.
    InName(String),
    /// `parts = "done"`: a last file says that all have been sent. [`FileName::marker`] names it.
    Done,
}

/// What the name of one piece says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Piece {
    /// The same for all pieces of a file, such as `cust_20261226_*.csv`.
    pub group: String,
    pub part: String,
}

impl Parts {
    /// Read the setting; `name` must agree with it.
    pub(crate) fn parse(item: Option<&Item>, name: Option<&FileName>) -> Result<Option<Self>, String> {
        let has_part = name.is_some_and(|n| n.has(PART));
        let Some(item) = item else {
            return match has_part {
                true => Err("{part} in 'name' needs 'parts', which says when all pieces are there: parts = 3, parts = [\"HK\", \"KLN\"], parts = \"file.total\" or parts = \"done\"".to_string()),
                false => Ok(None),
            };
        };
        if !has_part {
            return Err("'parts' is for a file that comes in several pieces; write {part} in 'name', such as \"cust_{biz_date}_{part}.csv\"".to_string());
        }
        let wrong = || "'parts' is a number of 2 or more, a list of names, \"file.<part of the name>\" or \"done\"".to_string();
        if let Some(n) = item.as_integer() {
            return usize::try_from(n).ok().filter(|n| *n >= 2).map(|n| Some(Self::Count(n))).ok_or_else(wrong);
        }
        if let Some(list) = item.as_array() {
            let names: Vec<String> = list.iter().map(|v| v.as_str().map(String::from)).collect::<Option<_>>().ok_or_else(wrong)?;
            if names.is_empty() || names.iter().any(String::is_empty) {
                return Err(wrong());
            }
            if let Some(n) = names.iter().enumerate().find(|(i, n)| names[..*i].contains(n)).map(|(_, n)| n) {
                return Err(format!("'parts' has '{n}' twice"));
            }
            return Ok(Some(Self::Named(names)));
        }
        match item.as_str().ok_or_else(wrong)? {
            "done" => Ok(Some(Self::Done)),
            t => {
                let n = t.strip_prefix("file.").ok_or_else(wrong)?;
                if n == PART || !name.is_some_and(|f| f.has(n)) {
                    return Err(format!("parts = \"{t}\": write {{{n}}} in 'name' too, such as \"cust_{{biz_date}}_{{part}}of{{{n}}}.csv\""));
                }
                Ok(Some(Self::InName(n.to_string())))
            }
        }
    }
}

impl FormatFile {
    /// Which piece `file` is; `None` when the format is for whole files or the name does not fit.
    pub fn piece(&self, file: &str) -> Option<Piece> {
        self.parts.as_ref()?;
        self.name.as_ref()?.piece(file)
    }

    /// The name of the file that says that all pieces have been sent, with `parts = "done"`.
    pub fn marker(&self, piece: &str) -> Option<String> {
        if self.parts != Some(Parts::Done) {
            return None;
        }
        self.name.as_ref()?.marker(piece)
    }

    /// What is still missing of the pieces in `files`, all of one group, for people. Nothing: the
    /// file is complete. `is_there` looks for the file that [`Self::marker`] names. An error means
    /// that waiting will not help.
    pub fn missing_pieces(&self, files: &[&str], is_there: impl Fn(&str) -> bool) -> Result<Vec<String>, String> {
        let (Some(parts), Some(name)) = (&self.parts, &self.name) else { return Ok(Vec::new()) };
        let mut here: BTreeMap<String, &str> = BTreeMap::new();
        for f in files {
            let piece = name.piece(f).ok_or_else(|| format!("'{f}' does not fit the name {}", name.text))?;
            if let Some(other) = here.insert(piece.part.clone(), f) {
                return Err(format!("'{other}' and '{f}' are both piece '{}'", piece.part));
            }
        }
        let Some(first) = files.first() else { return Ok(vec!["all pieces".to_string()]) };
        let total = match parts {
            Parts::Done => {
                let marker = name.marker(first).unwrap_or_default();
                return Ok(if is_there(&marker) { Vec::new() } else { vec![marker] });
            }
            Parts::Named(names) => {
                if let Some((p, f)) = here.iter().find(|(p, _)| !names.contains(p)) {
                    return Err(format!("'{f}' is piece '{p}', which is not in parts = [{}]", names.join(", ")));
                }
                return Ok(names.iter().filter(|n| !here.contains_key(*n)).cloned().collect());
            }
            Parts::Count(n) => *n,
            Parts::InName(p) => {
                let said = name.read(first).into_iter().flatten().find(|(n, _)| n == p).map(|(_, v)| v.text()).unwrap_or_default();
                said.parse().ok().filter(|n| *n > 0).ok_or_else(|| format!("'{first}': {{{p}}} should be the number of pieces, but is '{said}'"))?
            }
        };
        if here.len() > total {
            let all: Vec<_> = here.keys().map(String::as_str).collect();
            return Err(format!("there should be {total} pieces, but there are {}: {}", here.len(), all.join(", ")));
        }
        if here.len() == total {
            return Ok(Vec::new());
        }
        // With pieces numbered from 1 it is known which are missing.
        let numbers: Option<Vec<usize>> = here.keys().map(|p| p.parse().ok().filter(|n| (1..=total).contains(n))).collect();
        Ok(match numbers {
            Some(have) => (1..=total).filter(|n| !have.contains(n)).map(|n| n.to_string()).collect(),
            None => vec![format!("{} of {total} pieces", total - here.len())],
        })
    }
}
