use toml_edit::DocumentMut;

use crate::table::{parse_markdown_table, MarkdownTable};
use crate::PipeMdError;

/// Supported `~~~~toml <kind>` fenced block kinds in a `.pipe.md` document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockKind {
    Pipeline,
    Node,
    Test,
    Fn,
    Sequence,
    /// Of a format file.
    Format,
}

impl BlockKind {
    pub fn from_tag(tag: &str) -> Option<Self> {
        match tag {
            "pipeline" => Some(Self::Pipeline),
            "node" => Some(Self::Node),
            "test" => Some(Self::Test),
            "fn" => Some(Self::Fn),
            "sequence" => Some(Self::Sequence),
            "format" => Some(Self::Format),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pipeline => "pipeline",
            Self::Node => "node",
            Self::Test => "test",
            Self::Fn => "fn",
            Self::Sequence => "sequence",
            Self::Format => "format",
        }
    }
}

/// Supported native GFM Markdown heading anchor kinds bound to tables outside code fences.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableAnchorKind {
    Mapping,
    Transitions,
    Cases,
    Input,
    Expect,
    /// Of a format file, where the key is the kind of record, or empty.
    Columns,
}

impl TableAnchorKind {
    pub fn from_label(label: &str) -> Option<Self> {
        match label.trim().to_ascii_lowercase().as_str() {
            "mapping" => Some(Self::Mapping),
            "transitions" => Some(Self::Transitions),
            "cases" => Some(Self::Cases),
            "input" => Some(Self::Input),
            "expect" => Some(Self::Expect),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Mapping => "Mapping",
            Self::Transitions => "Transitions",
            Self::Cases => "Cases",
            Self::Input => "Input",
            Self::Expect => "Expect",
            Self::Columns => "Columns",
        }
    }
}

/// Byte span (half-open `[start, end)`) and 1-indexed start line in the original document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub start: usize,
    pub end: usize,
    pub start_line: usize,
}

/// One parsed `~~~~toml <kind>` block with both raw text and format-preserving `DocumentMut`.
#[derive(Debug, Clone)]
pub struct TomlBlock {
    pub kind: BlockKind,
    pub span: Span,
    pub body_span: Span,
    pub raw_toml: String,
    pub doc: DocumentMut,
}

impl TomlBlock {
    pub fn id(&self) -> Option<&str> {
        self.doc.get("id").and_then(|v| v.as_str())
    }

    pub fn name(&self) -> Option<&str> {
        self.doc.get("name").and_then(|v| v.as_str())
    }
}

/// Native GFM Markdown table anchored by a heading like ``#### Mapping: `tr_map.valid` ``.
#[derive(Debug, Clone)]
pub struct AnchoredTable {
    pub kind: TableAnchorKind,
    pub key: String,
    pub span: Span,
    pub table: MarkdownTable,
}

/// Lossless `.pipe.md` document preserving original Markdown text alongside parsed TOML blocks
/// and anchored native GFM Markdown tables.
#[derive(Debug, Clone)]
pub struct PipeDocument {
    pub raw: String,
    pub frontmatter: Option<(Span, Span, DocumentMut)>,
    pub blocks: Vec<TomlBlock>,
    pub tables: Vec<AnchoredTable>,
}

impl PipeDocument {
    pub fn blocks_of_kind(&self, kind: BlockKind) -> impl Iterator<Item = &TomlBlock> {
        self.blocks.iter().filter(move |b| b.kind == kind)
    }

    pub fn find_node(&self, node_id: &str) -> Option<&TomlBlock> {
        self.blocks
            .iter()
            .find(|b| b.kind == BlockKind::Node && b.id() == Some(node_id))
    }

    /// Return pipeline metadata TOML doc from a `~~~~toml pipeline` block if present,
    /// otherwise fall back to legacy leading `+++ ... +++` frontmatter.
    pub fn pipeline_meta(&self) -> Option<&DocumentMut> {
        self.blocks
            .iter()
            .find(|b| b.kind == BlockKind::Pipeline)
            .map(|b| &b.doc)
            .or_else(|| self.frontmatter.as_ref().map(|(_, _, doc)| doc))
    }

    /// Find an anchored native Markdown table by kind and exact key (e.g. `("tr_map.valid")`).
    pub fn find_table(&self, kind: TableAnchorKind, key: &str) -> Option<&AnchoredTable> {
        self.tables
            .iter()
            .find(|t| t.kind == kind && t.key == key)
    }

    /// Find all anchored tables of `kind` whose key starts with `prefix` (e.g. `"tc_tr_map."`),
    /// returning `(suffix_after_prefix, &AnchoredTable)`.
    pub fn tables_with_prefix<'a>(
        &'a self,
        kind: TableAnchorKind,
        prefix: &'a str,
    ) -> Vec<(&'a str, &'a AnchoredTable)> {
        self.tables
            .iter()
            .filter_map(|t| {
                if t.kind == kind {
                    t.key.strip_prefix(prefix).map(|suffix| (suffix, t))
                } else {
                    None
                }
            })
            .collect()
    }
}

/// Line iterator yielding `(line_num_1_based, start_byte, end_byte_excl_newline, end_byte_incl_newline, text_without_newline)`.
fn iter_lines(input: &str) -> Vec<(usize, usize, usize, usize, &str)> {
    let mut out = Vec::new();
    let mut offset = 0;
    let mut line_num = 1;
    let bytes = input.as_bytes();

    while offset < bytes.len() {
        let rel_nl = bytes[offset..].iter().position(|&b| b == b'\n');
        let (end_incl, end_excl) = match rel_nl {
            Some(pos) => {
                let nl_idx = offset + pos;
                let text_end = if nl_idx > offset && bytes[nl_idx - 1] == b'\r' {
                    nl_idx - 1
                } else {
                    nl_idx
                };
                (nl_idx + 1, text_end)
            }
            None => {
                let text_end = if bytes.len() > offset && bytes[bytes.len() - 1] == b'\r' {
                    bytes.len() - 1
                } else {
                    bytes.len()
                };
                (bytes.len(), text_end)
            }
        };
        out.push((line_num, offset, end_excl, end_incl, &input[offset..end_excl]));
        offset = end_incl;
        line_num += 1;
    }

    out
}

/// Parse a heading like ``#### Mapping: `tr_map.valid` `` into `(TableAnchorKind, "tr_map.valid")`.
fn parse_table_anchor_heading(line: &str, format_file: bool) -> Option<(TableAnchorKind, String)> {
    let trimmed = line.trim();
    let hash_count = trimmed.bytes().take_while(|&b| b == b'#').count();
    if hash_count == 0 || hash_count > 6 {
        return None;
    }
    let after_hashes = &trimmed[hash_count..];
    if !after_hashes.starts_with(' ') && !after_hashes.starts_with('\t') {
        return None;
    }
    let title = after_hashes.trim();
    let columns = |label: &str| label.trim().eq_ignore_ascii_case("columns");
    if format_file && columns(title) {
        return Some((TableAnchorKind::Columns, String::new()));
    }
    let (label, key_raw) = title.split_once(':')?;
    let kind = match format_file {
        true => columns(label).then_some(TableAnchorKind::Columns)?,
        false => TableAnchorKind::from_label(label)?,
    };
    let key_trimmed = key_raw.trim();
    let key = if key_trimmed.len() >= 2
        && key_trimmed.starts_with('`')
        && key_trimmed.ends_with('`')
    {
        key_trimmed[1..key_trimmed.len() - 1].trim()
    } else {
        key_trimmed
    };
    if key.is_empty() {
        return None;
    }
    Some((kind, key.to_string()))
}

/// Parse a `.pipe.md` document using fixed 4-tilde `~~~~toml <kind>` fences
/// and anchored native GFM Markdown tables.
///
/// Guardrails enforced:
/// - Optional leading `+++ ... +++` TOML frontmatter.
/// - Only exact `~~~~` lines close a fenced block.
/// - Any non-closing line inside a block containing `~~~~` fails with
///   `PipeMdError::ForbiddenFenceInContent` (directing authors to use `----` or `====`).
pub fn parse_pipe_md(input: &str) -> Result<PipeDocument, PipeMdError> {
    parse_document(input, false)
}

/// Parse a `.format.md`: `~~~~toml format` and tables under `#### Columns`.
pub fn parse_format_md(input: &str) -> Result<PipeDocument, PipeMdError> {
    parse_document(input, true)
}

fn parse_document(input: &str, format_file: bool) -> Result<PipeDocument, PipeMdError> {
    let lines = iter_lines(input);
    let mut idx = 0;
    let mut frontmatter = None;

    if let Some(&(line_num, start, _end_excl, end_incl, text)) = lines.first() {
        if text.trim() == "+++" {
            let body_start = end_incl;
            let body_start_line = line_num + 1;
            let mut found_end = None;
            for (j, &(_ln, b_start, _be, b_end_incl, b_text)) in lines.iter().enumerate().skip(1) {
                if b_text.trim() == "+++" {
                    found_end = Some((j, b_start, b_end_incl));
                    break;
                }
            }
            let (close_idx, body_end, fm_end) =
                found_end.ok_or(PipeMdError::UnclosedFrontmatter { line: line_num })?;
            let raw_fm = &input[body_start..body_end];
            let doc = raw_fm
                .parse::<DocumentMut>()
                .map_err(|e| PipeMdError::TomlParse {
                    line: body_start_line,
                    block: "frontmatter".to_string(),
                    source: e,
                })?;
            frontmatter = Some((
                Span {
                    start,
                    end: fm_end,
                    start_line: line_num,
                },
                Span {
                    start: body_start,
                    end: body_end,
                    start_line: body_start_line,
                },
                doc,
            ));
            idx = close_idx + 1;
        }
    }

    let mut blocks = Vec::new();
    let mut tables = Vec::new();

    while idx < lines.len() {
        let (line_num, start, _end_excl, end_incl, text) = lines[idx];
        let trimmed = text.trim();

        if let Some(rest) = trimmed.strip_prefix("~~~~toml") {
            let kind_tag = rest.trim();
            let kind = match BlockKind::from_tag(kind_tag) {
                Some(k) if (k == BlockKind::Format) == format_file => k,
                _ if format_file => {
                    return Err(PipeMdError::NotInFormatFile { line: line_num, kind: kind_tag.to_string() });
                }
                _ => {
                    return Err(PipeMdError::UnknownBlockKind {
                        line: line_num,
                        kind: kind_tag.to_string(),
                    });
                }
            };

            let body_start = end_incl;
            let body_start_line = line_num + 1;
            let mut close_info = None;
            for (j, &(b_ln, b_start, _be, b_end_incl, b_text)) in
                lines.iter().enumerate().skip(idx + 1)
            {
                if b_text.trim() == "~~~~" {
                    close_info = Some((j, b_start, b_end_incl));
                    break;
                }
                if b_text.contains("~~~~") {
                    return Err(PipeMdError::ForbiddenFenceInContent { line: b_ln });
                }
            }

            let (close_idx, body_end, block_end) =
                close_info.ok_or(PipeMdError::UnclosedBlock {
                    line: line_num,
                    kind: kind.as_str().to_string(),
                })?;
            let raw_toml = input[body_start..body_end].to_string();
            let doc = raw_toml
                .parse::<DocumentMut>()
                .map_err(|e| PipeMdError::TomlParse {
                    line: body_start_line,
                    block: kind.as_str().to_string(),
                    source: e,
                })?;

            blocks.push(TomlBlock {
                kind,
                span: Span {
                    start,
                    end: block_end,
                    start_line: line_num,
                },
                body_span: Span {
                    start: body_start,
                    end: body_end,
                    start_line: body_start_line,
                },
                raw_toml,
                doc,
            });
            idx = close_idx + 1;
            continue;
        }

        if let Some((kind, key)) = parse_table_anchor_heading(text, format_file) {
            // Skip blank lines between the anchor heading and the Markdown table.
            let mut t_idx = idx + 1;
            while t_idx < lines.len() && lines[t_idx].4.trim().is_empty() {
                t_idx += 1;
            }
            if t_idx < lines.len() {
                let first_row = lines[t_idx].4.trim();
                if first_row.starts_with('|') && first_row.ends_with('|') {
                    let mut t_end = t_idx;
                    while t_end < lines.len() {
                        let row_text = lines[t_end].4.trim();
                        if row_text.starts_with('|') && row_text.ends_with('|') {
                            t_end += 1;
                        } else {
                            break;
                        }
                    }
                    let table_start = lines[t_idx].1;
                    let table_start_line = lines[t_idx].0;
                    let table_end = lines[t_end - 1].3;
                    let raw_table = &input[table_start..table_end];
                    let table = parse_markdown_table(raw_table)?;
                    tables.push(AnchoredTable {
                        kind,
                        key,
                        span: Span {
                            start: table_start,
                            end: table_end,
                            start_line: table_start_line,
                        },
                        table,
                    });
                    idx = t_end;
                    continue;
                }
            }
        }

        idx += 1;
    }

    Ok(PipeDocument {
        raw: input.to_string(),
        frontmatter,
        blocks,
        tables,
    })
}
