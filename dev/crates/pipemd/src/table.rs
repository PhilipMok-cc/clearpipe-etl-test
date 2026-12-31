use crate::PipeMdError;

/// Parsed Markdown pipe table used for native GFM STM Mapping tables and Test Fixtures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkdownTable {
    pub headers: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
}

impl MarkdownTable {
    /// Look up column index by header name.
    pub fn col_index(&self, name: &str) -> Option<usize> {
        self.headers.iter().position(|h| h == name)
    }
}

/// Parse a Markdown pipe table into headers and typed-agnostic optional string cells.
/// - Empty lines are ignored.
/// - Separator lines like `| :--- | ---: |` are skipped.
/// - Escaped pipes `\|` inside cells are preserved as literal `|` (supporting SQL `\|\|` -> `||`).
/// - One matching pair of outer backticks `` `...` `` is stripped from cell values.
/// - Case-insensitive `NULL` cells become `None`.
pub fn parse_markdown_table(input: &str) -> Result<MarkdownTable, PipeMdError> {
    let mut headers: Option<Vec<String>> = None;
    let mut rows: Vec<Vec<Option<String>>> = Vec::new();

    for (idx, raw_line) in input.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        if !line.starts_with('|') || !line.ends_with('|') {
            return Err(PipeMdError::InvalidTable {
                line: idx + 1,
                message: format!("expected pipe-delimited row, got: {line}"),
            });
        }

        let inner = &line[1..line.len() - 1];
        let cells = split_unescaped_pipes(inner);

        if is_separator_row(&cells) {
            continue;
        }

        match &headers {
            None => {
                let hdrs: Vec<String> = cells
                    .into_iter()
                    .map(|c| strip_outer_backticks(c.trim()).to_string())
                    .collect();
                if hdrs.iter().any(|c| c.is_empty()) {
                    return Err(PipeMdError::InvalidTable {
                        line: idx + 1,
                        message: "header column name cannot be empty".to_string(),
                    });
                }
                headers = Some(hdrs);
            }
            Some(hdr) => {
                if cells.len() != hdr.len() {
                    return Err(PipeMdError::InvalidTable {
                        line: idx + 1,
                        message: format!(
                            "column count mismatch: expected {}, got {}; write \\| for a | inside a cell",
                            hdr.len(),
                            cells.len()
                        ),
                    });
                }
                let parsed_row = cells
                    .into_iter()
                    .map(|c| {
                        let trimmed = c.trim();
                        if trimmed.eq_ignore_ascii_case("NULL") {
                            None
                        } else {
                            Some(strip_outer_backticks(trimmed).to_string())
                        }
                    })
                    .collect();
                rows.push(parsed_row);
            }
        }
    }

    let headers = headers.ok_or_else(|| PipeMdError::InvalidTable {
        line: 1,
        message: "markdown table has no header row".to_string(),
    })?;

    Ok(MarkdownTable { headers, rows })
}

/// Render headers and string cells as a clean native GFM Markdown table.
/// Escapes any literal `|` inside cells as `\|` and wraps non-empty mapping values cleanly.
pub fn render_gfm_table(headers: &[String], rows: &[Vec<String>]) -> String {
    let mut out = String::new();
    out.push_str("| ");
    out.push_str(&headers.join(" | "));
    out.push_str(" |\n| ");
    let seps: Vec<&str> = headers.iter().map(|_| ":---").collect();
    out.push_str(&seps.join(" | "));
    out.push_str(" |\n");

    for row in rows {
        out.push_str("| ");
        let escaped: Vec<String> = headers
            .iter()
            .enumerate()
            .map(|(i, h)| {
                let raw = row.get(i).map(|s| s.trim()).unwrap_or("");
                if raw.is_empty() {
                    String::new()
                } else {
                    let esc = raw.replace('|', "\\|").replace('\n', " ");
                    if matches!(
                        h.as_str(),
                        "target" | "type" | "expr" | "state" | "when" | "next_state" | "pool" | "reason"
                    ) {
                        if esc.starts_with('`') && esc.ends_with('`') {
                            esc
                        } else {
                            format!("`{esc}`")
                        }
                    } else {
                        esc
                    }
                }
            })
            .collect();
        out.push_str(&escaped.join(" | "));
        out.push_str(" |\n");
    }

    out
}

fn split_unescaped_pipes(inner: &str) -> Vec<String> {
    let mut cells = Vec::new();
    let mut current = String::new();
    let mut chars = inner.chars().peekable();

    while let Some(ch) = chars.next() {
        if ch == '\\' && chars.peek() == Some(&'|') {
            chars.next();
            current.push('|');
        } else if ch == '|' {
            cells.push(current.trim().to_string());
            current.clear();
        } else {
            current.push(ch);
        }
    }
    cells.push(current.trim().to_string());
    cells
}

fn strip_outer_backticks(s: &str) -> &str {
    if s.len() >= 2 && s.starts_with('`') && s.ends_with('`') {
        s[1..s.len() - 1].trim()
    } else {
        s
    }
}

fn is_separator_row(cells: &[String]) -> bool {
    !cells.is_empty()
        && cells.iter().all(|c| {
            let trimmed = c.trim();
            !trimmed.is_empty()
                && trimmed.chars().all(|ch| ch == '-' || ch == ':' || ch == ' ')
                && trimmed.contains('-')
        })
}
