//! `unfinished`: what somebody still has to do before a pipeline can run. A program that writes
//! pipelines from another tool leaves it where it could not write a step, and people do too.

use pipemd::{BlockKind, PipeDocument};
use toml_edit::Item;

use crate::IrError;

/// Something still to be done, and the node it is about; none for the pipeline as a whole.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Todo {
    pub node: Option<String>,
    pub text: String,
}

/// Everything that is marked in one file, in the order of the file.
pub fn unfinished(doc: &PipeDocument) -> Result<Vec<Todo>, IrError> {
    let mut out = Vec::new();
    for block in &doc.blocks {
        let Some(item) = block.doc.get("unfinished") else { continue };
        let node = (block.kind != BlockKind::Pipeline).then(|| block.id().unwrap_or_default().to_string()).filter(|id| !id.is_empty());
        let texts = texts(item).ok_or_else(|| IrError::InvalidConfig {
            stage: node.clone().unwrap_or_else(|| "pipeline".to_string()),
            message: "'unfinished' says what is still to be done: a text, or a list of texts; when it is done, delete the setting".to_string(),
        })?;
        out.extend(texts.into_iter().map(|text| Todo { node: node.clone(), text }));
    }
    Ok(out)
}

/// None when it is of another kind, or says nothing.
fn texts(item: &Item) -> Option<Vec<String>> {
    let all: Vec<&str> = match (item.as_str(), item.as_array()) {
        (Some(one), _) => vec![one],
        (_, Some(list)) => list.iter().map(|v| v.as_str()).collect::<Option<_>>()?,
        _ => return None,
    };
    let all: Vec<String> = all.iter().map(|t| t.trim().to_string()).collect();
    (!all.is_empty() && all.iter().all(|t| !t.is_empty())).then_some(all)
}

/// The lines of the message.
pub(crate) fn lines(all: &[Todo]) -> Vec<String> {
    let place = |t: &Todo| t.node.as_ref().map(|p| format!("{p}: ")).unwrap_or_default();
    all.iter().map(|t| format!("- {}{}", place(t), t.text.replace('\n', "\n  "))).collect()
}
