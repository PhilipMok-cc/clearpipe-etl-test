//! Fixed-width files: hands them to the reader in `connectors`.

use connectors::fixed::DoubleByte;
use connectors::{stream_fixed, FixedSpec, FixedType, TextEncoding};
use ir::fixed::NullRule;

use super::*;
use crate::store::StageWriter;

impl Executor<'_> {
    pub(super) async fn run_fixed_source(&mut self, stage: &StageNode) -> Result<()> {
        let StageKind::SourceFixed {
            uri,
            layout,
            encoding,
            record_end,
            record_length,
            has_header_trailer,
            record_type,
            records,
            schema,
            pii,
            on_parse_error_route,
            preflight,
        } = &stage.kind
        else {
            bail!("not a fixed-width source");
        };
        let id = &stage.id;
        let paths = self.source_files(id, uri, "dat", preflight.as_ref())?;
        let mut types = Vec::new();
        if records.is_empty() {
            types.push(FixedType { layout: layout.clone(), ..FixedType::default() });
        }
        for r in records {
            types.push(FixedType {
                name: r.name.clone(),
                when: r.when.clone(),
                layout: r.layout.clone(),
                checks: r.checks.clone(),
                carry: r.carry.clone(),
            });
        }
        let known = |name: &str| {
            types.iter().filter_map(|t| t.layout.as_ref()).any(|l| l.columns.iter().any(|c| c.name == name))
        };
        for name in schema.iter().map(|c| &c.name).chain(pii) {
            if !known(name) {
                bail!("the layout has no column '{name}', which [schema] or 'pii' mentions");
            }
        }
        for c in schema.iter().filter(|c| c.nullable) {
            // The same as `?` in the layout.
            for t in types.iter_mut().filter_map(|t| t.layout.as_mut()) {
                for col in t.columns.iter_mut().filter(|x| x.name == c.name && x.null == NullRule::Never) {
                    col.null = NullRule::Blank;
                }
            }
        }
        let guessed = encoding.is_none();
        let encoding = encoding.as_deref().map(TextEncoding::parse).transpose()?;
        let spec = FixedSpec {
            types,
            record_type: *record_type,
            encoding,
            record_end: *record_end,
            record_len: *record_length,
            has_header_trailer: *has_header_trailer,
            threads: self.max_threads,
            through: self.through(stage)?,
            step: None,
        };
        let routed = on_parse_error_route.is_some();
        if records.is_empty() {
            let lost = self.bad_rows_are_lost(id, routed);
            let name = id.clone();
            let read = move |sink: &mut RowSink| {
                // The first batches are empty and come from the two kinds of rows in turn.
                let (mut none, mut no_bad) = (None, None);
                let (counts, double) = stream_fixed(&paths, &spec, &mut |kind, b| match (kind, &none, &no_bad) {
                    (Some(_), None, _) => {
                        none = Some(b);
                        Ok(())
                    }
                    (None, Some(valid), None) => {
                        sink(valid.clone(), b.clone())?;
                        no_bad = Some(b);
                        Ok(())
                    }
                    (Some(_), _, Some(bad)) => sink(b, bad.clone()),
                    (None, Some(valid), Some(_)) => sink(valid.clone(), b),
                    _ => bail!("the reader did not start with the columns"),
                })?;
                Ok(ReadEnd { counts, notes: double_byte_notes(&name, guessed, double) })
            };
            let closing = Closing { explain_bad: false, preflight: preflight.clone() };
            return self.read_rows(id, lost, closing, Box::new(read)).await;
        }
        let mut outputs: Vec<Option<StageWriter>> =
            spec.types.iter().map(|t| t.layout.is_some().then(|| self.store.writer())).collect();
        let mut reject = self.store.writer();
        let lost = self.bad_rows_are_lost(id, routed);
        let (counts, double) = stream_fixed(&paths, &spec, &mut |kind, batch| {
            match kind {
                Some(k) => match &mut outputs[k] {
                    Some(w) => w.push(batch),
                    None => Ok(()),
                },
                None => match &lost {
                    Some(hint) if batch.num_rows() > 0 => {
                        bail!("BAD_SOURCE_ROW: {} ({hint})", describe_rejects(&batch))
                    }
                    _ => reject.push(batch),
                },
            }
        })?;
        self.out.warnings.extend(double_byte_notes(id, guessed, double));
        self.source_counts.insert(id.to_string(), counts);
        for (t, w) in spec.types.iter().zip(outputs) {
            let Some(w) = w else { continue };
            let table = if t.name.is_empty() { id.clone() } else { format!("{id}_{}", t.name) };
            self.register(&table, w.finish()?)?;
        }
        self.register(&format!("{id}_reject"), reject.finish()?)?;
        self.check_source_rows(id, preflight.as_ref()).await
    }
}

/// What someone should know about the Chinese text of a file.
pub(super) fn double_byte_notes(id: &str, guessed: bool, double: DoubleByte) -> Vec<String> {
    let mut notes = Vec::new();
    if guessed && double.found {
        notes.push(format!(
            "source '{id}': the double-byte text was read as cp937, Traditional Chinese; set 'encoding' to cp937, or to the code page it is written in"
        ));
    }
    if double.own_characters {
        notes.push(format!(
            "source '{id}': some characters are the company's own (user-defined area) and are kept as Unicode private-use characters, U+E000 to U+F8FF; they show as boxes without the company's font"
        ));
    }
    notes
}
