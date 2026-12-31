//! The `.done` files of a run. An old one goes before its output is replaced, and the new one comes
//! after everything has been published, so whoever waits for it never sees half a run.

use connectors::remote::Remote;

use super::remote::Outgoing;
use super::*;

pub(super) struct Marks {
    /// Connection, or `None` for a file of this computer, and path.
    all: Vec<(Option<String>, String)>,
    taken: Vec<(Option<String>, String)>,
}

impl Marks {
    pub fn new(ir: &PipelineIR, files: &[StagingArtifact], sent: &[Outgoing]) -> Self {
        let wanted = |a: &StagingArtifact| ir.stages.get(&a.stage_id).is_some_and(|s| s.frame.done);
        let here = files.iter().filter(|a| wanted(a)).map(|a| (None, format!("{}.done", a.target_uri)));
        let there = sent.iter().filter(|o| wanted(&o.artifact)).map(|o| (Some(o.connection.clone()), format!("{}.done", o.path)));
        Self { all: here.chain(there).collect(), taken: Vec::new() }
    }

    pub async fn take_away(&mut self, servers: &HashMap<String, Remote>) -> Result<()> {
        for (server, path) in &self.all {
            let was_there = match server {
                Some(s) => servers[s].unmark(path).await,
                None => match fs::remove_file(path) {
                    Ok(()) => Ok(true),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
                    Err(e) => Err(e).with_context(|| format!("cannot remove '{path}'")),
                },
            };
            match was_there {
                Ok(true) => self.taken.push((server.clone(), path.clone())),
                Ok(false) => {}
                Err(e) => {
                    self.put_back(servers, true).await;
                    return Err(e.context("nothing was changed"));
                }
            }
        }
        Ok(())
    }

    /// The old outputs are still there. Best effort: the run has failed already.
    pub async fn put_back(&mut self, servers: &HashMap<String, Remote>, nothing_sent: bool) {
        for (server, path) in self.taken.drain(..) {
            let _ = match server {
                Some(s) if nothing_sent => servers[&s].mark(&path).await,
                Some(_) => Ok(()),
                None => fs::write(&path, "").map_err(Into::into),
            };
        }
    }

    pub async fn write(&self, servers: &HashMap<String, Remote>) -> Result<()> {
        for (server, path) in &self.all {
            match server {
                Some(s) => servers[s].mark(path).await?,
                None => fs::write(path, "").with_context(|| format!("cannot write '{path}'"))?,
            }
        }
        Ok(())
    }
}
