#![allow(dead_code)] // Each test file uses a part of this.

use std::collections::HashMap;
use std::fs;
use std::path::Path;

use engine::{run_pipeline_with_config, EngineConfig, RunSummary};
use ir::{compile_pipeline, resolve_params, PipelineIR, ProjectDefaults, ResolvedParams};
use pipemd::parse_pipe_md;
use tempfile::TempDir;

const HEAD: &str = "~~~~toml pipeline\nid = \"t\"\nversion = \"1\"\n[params]\nbiz_date = { type = \"date\", default = \"2026-12-23\" }\n~~~~\n\n";

/// A pipeline under test, in a folder of its own.
pub struct Job {
    pub dir: TempDir,
    pub body: String,
}

impl Job {
    pub fn new() -> Self {
        Self { dir: tempfile::tempdir().unwrap(), body: String::new() }
    }

    pub fn node(mut self, id: &str, ty: &str, rest: &str) -> Self {
        self.body += &format!("~~~~toml node\nid = \"{id}\"\ntype = \"{ty}\"\n{rest}\n~~~~\n\n");
        self
    }

    pub fn csv(self, id: &str, schema: &str, data: &str) -> Self {
        fs::write(self.path().join(format!("{id}.in")), data).unwrap();
        let uri = self.path().join(format!("{id}.in")).display().to_string().replace('\\', "/");
        self.node(id, "source.file", &format!("format = \"csv\"\nuri = \"{uri}\"\n[schema]\n{schema}"))
    }

    pub fn out(self, id: &str, input: &str) -> Self {
        let uri = self.path().join(format!("{id}.csv")).display().to_string().replace('\\', "/");
        self.node(id, "sink.file", &format!("format = \"csv\"\ninput = \"{input}\"\nuri = \"{uri}\"\ncommit_protocol = \"two_phase_staging\""))
    }

    /// Turn a copybook or a schema file into `formats/<name>.format.md`, with `settings` added.
    pub fn format(self, name: &str, layout: &str, settings: &str) -> Self {
        fs::create_dir_all(self.path().join("formats")).unwrap();
        let mut draft = devx::format_draft::from_layout_text(layout, "layout", name).unwrap();
        draft.settings.push(settings.to_string());
        fs::write(self.path().join(format!("formats/{name}.format.md")), draft.render()).unwrap();
        self
    }

    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    pub fn build(&self) -> anyhow::Result<(PipelineIR, ResolvedParams)> {
        let doc = parse_pipe_md(&format!("{HEAD}{}", self.body))?;
        let ir = compile_pipeline(&doc, &ProjectDefaults { root: self.path().to_path_buf(), ..ProjectDefaults::default() })?;
        let resolved = resolve_params(self.path(), &ir.param_sets, &ir.params, "dev", &HashMap::new(), None)?;
        Ok((ir, resolved))
    }

    pub async fn run_with(&self, cfg: &EngineConfig) -> anyhow::Result<RunSummary> {
        let (ir, resolved) = self.build()?;
        run_pipeline_with_config(&ir, &resolved, cfg).await
    }

    pub async fn run(&self) -> anyhow::Result<RunSummary> {
        self.run_with(&EngineConfig::default()).await
    }

    pub async fn error(&self) -> String {
        format!("{:#}", self.run().await.expect_err("should fail"))
    }

    pub fn read(&self, id: &str) -> String {
        fs::read_to_string(self.path().join(format!("{id}.csv"))).unwrap()
    }
}
