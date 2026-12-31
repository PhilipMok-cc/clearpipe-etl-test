//! SQL of the dataset page. A query runs in a program of its own with a low priority, so that it
//! cannot take the memory or the time of the master and its jobs.

use std::path::Path;
use std::process::Stdio;
use std::sync::Mutex as Lock;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use engine::Personal;
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::{Mutex, Notify};

const ROWS: usize = 1000;
const MEMORY_MB: usize = 1024;
const SECONDS: u64 = 60;

#[derive(Deserialize)]
pub struct QueryReq {
    pub sql: String,
    pub env: String,
    /// Chosen by the page, so that it can stop its own query only.
    pub id: String,
}

#[derive(Deserialize)]
pub struct StopReq {
    pub id: String,
}

static ONE: Mutex<()> = Mutex::const_new(());
static RUNNING: Lock<Option<String>> = Lock::new(None);
static STOP: Notify = Notify::const_new();

pub fn stop(r: &StopReq) -> bool {
    let running = RUNNING.lock().unwrap_or_else(|e| e.into_inner());
    let own = running.as_deref() == Some(r.id.as_str());
    if own {
        STOP.notify_one();
    }
    own
}

/// The answer of `clearpipe query --json`.
pub async fn run(root: &Path, r: QueryReq, personal: Personal) -> Result<serde_json::Value> {
    let Ok(_one) = ONE.try_lock() else {
        bail!("another query is running; try again when it has finished");
    };
    let mut child = program()?
        .args(["query", "-", "--json", "--env", &r.env, "--limit", &ROWS.to_string(), "--mem-mb", &MEMORY_MB.to_string()])
        .args(["--personal", personal.name()])
        .arg("--project")
        .arg(root)
        .current_dir(root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("the query could not be started")?;
    *RUNNING.lock().unwrap_or_else(|e| e.into_inner()) = Some(r.id);
    let _done = Done;
    let mut input = child.stdin.take().context("no input")?;
    let (mut out, mut err) = (child.stdout.take().context("no output")?, child.stderr.take().context("no output")?);
    let (mut answer, mut wrong) = (Vec::new(), Vec::new());
    let work = async {
        // A program that ended early says why itself.
        let _ = input.write_all(r.sql.as_bytes()).await;
        drop(input);
        tokio::try_join!(out.read_to_end(&mut answer), err.read_to_end(&mut wrong))?;
        child.wait().await
    };
    let status = tokio::select! {
        s = work => s?,
        () = STOP.notified() => bail!("the query was stopped"),
        () = tokio::time::sleep(Duration::from_secs(SECONDS)) => {
            bail!("the query took more than {SECONDS} seconds and was stopped; read fewer days with WHERE _biz_date = ...")
        }
    };
    if !status.success() {
        let text = String::from_utf8_lossy(&wrong);
        let text = text.trim().trim_start_matches("Error: ");
        bail!("{}", if text.is_empty() { "the query ended without an answer; it may have needed too much memory" } else { text });
    }
    serde_json::from_slice(&answer).context("the answer of the query cannot be read")
}

struct Done;

impl Drop for Done {
    fn drop(&mut self) {
        let mut running = RUNNING.lock().unwrap_or_else(|e| e.into_inner());
        *running = None;
        // A request to stop that came too late must not stop the next query.
        let _ = futures_now(STOP.notified());
    }
}

/// Take what is ready, without waiting.
fn futures_now<F: std::future::Future>(f: F) -> bool {
    let mut f = std::pin::pin!(f);
    f.as_mut().poll(&mut std::task::Context::from_waker(std::task::Waker::noop())).is_ready()
}

fn program() -> Result<Command> {
    let own = scheduler::program::this_program()?;
    #[cfg(unix)]
    {
        let mut c = Command::new("nice");
        c.args(["-n", "10"]).arg(own);
        Ok(c)
    }
    #[cfg(windows)]
    {
        const BELOW_NORMAL: u32 = 0x4000;
        let mut c = Command::new(own);
        c.creation_flags(BELOW_NORMAL);
        Ok(c)
    }
}
