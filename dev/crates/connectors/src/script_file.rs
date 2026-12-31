//! File nodes with a `command`: a script changes the bytes of a file on their way in or out, such
//! as decrypting them. The file goes to its input, and what it prints is used.

use std::io::{self, ErrorKind, Read, Write};
use std::process::{ChildStderr, ChildStdin, ChildStdout, Stdio};
use std::thread::JoinHandle;

use operators::text_file::{OutputFile, Through, Unfinished};

use crate::script::{problem, Running, Script, FOLDER};

/// A script with the name it has in messages.
pub struct FileScript {
    pub script: Script,
    pub name: String,
}

impl std::fmt::Debug for FileScript {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.name)
    }
}

/// A started script and what it complains about.
struct Started {
    running: Running,
    complaints: Option<JoinHandle<String>>,
    name: String,
}

impl Started {
    fn new(from: &FileScript) -> io::Result<(Self, ChildStdin, ChildStdout)> {
        let start = from.script.start(Stdio::piped(), Stdio::piped(), Stdio::piped());
        let mut running = start.map_err(|e| io::Error::other(format!("{e:#}")))?;
        let gone = || io::Error::other("the script has no input or output");
        let stdin = running.child.stdin.take().ok_or_else(gone)?;
        let stdout = running.child.stdout.take().ok_or_else(gone)?;
        let stderr: ChildStderr = running.child.stderr.take().ok_or_else(gone)?;
        let complaints = Some(from.script.record(stderr, io::sink()));
        Ok((Self { running, complaints, name: from.name.clone() }, stdin, stdout))
    }

    /// Wait for the end. Only the exit code tells whether the output is whole.
    fn result(&mut self) -> Result<(), String> {
        let status = self.running.child.wait().map_err(|e| e.to_string())?;
        // So that dropping it does not signal a process that is gone.
        let _ = self.running.ended();
        let said = self.complaints.take().and_then(|c| c.join().ok()).unwrap_or_default();
        match problem(status) {
            None => Ok(()),
            Some(p) => Err(format!("SCRIPT_FAILED: {FOLDER}/{}: {p}\n{said}", self.name).trim_end().to_string()),
        }
    }
}

impl Through for FileScript {
    fn read(&self, mut from: Box<dyn Read + Send>) -> io::Result<Box<dyn Read + Send>> {
        let (started, mut stdin, stdout) = Started::new(self)?;
        let feeder = std::thread::spawn(move || match io::copy(&mut from, &mut stdin) {
            // It is up to the script to leave the rest unread.
            Err(e) if e.kind() != ErrorKind::BrokenPipe => Err(e),
            _ => Ok(()),
        });
        Ok(Box::new(ScriptReader { stdout, started, feeder: Some(feeder), end: None }))
    }

    fn write(&self, mut to: OutputFile) -> io::Result<Box<dyn Unfinished>> {
        let (started, stdin, mut stdout) = Started::new(self)?;
        let copier = std::thread::spawn(move || {
            io::copy(&mut stdout, &mut to)?;
            Ok(to)
        });
        Ok(Box::new(ScriptWriter { stdin: Some(stdin), started, copier }))
    }
}

struct ScriptReader {
    stdout: ChildStdout,
    started: Started,
    feeder: Option<JoinHandle<io::Result<()>>>,
    /// How it ended.
    end: Option<Result<(), String>>,
}

impl ScriptReader {
    fn finish(&mut self) -> Result<(), String> {
        let ended = self.started.result();
        // A file that could not be read is the reason for whatever the script says about it.
        match self.feeder.take().map(JoinHandle::join) {
            Some(Ok(Err(e))) => Err(e.to_string()),
            Some(Err(_)) => Err("handing the file to the script failed".to_string()),
            _ => ended,
        }
    }
}

impl Read for ScriptReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.end.is_none() {
            let n = self.stdout.read(out)?;
            if n > 0 || out.is_empty() {
                return Ok(n);
            }
            self.end = Some(self.finish());
        }
        match &self.end {
            Some(Err(m)) => Err(io::Error::other(m.clone())),
            _ => Ok(0),
        }
    }
}

struct ScriptWriter {
    stdin: Option<ChildStdin>,
    started: Started,
    copier: JoinHandle<io::Result<OutputFile>>,
}

impl Write for ScriptWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let Some(stdin) = &mut self.stdin else { return Err(ErrorKind::BrokenPipe.into()) };
        stdin.write(data).map_err(|e| {
            if e.kind() != ErrorKind::BrokenPipe {
                return e;
            }
            self.stdin = None;
            let name = self.started.name.clone();
            let ended = self.started.result();
            let early = || format!("SCRIPT_FAILED: {FOLDER}/{name} ended before it had read all rows");
            io::Error::other(ended.err().unwrap_or_else(early))
        })
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Unfinished for ScriptWriter {
    fn finish(mut self: Box<Self>) -> io::Result<()> {
        self.stdin = None;
        let copied = self.copier.join().unwrap_or_else(|_| Err(io::Error::other("copying what the script prints failed")));
        self.started.result().map_err(io::Error::other)?;
        copied?.finish()
    }
}
