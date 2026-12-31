//! Runs a driver that blocks on a thread of its own, so that it can be used from async code.

use std::sync::mpsc;
use std::thread::JoinHandle;

use anyhow::{anyhow, Result};
use datafusion::arrow::array::RecordBatch;
use tokio::sync::{mpsc as channel, oneshot};

type Job<S> = Box<dyn FnOnce(&mut S) + Send>;
pub(crate) type Each<'a> = &'a mut (dyn FnMut(RecordBatch) -> Result<()> + Send);
pub(crate) type Batches<'a> = &'a mut dyn Iterator<Item = Result<RecordBatch>>;

/// Batches on their way between the two threads.
const WAITING: usize = 4;

/// Owns a session `S`, which never leaves its thread.
pub(crate) struct Worker<S> {
    jobs: Option<mpsc::Sender<Job<S>>>,
    thread: Option<JoinHandle<()>>,
}

impl<S: 'static> Worker<S> {
    pub async fn start(open: impl FnOnce() -> Result<S> + Send + 'static) -> Result<Self> {
        let (jobs, todo) = mpsc::channel::<Job<S>>();
        let (opened, is_open) = oneshot::channel();
        let thread = std::thread::Builder::new().name("database".to_string()).spawn(move || match open() {
            Ok(mut session) => {
                let _ = opened.send(Ok(()));
                for job in todo {
                    job(&mut session);
                }
            }
            Err(e) => {
                let _ = opened.send(Err(e));
            }
        })?;
        let worker = Self { jobs: Some(jobs), thread: Some(thread) };
        is_open.await.map_err(|_| stopped())??;
        Ok(worker)
    }

    fn submit<R: Send + 'static>(
        &self,
        job: impl FnOnce(&mut S) -> Result<R> + Send + 'static,
    ) -> oneshot::Receiver<Result<R>> {
        let (reply, answer) = oneshot::channel();
        if let Some(jobs) = &self.jobs {
            // When the thread is gone, `answer` says so.
            let _ = jobs.send(Box::new(move |s| {
                let _ = reply.send(job(s));
            }));
        }
        answer
    }

    pub async fn call<R: Send + 'static>(&self, job: impl FnOnce(&mut S) -> Result<R> + Send + 'static) -> Result<R> {
        self.submit(job).await.map_err(|_| stopped())?
    }

    /// Run a job that produces batches.
    pub async fn read(
        &self,
        job: impl FnOnce(&mut S, Each) -> Result<()> + Send + 'static,
        mut each: impl FnMut(RecordBatch) -> Result<()> + Send,
    ) -> Result<()> {
        let (send, mut receive) = channel::channel(WAITING);
        let answer = self.submit(move |s| job(s, &mut |b| send.blocking_send(b).map_err(|_| anyhow!("reading was stopped"))));
        while let Some(b) = receive.recv().await {
            if let Err(e) = each(b) {
                drop(receive);
                let _ = answer.await;
                return Err(e);
            }
        }
        answer.await.map_err(|_| stopped())?
    }

    /// Run a job that consumes batches.
    pub async fn write<R: Send + 'static>(
        &self,
        job: impl FnOnce(&mut S, Batches) -> Result<R> + Send + 'static,
        batches: impl Iterator<Item = Result<RecordBatch>>,
    ) -> Result<R> {
        let (send, mut receive) = channel::channel(WAITING);
        let answer = self.submit(move |s| job(s, &mut std::iter::from_fn(|| receive.blocking_recv())));
        for b in batches {
            // The receiver is gone when the job has failed.
            if send.send(b).await.is_err() {
                break;
            }
        }
        drop(send);
        answer.await.map_err(|_| stopped())?
    }
}

fn stopped() -> anyhow::Error {
    anyhow!("the database driver stopped unexpectedly")
}

impl<S> Drop for Worker<S> {
    /// Waits until the session has undone what was not committed.
    fn drop(&mut self) {
        self.jobs = None;
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    use super::*;
    use datafusion::arrow::datatypes::Schema;

    struct Session(Arc<AtomicBool>);
    impl Drop for Session {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn stops_cleanly_whichever_side_fails() {
        let closed = Arc::new(AtomicBool::new(false));
        let c = closed.clone();
        let w = Worker::start(move || Ok(Session(c))).await.unwrap();
        let empty = || RecordBatch::new_empty(Arc::new(Schema::empty()));
        let endless = move |_: &mut Session, each: Each| loop {
            each(empty())?;
        };
        assert!(w.read(endless, |_| Err(anyhow!("full"))).await.unwrap_err().to_string().contains("full"));
        let e = w.write(|_, _| Err::<(), _>(anyhow!("refused")), std::iter::repeat_with(|| Ok(empty()))).await.unwrap_err();
        assert!(e.to_string().contains("refused"));
        assert!(w.call(|_| -> Result<()> { panic!("driver bug") }).await.unwrap_err().to_string().contains("unexpectedly"));
        drop(w);
        assert!(closed.load(Ordering::SeqCst));
        assert!(Worker::<Session>::start(|| Err(anyhow!("no server"))).await.err().unwrap().to_string().contains("no server"));
    }
}
