//! A background loop that writes scheduled files atomically, plus a cloneable handle to it.
//!
//! [`AtomicWriter::try_new`] spawns the loop and returns the handle. Queued work comes in two
//! flavors: [`AtomicWriter::schedule_write`] queues a remembered write, where the newest bytes
//! per path win within one drain and bytes identical to the last successful write are skipped
//! without touching the filesystem, while [`AtomicWriter::schedule_task`] queues an untracked
//! write that always lands and is never recorded. [`AtomicWriter::flush`] waits until
//! everything queued before the call has been processed. [`AtomicWriter::forget`] and
//! [`AtomicWriter::forget_all`] drop the remembered bytes so the next write for those paths
//! lands unconditionally; [`AtomicWriter::clear_queue`] drops queued work instead.
//!
//! Every write replaces the target file atomically: a crash mid-write leaves the previous
//! contents intact.

use std::{
    collections::HashMap,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    thread,
};

use atomic_write_file::AtomicWriteFile;
use log::{error, info, trace};

/// A file write: the bytes that should end up at `path`.
#[derive(Debug, Clone)]
pub struct SaveJob {
    /// Where the bytes land.
    pub path: PathBuf,
    /// The complete new contents of the file.
    pub bytes: Vec<u8>,
}

/// A message to the loop. Writes and tasks carry the queue generation they were scheduled
/// in, so [`AtomicWriter::clear_queue`] can drop them when it advances the generation.
enum Message {
    Write(u64, SaveJob),
    Task(u64, SaveJob),
    Forget(PathBuf),
    ForgetAll,
    Flush(Sender<io::Result<()>>),
}

/// A handle to the background writer.
///
/// Handles are cheap to clone; the loop stops once every handle has been dropped.
#[derive(Debug, Clone)]
pub struct AtomicWriter {
    sender: Sender<Message>,
    generation: Arc<AtomicU64>,
}

impl AtomicWriter {
    /// Spawns the writer loop and returns a handle to it.
    ///
    /// Fails only if the loop thread cannot be spawned.
    pub fn try_new() -> io::Result<Self> {
        let (sender, receiver) = mpsc::channel();
        let generation = Arc::new(AtomicU64::new(0));
        let loop_generation = Arc::clone(&generation);

        if let Err(e) = thread::Builder::new()
            .name("atomic-writer".to_string())
            .spawn(move || run(receiver, loop_generation))
        {
            error!("Couldn't spawn the background writer: {e}");
            return Err(e);
        }

        Ok(Self { sender, generation })
    }

    /// Queues a remembered file write.
    ///
    /// The newest bytes per path win within one drain, and bytes identical to the last
    /// successful write for that path are skipped entirely.
    pub fn schedule_write(&self, job: SaveJob) {
        let generation = self.generation.load(Ordering::SeqCst);
        self.send(Message::Write(generation, job));
    }

    /// Queues an untracked file write.
    ///
    /// It always lands, regardless of what was written before, and it records nothing: the
    /// remembered bytes are left untouched, so it is unaffected by [`Self::forget`] and does
    /// not affect later skips.
    pub fn schedule_task(&self, job: SaveJob) {
        let generation = self.generation.load(Ordering::SeqCst);
        self.send(Message::Task(generation, job));
    }

    /// Waits until everything queued before this call has been processed.
    ///
    /// Returns the first write failure since the previous flush, if any. Every failure is
    /// logged where it happens regardless of whether a flush reports it.
    pub fn flush(&self) -> io::Result<()> {
        let (reply, result) = mpsc::channel();
        self.send(Message::Flush(reply));
        result
            .recv()
            .map_err(|_| io::Error::other("The background writer is gone"))?
    }

    /// Drops the remembered bytes for `path`, so the next write there lands unconditionally.
    ///
    /// Needed after the file was written or removed outside the loop: the unchanged-skip
    /// would otherwise compare against bytes that are no longer on disk. Queued writes are
    /// unaffected.
    pub fn forget(&self, path: PathBuf) {
        self.send(Message::Forget(path));
    }

    /// Drops the remembered bytes for every path. Queued writes are unaffected.
    pub fn forget_all(&self) {
        self.send(Message::ForgetAll);
    }

    /// Drops every queued write and task that has not started yet.
    ///
    /// Remembered bytes are unaffected, so re-scheduling identical bytes afterwards still
    /// skips the write; combine with [`Self::forget`] to force one. A write whose
    /// replacement already began is not interrupted.
    pub fn clear_queue(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
    }

    fn send(&self, message: Message) {
        if self.sender.send(message).is_err() {
            error!("The background writer is gone, the write was dropped");
        }
    }
}

/// The loop side: the remembered bytes plus the writes accumulated in the current drain.
#[derive(Default)]
struct Loop {
    /// What each path was last successfully written with, for the unchanged-skip.
    last_written: HashMap<PathBuf, Vec<u8>>,
    /// Paths awaiting a write in the current drain, in first-seen order.
    pending_order: Vec<PathBuf>,
    /// The newest scheduled generation and bytes per pending path.
    pending: HashMap<PathBuf, (u64, Vec<u8>)>,
    /// The first write failure since the last acknowledged flush.
    failure: Option<io::Error>,
}

fn run(receiver: Receiver<Message>, generation: Arc<AtomicU64>) {
    let mut state = Loop::default();
    while let Ok(first) = receiver.recv() {
        state.cycle(first, &generation, &receiver);
    }
    info!("All writer handles dropped, stopping the background writer");
}

impl Loop {
    /// Processes `first`, then everything immediately available, then writes out the drain.
    ///
    /// Writes accumulate so a burst collapses to the newest bytes per path; tasks and
    /// flushes write out what accumulated before them, so every message runs in queue order.
    fn cycle(&mut self, first: Message, generation: &AtomicU64, receiver: &Receiver<Message>) {
        self.apply(first, generation);
        while let Ok(message) = receiver.try_recv() {
            self.apply(message, generation);
        }
        self.drain(generation.load(Ordering::SeqCst));
    }

    fn apply(&mut self, message: Message, generation: &AtomicU64) {
        match message {
            Message::Write(scheduled, job) => {
                if !self.pending.contains_key(&job.path) {
                    self.pending_order.push(job.path.clone());
                }
                self.pending.insert(job.path, (scheduled, job.bytes));
            }
            Message::Task(scheduled, job) => {
                // Tasks run at their queue position: out with everything queued before them.
                let current = generation.load(Ordering::SeqCst);
                self.drain(current);
                if scheduled == current {
                    self.write(&job.path, &job.bytes);
                } else {
                    trace!("Dropping a cleared task for {}", job.path.display());
                }
            }
            Message::Forget(path) => {
                self.last_written.remove(&path);
            }
            Message::ForgetAll => self.last_written.clear(),
            Message::Flush(reply) => {
                self.drain(generation.load(Ordering::SeqCst));
                let result = match self.failure.take() {
                    Some(failure) => Err(failure),
                    None => Ok(()),
                };
                let _ = reply.send(result);
            }
        }
    }

    /// Writes out the accumulated drain, keeping only the newest bytes per path and skipping
    /// bytes that match what is already recorded. Jobs cleared in the meantime are dropped.
    fn drain(&mut self, current_generation: u64) {
        for path in std::mem::take(&mut self.pending_order) {
            let (scheduled, bytes) = self.pending.remove(&path).expect("order and pending");
            if scheduled != current_generation {
                trace!("Dropping a cleared write to {}", path.display());
                continue;
            }
            if self.last_written.get(&path) == Some(&bytes) {
                continue;
            }
            if self.write(&path, &bytes) {
                self.last_written.insert(path, bytes);
            }
        }
    }

    /// Writes `bytes` to `path` and records the outcome: failures are logged and kept for
    /// the next flush, and a failed write leaves the remembered bytes untouched, so the next
    /// job for the path retries against the still-unmodified target.
    fn write(&mut self, path: &Path, bytes: &[u8]) -> bool {
        match write_file(path, bytes) {
            Ok(()) => true,
            Err(e) => {
                error!("Could not write {}: {e}", path.display());
                if self.failure.is_none() {
                    self.failure = Some(e);
                }
                false
            }
        }
    }
}

/// Replaces `path` with `bytes`: the target keeps its previous contents until the new bytes
/// are fully on disk, so an interrupted write can never leave a truncated file behind.
fn write_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = AtomicWriteFile::open(path)?;
    file.write_all(bytes)?;
    file.commit()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A unique scratch directory, so test runs never clobber each other's leftovers.
    fn scratch_dir(name: &str) -> PathBuf {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("bg-atomic-writer-{name}-{unique}"));
        std::fs::create_dir(&dir).expect("Couldn't create the scratch directory");
        dir
    }

    fn job(dir: &Path, name: &str, bytes: &[u8]) -> SaveJob {
        SaveJob {
            path: dir.join(name),
            bytes: bytes.to_vec(),
        }
    }

    fn writer() -> AtomicWriter {
        AtomicWriter::try_new().expect("Couldn't spawn the writer")
    }

    #[test]
    fn flush_writes_everything_queued_before_it() {
        let dir = scratch_dir("flush");
        let writer = writer();

        writer.schedule_write(job(&dir, "a", b"first"));
        writer.schedule_write(job(&dir, "b", b"second"));
        writer.flush().expect("the flush must succeed");

        assert_eq!(std::fs::read(dir.join("a")).unwrap(), b"first");
        assert_eq!(std::fs::read(dir.join("b")).unwrap(), b"second");

        // A flush with nothing queued behind it succeeds too.
        writer.flush().expect("an empty flush succeeds");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_newest_bytes_win_and_identical_bytes_are_skipped() {
        let dir = scratch_dir("skip");
        let writer = writer();

        writer.schedule_write(job(&dir, "f", b"old"));
        writer.schedule_write(job(&dir, "f", b"new"));
        writer.flush().unwrap();
        assert_eq!(std::fs::read(dir.join("f")).unwrap(), b"new");

        // Identical bytes are skipped: tamper with the file first, and the skipped write
        // leaves the tampered content untouched (an mtime-based check could not prove this).
        std::fs::write(dir.join("f"), b"tampered").unwrap();
        writer.schedule_write(job(&dir, "f", b"new"));
        writer.flush().unwrap();
        assert_eq!(std::fs::read(dir.join("f")).unwrap(), b"tampered");

        // Changed bytes write again, repairing the file; a shorter rewrite leaves no residue
        // of the longer previous contents, and no temporary file is left behind.
        writer.schedule_write(job(&dir, "f", b"x"));
        writer.flush().unwrap();
        assert_eq!(std::fs::read(dir.join("f")).unwrap(), b"x");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_task_always_lands_and_records_nothing() {
        let dir = scratch_dir("task");
        let writer = writer();

        writer.schedule_write(job(&dir, "f", b"recorded"));
        writer.flush().unwrap();

        // A task lands even for bytes identical to the last write: it never skips.
        std::fs::write(dir.join("f"), b"tampered").unwrap();
        writer.schedule_task(job(&dir, "f", b"tasked"));
        writer.flush().unwrap();
        assert_eq!(std::fs::read(dir.join("f")).unwrap(), b"tasked");

        // And it records nothing: the remembered bytes are still the ones the write
        // recorded, so an identical schedule_write keeps skipping around the task's bytes.
        std::fs::write(dir.join("f"), b"tampered").unwrap();
        writer.schedule_write(job(&dir, "f", b"recorded"));
        writer.flush().unwrap();
        assert_eq!(std::fs::read(dir.join("f")).unwrap(), b"tampered");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn tasks_run_in_queue_order_relative_to_writes() {
        let dir = scratch_dir("order");
        let writer = writer();

        // The write is held back for coalescing, but it must still land before the task
        // queued behind it.
        writer.schedule_write(job(&dir, "f", b"first"));
        writer.schedule_task(job(&dir, "f", b"second"));
        writer.flush().unwrap();
        assert_eq!(std::fs::read(dir.join("f")).unwrap(), b"second");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn forget_makes_the_next_write_land() {
        let dir = scratch_dir("forget");
        let writer = writer();

        writer.schedule_write(job(&dir, "f", b"same"));
        writer.flush().unwrap();

        std::fs::write(dir.join("f"), b"tampered").unwrap();
        writer.forget(dir.join("f"));
        writer.schedule_write(job(&dir, "f", b"same"));
        writer.flush().unwrap();
        assert_eq!(std::fs::read(dir.join("f")).unwrap(), b"same");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn forget_all_resets_every_path() {
        let dir = scratch_dir("forget-all");
        let writer = writer();

        writer.schedule_write(job(&dir, "a", b"one"));
        writer.schedule_write(job(&dir, "b", b"two"));
        writer.flush().unwrap();

        std::fs::write(dir.join("a"), b"tampered a").unwrap();
        std::fs::write(dir.join("b"), b"tampered b").unwrap();
        writer.forget_all();
        writer.schedule_write(job(&dir, "a", b"one"));
        writer.schedule_write(job(&dir, "b", b"two"));
        writer.flush().unwrap();
        assert_eq!(std::fs::read(dir.join("a")).unwrap(), b"one");
        assert_eq!(std::fs::read(dir.join("b")).unwrap(), b"two");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn clear_queue_keeps_the_remembered_bytes() {
        let dir = scratch_dir("clear");
        let writer = writer();

        writer.schedule_write(job(&dir, "f", b"kept"));
        writer.flush().unwrap();

        // Clearing an empty queue drops nothing and loses no memory: an identical
        // re-schedule after tampering still skips against the remembered bytes.
        writer.clear_queue();
        writer.flush().unwrap();
        std::fs::write(dir.join("f"), b"tampered").unwrap();
        writer.schedule_write(job(&dir, "f", b"kept"));
        writer.flush().unwrap();
        assert_eq!(std::fs::read(dir.join("f")).unwrap(), b"tampered");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn cleared_jobs_never_reach_the_disk() {
        // The generation stamp is what clear_queue advances; the loop compares it when the
        // drain runs, which covers jobs already dequeued but not yet written.
        let dir = scratch_dir("cleared");
        let generation = AtomicU64::new(0);
        let mut state = Loop::default();

        // A write sits in the pending drain when the queue gets cleared.
        state.apply(Message::Write(0, job(&dir, "f", b"dropped")), &generation);
        generation.fetch_add(1, Ordering::SeqCst);
        state.drain(generation.load(Ordering::SeqCst));
        // Jobs stamped with the old generation are dropped even after dequeueing.
        state.apply(Message::Task(0, job(&dir, "g", b"dropped")), &generation);
        state.apply(Message::Write(0, job(&dir, "h", b"dropped")), &generation);
        state.drain(generation.load(Ordering::SeqCst));

        assert!(!dir.join("f").exists(), "a cleared write must not land");
        assert!(!dir.join("g").exists(), "a cleared task must not land");
        assert!(
            !dir.join("h").exists(),
            "a write queued across a clear must not land"
        );
        assert!(state.failure.is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn flush_reports_write_failures_once() {
        let dir = scratch_dir("failure");
        let writer = writer();

        // No parent directory: the open fails inside the loop.
        writer.schedule_write(SaveJob {
            path: dir.join("missing").join("f"),
            bytes: b"never".to_vec(),
        });
        assert!(
            writer.flush().is_err(),
            "a failed write must surface at the flush"
        );
        // The failure was consumed by the previous flush.
        assert!(writer.flush().is_ok());
        assert!(!dir.join("missing").exists());

        std::fs::remove_dir_all(&dir).unwrap();
    }
}
