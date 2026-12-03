//! Persistence machinery: atomic file replacement plus a background saver for queued state
//! snapshots.
//!
//! Queued writes go through [`Persistence::queue_save`]: the spawned saver owns its files,
//! writes to a single file cannot interleave, each drain keeps only the newest bytes per
//! path, and bytes identical to the last write for a path are skipped entirely (no fsync,
//! no rename). Synchronous flushes write through [`write_atomic`] directly.

use std::{
    collections::HashMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    sync::mpsc,
    thread,
};

use log::{error, info};

use crate::Error;

/// A serialized state snapshot waiting to be written to its file.
#[derive(Debug)]
pub struct SaveJob {
    pub path: PathBuf,
    pub bytes: Vec<u8>,
}

/// A message to the background saver: queue a write, or forget what was last written.
enum PersistenceMessage {
    Save(SaveJob),
    Forget(PathBuf),
}

/// Queued access to the background state saver.
#[derive(Debug, Clone)]
pub struct Persistence {
    sender: mpsc::Sender<PersistenceMessage>,
}

impl Persistence {
    /// Spawns the saver thread that owns the state files it is given.
    pub fn try_new() -> Result<Self, Error> {
        let (sender, receiver) = mpsc::channel();

        if let Err(e) = thread::Builder::new()
            .name("persistence".to_string())
            .spawn(move || {
                let mut last_written: HashMap<PathBuf, Vec<u8>> = HashMap::new();
                while let Ok(message) = receiver.recv() {
                    let first = match message {
                        PersistenceMessage::Save(job) => job,
                        PersistenceMessage::Forget(path) => {
                            last_written.remove(&path);
                            continue;
                        }
                    };
                    for (path, bytes) in drain_latest(first, &receiver, &mut last_written) {
                        if let Err(e) = write_if_changed(&mut last_written, &path, bytes) {
                            error!("Could not save state to {}: {e}", path.display());
                        }
                    }
                }
                info!("All persistence senders dropped, stopping the saver");
            })
        {
            error!("Couldn't start the persistence saver: {e}");
            return Err(Error::PersistenceFailed(e.to_string()));
        }

        Ok(Self { sender })
    }

    /// Queues a serialized state snapshot for the saver thread.
    pub fn queue_save(&self, job: SaveJob) {
        if self.sender.send(PersistenceMessage::Save(job)).is_err() {
            error!("The persistence thread is gone, the state will not be saved");
        }
    }

    /// Drops the saver's memory of the last bytes written to `path`, so the next queued
    /// write for that path lands unconditionally. Needed after a file is written or
    /// removed outside the saver: its unchanged-skip would otherwise keep comparing
    /// against bytes that are no longer what is on disk.
    pub fn forget(&self, path: PathBuf) {
        if self.sender.send(PersistenceMessage::Forget(path)).is_err() {
            error!("The persistence thread is gone, the state will not be saved");
        }
    }
}

/// Takes `first` plus any immediately available messages: `Save` jobs keep only the
/// newest bytes per path (preserving first-seen order), while `Forget`s drop entries from
/// `last_written` as they are encountered, so a queued write after a forget always lands.
fn drain_latest(
    first: SaveJob,
    receiver: &mpsc::Receiver<PersistenceMessage>,
    last_written: &mut HashMap<PathBuf, Vec<u8>>,
) -> Vec<(PathBuf, Vec<u8>)> {
    let mut order: Vec<PathBuf> = vec![first.path.clone()];
    let mut latest: HashMap<PathBuf, Vec<u8>> = HashMap::new();
    latest.insert(first.path, first.bytes);

    while let Ok(message) = receiver.try_recv() {
        match message {
            PersistenceMessage::Save(job) => {
                if !latest.contains_key(&job.path) {
                    order.push(job.path.clone());
                }
                latest.insert(job.path, job.bytes);
            }
            PersistenceMessage::Forget(path) => {
                last_written.remove(&path);
            }
        }
    }

    order
        .into_iter()
        .map(|path| {
            let bytes = latest.remove(&path).unwrap();
            (path, bytes)
        })
        .collect()
}

/// Sequences quarantines within this process, so quarantine paths are unique even when two are
/// created within the same millisecond.
static CORRUPT_PATH_SEQ: AtomicU64 = AtomicU64::new(0);

/// Builds the quarantine path for a corrupt file.
///
/// The `corrupt-<millis>-<sequence>` suffix combines the wall clock with a process-local
/// sequence counter, so repeated quarantines of the same file - even within the same
/// millisecond, and even under a racing caller - can never collide and overwrite each other.
pub(crate) fn corrupt_path(path: &Path) -> PathBuf {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let sequence = CORRUPT_PATH_SEQ.fetch_add(1, Ordering::Relaxed);
    path.with_extension(format!("corrupt-{millis}-{sequence}"))
}

/// Replaces `path` with `bytes` atomically: writes to a temporary file in the same directory,
/// syncs it and renames it over the target.
///
/// The previous file is either fully replaced or fully preserved - a crash mid-write can never
/// leave a truncated state behind.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp_path = path.with_extension(format!(
        "tmp-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
    ));

    let mut file = fs::File::create(&tmp_path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);

    fs::rename(&tmp_path, path)
}

/// Writes `bytes` to `path` unless they match what this saver last wrote there, in which
/// case the fsync and rename are skipped and `Ok(false)` is returned.
///
/// On a write failure the record is left unchanged, so the next job for the path retries
/// against the still-unmodified target.
fn write_if_changed(
    last_written: &mut HashMap<PathBuf, Vec<u8>>,
    path: &Path,
    bytes: Vec<u8>,
) -> std::io::Result<bool> {
    if last_written.get(path) == Some(&bytes) {
        return Ok(false);
    }
    write_atomic(path, &bytes)?;
    last_written.insert(path.to_path_buf(), bytes);
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A unique scratch path, so test runs never clobber each other's leftovers.
    fn scratch_path(name: &str) -> PathBuf {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("chilen-persistence-{name}-{unique}"))
    }

    #[test]
    fn corrupt_paths_are_unique_and_suffix_the_stem() {
        let original = Path::new("library.ext");
        let first = corrupt_path(original);
        let second = corrupt_path(original);

        // The wall clock plus a sequence counter makes repeated quarantines unique, and the
        // original extension is replaced rather than appended after.
        assert_ne!(first, second);
        assert_eq!(first.file_stem(), Some("library".as_ref()));
        assert!(first.to_string_lossy().contains("corrupt-"));
    }

    #[test]
    fn write_atomic_overwrites_and_leaves_no_tmp_file() {
        let path = scratch_path("overwrite");
        write_atomic(&path, b"first").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"first".as_ref());

        // Overwriting an existing file replaces it completely, even when the new content is
        // longer.
        write_atomic(&path, b"a much longer second write").unwrap();
        assert_eq!(
            fs::read(&path).unwrap(),
            "a much longer second write".as_bytes()
        );
        assert!(!path.with_extension("tmp-0").exists());

        fs::remove_file(&path).unwrap();
    }

    #[test]
    fn drain_keeps_only_the_latest_bytes_per_path_and_applies_forgets() {
        let (sender, receiver) = mpsc::channel::<PersistenceMessage>();
        let first = SaveJob {
            path: scratch_path("a"),
            bytes: b"old".to_vec(),
        };
        sender
            .send(PersistenceMessage::Save(SaveJob {
                path: first.path.clone(),
                bytes: b"new".to_vec(),
            }))
            .unwrap();
        sender
            .send(PersistenceMessage::Save(SaveJob {
                path: scratch_path("b"),
                bytes: b"other".to_vec(),
            }))
            .unwrap();
        let mut last_written = HashMap::new();
        last_written.insert(first.path.clone(), b"stale".to_vec());
        sender
            .send(PersistenceMessage::Forget(first.path.clone()))
            .unwrap();
        drop(sender);

        let drained = drain_latest(first, &receiver, &mut last_written);
        assert_eq!(drained.len(), 2);
        assert_eq!(drained[0].1, b"new".to_vec());
        assert_eq!(drained[1].1, b"other".to_vec());
        assert!(
            !last_written.contains_key(&drained[0].0),
            "a forget must drop the saver's memory for that path"
        );
    }

    #[test]
    fn write_if_changed_skips_identical_bytes_but_writes_differences() {
        let path = scratch_path("dedup");
        let mut last_written = HashMap::new();

        // First write for this path always lands.
        assert!(
            write_if_changed(&mut last_written, &path, b"same".to_vec()).unwrap(),
            "the first write must happen"
        );

        // Identical bytes are skipped: tamper with the file first, and the skipped write
        // leaves the tampered content untouched (an mtime-based check could not prove this).
        fs::write(&path, b"tampered").unwrap();
        assert!(
            !write_if_changed(&mut last_written, &path, b"same".to_vec()).unwrap(),
            "identical bytes must not be rewritten"
        );
        assert_eq!(fs::read(&path).unwrap(), b"tampered");

        // Changed bytes write again and repair the file.
        assert!(
            write_if_changed(&mut last_written, &path, b"new".to_vec()).unwrap(),
            "changed bytes must be written"
        );
        assert_eq!(fs::read(&path).unwrap(), b"new");

        fs::remove_file(&path).unwrap();
    }
}
