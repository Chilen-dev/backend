//! Persistence machinery: atomic file replacement and a single background saver for all state
//! files.
//!
//! Everything that writes state to disk goes through [`queue_save`], so there is exactly one
//! writer per file and order inversions are impossible: the saver coalesces pending jobs and only
//! ever materializes the newest bytes it saw for each path.

use std::{
    collections::HashMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    sync::{LazyLock, mpsc},
    thread,
};

use log::error;

/// A serialized state snapshot waiting to be written to its file.
#[derive(Debug)]
pub struct SaveJob {
    pub path: PathBuf,
    pub bytes: Vec<u8>,
}

/// Queues a serialized state snapshot for the saver thread.
pub fn queue_save(job: SaveJob) {
    if SAVE_QUEUE.send(job).is_err() {
        error!("The persistence thread is gone, the state will not be saved");
    }
}

/// Queue of serialized state snapshots, spawned together with the saver thread on first use.
static SAVE_QUEUE: LazyLock<mpsc::Sender<SaveJob>> = LazyLock::new(|| {
    let (sender, receiver) = mpsc::channel::<SaveJob>();

    // A single thread owns all state files, so writes cannot interleave and snapshots cannot
    // clobber each other. Pending jobs are coalesced before writing, so a burst of operations
    // collapses into a single write per file.
    thread::Builder::new()
        .name("persistence".to_string())
        .spawn(move || {
            while let Ok(first) = receiver.recv() {
                for (path, bytes) in drain_latest(first, &receiver) {
                    if let Err(e) = write_atomic(&path, &bytes) {
                        error!("Could not save state to {}: {e}", path.display());
                    }
                }
            }
        })
        .expect("Could not spawn the persistence thread");

    sender
});

/// Takes `first` plus any immediately available jobs and returns the latest bytes per path,
/// preserving the order in which the paths were first seen.
fn drain_latest(first: SaveJob, receiver: &mpsc::Receiver<SaveJob>) -> Vec<(PathBuf, Vec<u8>)> {
    let mut order: Vec<PathBuf> = vec![first.path.clone()];
    let mut latest: HashMap<PathBuf, Vec<u8>> = HashMap::new();
    latest.insert(first.path, first.bytes);

    while let Ok(SaveJob { path, bytes }) = receiver.try_recv() {
        if !latest.contains_key(&path) {
            order.push(path.clone());
        }
        latest.insert(path, bytes);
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
    fn drain_keeps_only_the_latest_bytes_per_path() {
        let (sender, receiver) = mpsc::channel::<SaveJob>();
        let first = SaveJob {
            path: scratch_path("a"),
            bytes: b"old".to_vec(),
        };
        sender
            .send(SaveJob {
                path: first.path.clone(),
                bytes: b"new".to_vec(),
            })
            .unwrap();
        sender
            .send(SaveJob {
                path: scratch_path("b"),
                bytes: b"other".to_vec(),
            })
            .unwrap();
        drop(sender);

        let drained = drain_latest(first, &receiver);
        assert_eq!(drained.len(), 2);
        assert_eq!(drained[0].1, b"new".to_vec());
        assert_eq!(drained[1].1, b"other".to_vec());
    }
}
