mod library;
mod playlist;
mod track;

use std::{
    fs::{read, read_dir, rename},
    path::{Path, PathBuf},
    sync::Arc,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime},
};

use log::{error, trace};
use serde::Deserialize;
use serde_json::Deserializer;

use crate::{
    Event,
    event_pipeline::EventPipeline,
    music_lib::{self, Error, indexer, library_file, sorting::Sorter},
};

pub use library::*;
pub use playlist::*;
pub use track::*;

/// Sequences quarantines within this process, so quarantine paths are unique even when two are
/// created within the same millisecond.
static CORRUPT_PATH_SEQ: AtomicU64 = AtomicU64::new(0);

/// Builds the quarantine path for a corrupt file.
///
/// The `corrupt-<millis>-<sequence>` suffix combines the wall clock with a process-local
/// sequence counter, so repeated quarantines of the same file - even within the same
/// millisecond, and even under a racing caller - can never collide and overwrite each other.
fn corrupt_path(path: &Path) -> PathBuf {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let sequence = CORRUPT_PATH_SEQ.fetch_add(1, Ordering::Relaxed);
    path.with_extension(format!("corrupt-{millis}-{sequence}"))
}

#[derive(Debug, Clone, PartialEq)]
pub enum Progress {
    /// First step of the loading process.
    ///
    /// The indexer finds files in the music library to index.
    ///
    /// This step usually takes under 100ms.
    FindingTracks,

    /// Second step of the loading process.
    ///
    /// The indexer goes through all of the found files and attempts to gather audio metadata from
    /// them. During this process track covers are also cached.
    ///
    /// This is the longest step of the loading process. The time it takes to complete this step
    /// heavily depends on on whether track covers are already cached (warm start) or not (cold
    /// start), and how many tracks are in the library.
    ///
    /// Eg. for my 908-track music library, cold start takes about 4.24s, and warm start just 0.26s.
    Indexing { progress: f32 },

    /// Third step of the loading process.
    ///
    /// After all the tracks have been gathered, the backend rebuilds the virtual library from the
    /// track tags. It rebuilds artists, albums and genres, as well as hash maps used to quickly
    /// find items in the music library.
    ///
    /// Usually takes under a 100ms, depending on library size.
    RebuildingLibrary,

    /// Fourth step of the loading process.
    ///
    /// The playlists are restored from disk.
    ///
    /// **NOTE**: This step is skipped if the `playlists` file is not present.
    RestoringState,

    /// The loading process has finished.
    Done,

    /// The loading process has failed irrecoverably and will not restart.
    Failed(Error),
}

/// Checks that the music directory can be indexed: the path exists, is a directory, and
/// can be read.
fn check_music_dir(dir: &Path) -> Result<(), String> {
    let meta = match std::fs::metadata(dir) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(format!("{dir:?} does not exist"));
        }
        Err(e) => return Err(format!("Could not inspect {dir:?}: {e}")),
    };
    if !meta.is_dir() {
        return Err(format!("{dir:?} is not a directory"));
    }
    if let Err(e) = read_dir(dir) {
        return Err(format!("Could not read {dir:?}: {e}"));
    }
    Ok(())
}

/// Indexes the music directory and merges the saved library state into the result.
///
/// Fails with [`Error::SourceUnreadable`] when the music directory cannot be read.
pub(crate) fn load(
    config: Arc<music_lib::ConfigCells>,
    data_dir: PathBuf,
    events: EventPipeline,
    sorter: Sorter,
) -> Result<LibraryState, Error> {
    trace!("Loading the music library");

    let music_dir = config.music_dir();
    if let Err(msg) = check_music_dir(&music_dir) {
        error!("{msg}");
        events.emit(Event::LibraryLoadFailed(msg.clone()));
        return Err(Error::SourceUnreadable(msg));
    }

    let time_start = SystemTime::now();

    let tracks = indexer::index(config, events.clone());

    let time_elapsed = time_start.elapsed().unwrap_or(Duration::from_secs(0));
    trace!(
        "Finished indexing the music directory in {:.2}s, found {} audio files",
        time_elapsed.as_secs_f64(),
        tracks.len()
    );

    let library_state = library_file(data_dir);

    trace!("Loading the library state from {library_state:?}");

    let exists = match library_state.try_exists() {
        Ok(exists) => exists,
        Err(e) => {
            let msg = format!("Could not check if the library exists: {e}");
            error!("{msg}");
            events.emit(Event::LibraryLoadFailed(msg.clone()));
            return Err(Error::StateNotReadable(msg));
        }
    };

    let lib = if exists {
        trace!("Restoring the library state");

        if !library_state.is_file() {
            let msg = format!("The item at {library_state:?} must be a file!");
            error!("{msg}");
            events.emit(Event::LibraryLoadFailed(msg.clone()));
            return Err(Error::StateNotReadable(msg));
        }

        let data = match read(&library_state) {
            Ok(data) => data,
            Err(e) => {
                let msg = format!("Could not read the library: {e}");
                events.emit(Event::LibraryLoadFailed(msg.clone()));
                return Err(Error::StateNotReadable(msg));
            }
        };

        match LibraryStateStored::deserialize(&mut Deserializer::from_slice(&data)) {
            Ok(lib) => LibraryState::load(
                lib,
                tracks.clone().into_iter().collect(),
                events.clone(),
                sorter,
            ),
            Err(e) => {
                // The contents are corrupt. Quarantine the file next to the original instead of
                // silently dropping user data, then start fresh.
                let quarantine_path = corrupt_path(&library_state);
                if let Err(rename_err) = rename(&library_state, &quarantine_path) {
                    error!("Could not quarantine the corrupt library file: {rename_err}");
                }
                error!(
                    "Could not decode the contents of the library state file: {e} - quarantined to {:?}, creating a new library",
                    quarantine_path
                );
                trace!("Creating a new library");
                LibraryState::new(tracks.into_iter().collect(), events.clone(), sorter)
            }
        }
    } else {
        trace!("The library file does not exist, creating a new library");
        LibraryState::new(tracks, events.clone(), sorter)
    };

    let time_elapsed = time_start.elapsed().unwrap_or(Duration::from_secs(0));
    trace!(
        "Done loading the music library in {:.2}s",
        time_elapsed.as_secs_f64()
    );

    Ok(lib)
}

#[cfg(test)]
mod tests {
    use super::*;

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

    // The source path is only checked when the library loads: construction must accept any
    // path, and neither step may create the directory behind the user's back.
    #[test]
    fn a_missing_music_dir_is_accepted_and_rejected_at_the_load_gate() {
        let base = std::env::temp_dir().join(format!("chilen_music_dir_{}", std::process::id()));
        let missing = base.join("missing");
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).expect("Couldn't create the scratch directory");
        let file = base.join("not_a_dir");
        std::fs::write(&file, b"x").expect("Couldn't write the scratch file");

        let config = music_lib::Config {
            music_dir: missing.clone(),
            ..Default::default()
        };
        let result = music_lib::ConfigCells::try_new(config);
        let cells = result.expect("Construction must accept any path");
        assert!(
            !missing.exists(),
            "Construction must not create the music directory"
        );

        assert!(
            check_music_dir(&cells.music_dir()).is_err(),
            "A missing path must be rejected"
        );
        assert!(
            check_music_dir(&file).is_err(),
            "A path that is not a directory must be rejected"
        );
        assert!(
            check_music_dir(&base).is_ok(),
            "A readable directory must pass"
        );

        let _ = std::fs::remove_dir_all(&base);
    }
}
