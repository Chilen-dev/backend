mod library;
mod playlist;
mod track;

use std::{
    fs::{read, rename},
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime},
};

use log::{error, trace};
use serde::Deserialize;
use serde_json::Deserializer;

use crate::{
    Error, Event,
    event_pipeline::EventPipeline,
    indexer,
    music_lib::{self, library_file, sorting::Sorter},
};

pub use library::*;
pub use playlist::*;
pub use track::*;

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

// FIX: This function hangs if if the `MusicLibrary` struct changes (and can't be deserialized)
/// Load the music library from the playlists file.
pub(crate) fn load(
    config: Arc<music_lib::ConfigCells>,
    data_dir: PathBuf,
    events: EventPipeline,
    sorter: Sorter,
) -> Result<MusicLibrary, Error> {
    trace!("Loading the music library");

    let time_start = SystemTime::now();

    let tracks = match indexer::index(config, events.clone()) {
        Ok(tracks) => tracks,
        Err(e) => {
            events.emit(Event::LibraryLoadFailed(e.to_string()));
            return Err(e);
        }
    };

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
            error!("Could not check if the library exists: {e}");
            events.emit(Event::LibraryLoadFailed(e.to_string()));
            return Err(Error::StateNotReadable);
        }
    };

    let lib = if exists {
        trace!("Restoring the library state");

        if !library_state.is_file() {
            error!("The item at {library_state:?} must be a file!");
            events.emit(Event::LibraryLoadFailed(format!(
                "The item at {library_state:?} must be a file!"
            )));
            return Err(Error::StateNotAFile);
        }

        let data = match read(&library_state) {
            Ok(data) => data,
            Err(e) => {
                error!("Could not read the library: {e}");
                events.emit(Event::LibraryLoadFailed(e.to_string()));
                return Err(Error::StateNotReadable);
            }
        };

        match MusicLibraryStored::deserialize(&mut Deserializer::from_slice(&data)) {
            Ok(lib) => MusicLibrary::load(
                lib,
                tracks.clone().into_iter().collect(),
                events.clone(),
                sorter,
            ),
            Err(e) => {
                // The contents are corrupt. Quarantine the file next to the original instead of
                // silently dropping user data, then start fresh.
                let quarantine_path = crate::persistence::corrupt_path(&library_state);
                if let Err(rename_err) = rename(&library_state, &quarantine_path) {
                    error!("Could not quarantine the corrupt library file: {rename_err}");
                }
                error!(
                    "Could not decode the contents of the library state file: {e} - quarantined to {:?}, creating a new library",
                    quarantine_path
                );
                trace!("Creating a new library");
                MusicLibrary::new(tracks.into_iter().collect(), events.clone(), sorter)
            }
        }
    } else {
        trace!("The library file does not exist, creating a new library");
        MusicLibrary::new(tracks, events.clone(), sorter)
    };

    // TODO: Don't actually send the entire struct
    events.emit(Event::LibraryChanged);

    let time_elapsed = time_start.elapsed().unwrap_or(Duration::from_secs(0));
    trace!(
        "Done loading the music library in {:.2}s",
        time_elapsed.as_secs_f64()
    );

    events.emit(Event::LoadProgressChanged(Progress::Done));

    Ok(lib)
}
