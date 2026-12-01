mod config;
pub(crate) mod event_pipeline;
pub mod indexer;
pub mod music_lib;
pub(crate) mod persistence;
pub mod playback;
#[cfg(test)]
mod tests;
pub(crate) mod utils;

use std::{path::PathBuf, sync::Arc};

use icu::collator::{Collator, options::CollatorOptions};

use crate::{
    event_pipeline::EventPipeline,
    music_lib::{
        Library, TrackId,
        covers::{self, CoverCache},
        sorting::COLLATOR,
    },
    playback::Player,
};

pub use config::*;
pub use event_pipeline::Event;

pub enum InitError {
    DataDirUnreadable(String),
    CacheDirUnreadable(String),
    Covers(covers::InitError),
    Playback(playback::InitError),
    Library(music_lib::InitError),
}

pub struct Backend {
    resolved_paths: ResolvedPaths,

    collator: Option<Collator>,
    library: Arc<Library>,
    player: Player,
    covers: CoverCache,
    events: EventPipeline,
}

impl Backend {
    pub fn run(
        config: Config,
        handle_event: impl Fn(Event) + Send + 'static,
    ) -> Result<Self, InitError> {
        let paths = ResolvedPaths::try_new(config.cache_dir.clone(), config.data_dir.clone())?;

        let collator = Collator::try_new(config.locale.clone().into(), CollatorOptions::default())
            .map(|c| c.static_to_owned())
            .ok();

        let library =
            Arc::new(Library::try_new(config.library, paths.clone()).map_err(InitError::Library)?);

        Ok(Self {
            resolved_paths: paths.clone(),

            collator,
            library: library.clone(),
            player: Player::try_new(config.playback, paths).map_err(InitError::Playback)?,
            covers: CoverCache::try_new(config.covers, config.cache_dir, library)
                .map_err(InitError::Covers)?,
            events: EventPipeline::new(handle_event),
        })
    }

    pub(crate) fn emit_event(&self, event: Event) {
        self.events.emit(event);
    }
}

// TODO: Sort this mess of a type
/// Chilen error type.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Error {
    ConfigNotInitialized,
    PathInaccessible(PathBuf),
    PathReadonly(PathBuf),
    NotADirectory(PathBuf),
    DirectoryCreationFailed(PathBuf, String),
    EmptyName,
    /// The audio player is not connected.
    ///
    /// This may happen if the device doesn't have an audio device or none of the audio devices are
    /// marked as default.
    PlayerNotConnected,
    /// The playback state is not initialized.
    StateNotInitialized,
    /// The queue is empty.
    QueueEmpty,
    /// The audio file could not be opened, has an unsupported format or is corrupt.
    SourceError,
    /// The player is already playing.
    PlayerPlaying,
    /// The player is already paused.
    PlayerPaused,
    /// Thrown when a client attempts to stop the player when it was already stopped or when a
    /// client attempts to seek while the player is stopped.
    PlayerStopped,
    /// Seek is not supported for the current audio source.
    SeekNotSupported,
    /// Cannot go to the previous track.
    ///
    /// This means that the current track is first in the queue and the
    /// [loop state](playback::LoopState) is set to [`LoopState::Off`](playback::LoopState::Off).
    CannotGoPrevious,
    /// Cannot go to the next track.
    ///
    /// This means that the current track is last in the queue and the
    /// [loop state](playback::LoopState) is set to [`LoopState::Off`](playback::LoopState).
    CannotGoNext,
    /// No track at this index.
    NoTrackAtIndex(usize),
    /// The player position could not be set because the duration provided was invalid.
    ///
    /// The player will additionally refuse to seek by 0s to prevent audio popping.
    InvalidDuration,
    /// Overflow detected while performing a seek operation.
    DurationOverflow,
    /// Could not complete the operation because a [playlist](music_lib::Playlist) with the
    /// provided name already exists.
    PlaylistExists,
    /// Could not perform the operation because the [music library](music_lib::MusicLibrary)
    /// is not initialized.
    ///
    /// This can happen if a command is sent to early and the music library is not yet initialized.
    LibraryNotInitialized,
    /// There is no [playlist](music_lib::Playlist) in the
    /// [music library](music_lib::MusicLibrary) with the provided name.
    UnknownPlaylist(String),
    /// The item index was out of bounds.
    IndexOutOfBounds,
    /// The list contained duplicate values.
    DuplicateItems,
    /// The track was not found in the music library.
    UnknownTrackPath(PathBuf),
    /// Could not read the contents of the library state file.
    StateNotReadable,
    /// Could not write the library state to a file.
    StateWriteFailed,
    /// The library state path is not a file.
    StateNotAFile,
    /// The path does not exist or access to it was denied.
    PathDoesNotExist,
    /// Could not find any audio files in the directory path.
    DirectoryWithNoTracks,
    /// Could not parse the M3U8 playlist.
    ///
    /// Please make sure that the playlist has the correct format and is not corrupted.
    PlaylistParsingError,
    /// Could not export the playlist to M3U8.
    ///
    /// This likely either means that the specified file path doesn't exists or is not writable.
    PlaylistExportFailed,
    /// Track with the given id does not exist in the library
    UnknownTrack {
        id: TrackId,
    },
    /// The filesystem path to the music library is not set.
    ///
    /// This can happen if the specified music directory doesn't exist or is unaccessible.
    LibraryPathUnset,
}

impl std::error::Error for Error {}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PlayerNotConnected => write!(f, "The audio player is not connected"),
            Self::StateNotInitialized => write!(f, "The playback state is not initialized"),
            Self::QueueEmpty => write!(f, "The queue is empty"),
            Self::SourceError => write!(
                f,
                "The audio file could not be opened, has an unsupported format or is corrupt"
            ),
            Self::PlayerPlaying => write!(f, "The player is already playing"),
            Self::PlayerPaused => write!(f, "The player is already paused"),
            Self::PlayerStopped => write!(f, "The player is stopped"),
            Self::SeekNotSupported => write!(f, "Seek is not supported"),
            Self::CannotGoPrevious => write!(f, "Cannot go to the previous track"),
            Self::CannotGoNext => write!(f, "Cannot go to the next track"),
            Self::NoTrackAtIndex(index) => write!(f, "No track was found at index {index}"),
            Self::InvalidDuration => write!(
                f,
                "The player position could not be set because the duration was invalid"
            ),
            Self::DurationOverflow => {
                write!(f, "Overflow detected while performing a seek operation")
            }
            Self::UnknownTrackPath(path) => {
                write!(
                    f,
                    "The track track doesn't exist the music library: {path:?}"
                )
            }
            Self::PlaylistExists => write!(f, "Playlist with this name already exists"),
            Self::LibraryNotInitialized => write!(f, "The music library is not initialized"),
            Self::UnknownPlaylist(name) => {
                write!(f, "There is no playlist with the name \"{name}\"")
            }
            Self::IndexOutOfBounds => write!(f, "The item index was out of bounds"),
            Self::DuplicateItems => write!(f, "The vector contained duplicate values"),
            Self::StateNotReadable => {
                write!(f, "Could not read the contents of the library state file")
            }
            Self::StateWriteFailed => write!(f, "Could not write the library state to a file"),
            Self::StateNotAFile => write!(f, "The library state path is not a file"),
            Self::PathDoesNotExist => {
                write!(f, "The path does not exist or access to it was denied")
            }
            Self::DirectoryWithNoTracks => {
                write!(f, "Could not find any audio files in the directory path")
            }
            Self::PlaylistParsingError => write!(f, "Could not parse the M3U8 playlist"),
            Self::PlaylistExportFailed => write!(f, "Could not export the playlist to M3U8"),
            Error::PathInaccessible(path_buf) => write!(f, "Path inaccessible: {path_buf:?}"),
            Error::PathReadonly(path_buf) => write!(f, "Path is readonly: {path_buf:?}"),
            Error::NotADirectory(path_buf) => {
                write!(f, "Expected this path to be a directory: {path_buf:?}")
            }
            Error::DirectoryCreationFailed(path_buf, e) => {
                write!(f, "Could not create a directory at {path_buf:?}: {e}")
            }
            Error::EmptyName => write!(f, "The name is empty"),
            Self::UnknownTrack { id } => {
                write!(f, "Track with id {id:?} does not exist in the library")
            }
            Self::LibraryPathUnset => write!(f, "The path to the music library is not set"),
            Self::ConfigNotInitialized => {
                write!(f, "The backend configuration is not initizalized")
            }
        }
    }
}

// static CONFIG: RwLock<Option<Arc<Config>>> = RwLock::new(None);

// #[cfg(test)]
// pub(crate) fn get_config() -> Arc<Config> {
//     let guard = CONFIG.read().unwrap();
//     guard.as_ref().unwrap().clone()
// }

// // TODO: Unused cached cover art cleanup here somewhere
// pub fn init(config: Config) -> Result<mpsc::Receiver<Event>, Error> {
//     let (sender, receiver) = mpsc::channel();
//     *EVENT_SENDER.write().unwrap() = Some(sender);

//     thread::spawn(|| {
//         *CONFIG.write().unwrap() = Some(Arc::new(config.clone()));
//         *COLLATOR.write().unwrap() =
//             match Collator::try_new(config.locale.clone().into(), CollatorOptions::default()) {
//                 Ok(c) => Some(Arc::new(c)),
//                 Err(e) => {
//                     error!("Could not initialize the collator, things will be unordered: {e}");
//                     None
//                 }
//             };

//         if let Err(e) = set_dirs(
//             config.data_dir,
//             config.cache_dir,
//             config.library.music_dir.clone(),
//         ) {
//             error!("Could not set the initial directories: {e}");
//             event_pipeline::emit(Event::LoadProgressChanged(music_lib::Progress::Failed(e)));
//             return;
//         }
//         if let Err(e) = music_lib::load(config.library.clone(), config.library.indexer) {
//             error!("Could not load the music library: {e}");
//             event_pipeline::emit(Event::LoadProgressChanged(music_lib::Progress::Failed(e)));
//             return;
//         }
//         playback::init(
//             #[cfg(feature = "mpris")]
//             config.identity,
//             #[cfg(feature = "mpris")]
//             config.identifier,
//         )
//     });

//     Ok(receiver)
// }

// // TODO: Should also acquire read locks to all important resources (eg. library) to make sure no
// // threads are writing anything to the drive.
// // It should also use a best-effort approach and close as much as possible
// /// Shut the daemon down gracefully.
// pub fn shutdown() -> Result<(), String> {
//     info!("Cleaning up on shutdown...");
//     let guard = playback::state::PLAYER_STATE.read().unwrap();
//     match guard.as_ref().cloned() {
//         Some(state) => {
//             if let Err(e) = playback::state::persistence::save_state(state) {
//                 error!("Couldn't save playback state on quit: {e}");
//                 return Err(e);
//             }
//         }
//         None => warn!("Player state is not initialized, maybe the daemon was closed too soon?"),
//     }
//     info!("Clean up completed");
//     Ok(())
// }
