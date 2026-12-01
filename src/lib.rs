mod config;
pub(crate) mod event_pipeline;
pub mod indexer;
pub mod music_lib;
pub(crate) mod persistence;
pub mod playback;
#[cfg(test)]
mod tests;
pub(crate) mod utils;

use std::sync::Arc;

use log::{error, info};

#[cfg(feature = "mpris")]
use crate::playback::mpris::{self, MprisConnection, MprisServer};
use crate::{
    event_pipeline::EventPipeline,
    music_lib::{Library, covers::CoverCache, sorting::Sorter},
    playback::Player,
};

pub use config::*;
pub use event_pipeline::Event;

#[derive(Debug)]
pub enum InitError {
    DataDirInaccessible(String),
    CacheDirInaccessible(String),
    DirectoryInitializationFailed(String),
    CoverLoopFailed(String),
    SinkOpenFailed(String),
    PlaybackLoopFailed(String),
    LibrarySourceUnreadable(String),
    IndexerFailed(String),
    #[cfg(feature = "mpris")]
    #[cfg_attr(
        feature = "mpris",
        doc = "The [`mpris`] module could not be initialized."
    )]
    MprisLaunchFailed(String),
}

impl std::fmt::Display for InitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            InitError::DataDirInaccessible(_) => todo!(),
            InitError::CacheDirInaccessible(_) => todo!(),
            InitError::DirectoryInitializationFailed(_) => todo!(),
            InitError::CoverLoopFailed(_) => todo!(),
            InitError::SinkOpenFailed(_) => todo!(),
            InitError::PlaybackLoopFailed(_) => todo!(),
            InitError::LibrarySourceUnreadable(_) => todo!(),
            InitError::IndexerFailed(_) => todo!(),
            InitError::MprisLaunchFailed(_) => todo!(),
        }
    }
}

impl std::error::Error for InitError {}

/// Handle to the backend.
///
/// The backend and its modules provide various methods that can be used to read and modify te state
/// of the backend. The backend sends back [events](Event) with the `handle_event` function provided
/// in [`Backend::run`].
#[derive(Debug)]
pub struct Backend {
    /// Handle to the music library module.
    pub library: Arc<Library>,
    #[cfg(feature = "mpris")]
    #[cfg_attr(feature = "mpris", doc = "Handle to the MPRIS server.")]
    pub mpris: mpris::MprisServer,
    /// Handle to the playback module.
    pub player: Arc<Player>,
    /// Handle to the sorter module.
    pub sorter: Sorter,
    /// Handle to the lazy cover cache module.
    pub covers: Arc<CoverCache>,
}

impl Backend {
    /// Launches the backend with the given config and `handle_event` function, and returns a handle to the backend.
    ///
    /// This function might fail with an [`InitError`] if the config provided is invalid, the
    /// specified directories are not readable or writable, the audio sink could not be opened, or
    /// if an IO error occured while spawning any of the worker threads.
    pub fn run(
        config: Config,
        handle_event: impl Fn(Event) + Send + 'static,
    ) -> Result<Self, InitError> {
        let paths = ResolvedPaths::try_new(config.cache_dir.clone(), config.data_dir.clone())?;

        let events = EventPipeline::new(handle_event);

        let sorter = Sorter::new(config.locale);

        let library = Arc::new(Library::try_new(
            config.library,
            paths.clone(),
            events.clone(),
            sorter.clone(),
        )?);

        let covers = Arc::new(CoverCache::try_new(
            config.covers,
            config.cache_dir,
            library.clone(),
            events.clone(),
        )?);

        #[cfg(feature = "mpris")]
        let (mpris_connection, player) = {
            let mpris_connection = MprisConnection::new();
            let player = Arc::new(Player::try_new(
                config.playback.clone(),
                library.clone(),
                covers.clone(),
                events.clone(),
                paths.clone(),
                &mpris_connection,
            )?);

            (mpris_connection, player)
        };
        #[cfg(not(feature = "mpris"))]
        let player = Arc::new(
            Player::try_new(
                config.playback.clone(),
                library.clone(),
                events.clone(),
                paths.clone(),
            )
            .map_err(InitError::Playback)?,
        );

        Ok(Self {
            library: library.clone(),
            player: player.clone(),
            covers: covers.clone(),
            #[cfg(feature = "mpris")]
            mpris: MprisServer::try_new(
                config.playback.mpris,
                player.clone(),
                covers.clone(),
                events,
                mpris_connection,
            )?,
            sorter,
        })
    }

    /// Flush all persistent state to disk before the process exits.
    ///
    /// Consumes the backend. The threads it spawned are not joined - they exit with the
    /// process, and anything the saver writes afterwards is a duplicate of (or newer
    /// than) what is flushed here, so it cannot regress these writes.
    pub fn shutdown(self) -> Result<(), String> {
        info!("Flushing the backend state to disk");

        let mut errors: Vec<String> = Vec::new();
        if let Err(e) = self.player.save_state_now() {
            error!("Could not flush the player state: {e}");
            errors.push(format!("player state: {e}"));
        }
        if let Err(e) = self.library.save_now() {
            error!("Could not flush the library state: {e}");
            errors.push(format!("library: {e}"));
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
}

// // TODO: Sort this mess of a type
// /// Chilen error type.
// #[derive(Debug, Clone, PartialEq, Eq, Hash)]
// pub enum Error {
//     ConfigNotInitialized,
//     PathInaccessible(PathBuf),
//     PathReadonly(PathBuf),
//     NotADirectory(PathBuf),
//     DirectoryCreationFailed(PathBuf, String),
//     EmptyName,
//     /// The audio player is not connected.
//     ///
//     /// This may happen if the device doesn't have an audio device or none of the audio devices are
//     /// marked as default.
//     PlayerNotConnected,
//     /// The playback state is not initialized.
//     StateNotInitialized,
//     /// The queue is empty.
//     QueueEmpty,
//     /// The audio file could not be opened, has an unsupported format or is corrupt.
//     SourceError,
//     /// The player is already playing.
//     PlayerPlaying,
//     /// The player is already paused.
//     PlayerPaused,
//     /// Thrown when a client attempts to stop the player when it was already stopped or when a
//     /// client attempts to seek while the player is stopped.
//     PlayerStopped,
//     /// Seek is not supported for the current audio source.
//     SeekNotSupported,
//     /// Cannot go to the previous track.
//     ///
//     /// This means that the current track is first in the queue and the
//     /// [loop state](playback::LoopState) is set to [`LoopState::Off`](playback::LoopState::Off).
//     CannotGoPrevious,
//     /// Cannot go to the next track.
//     ///
//     /// This means that the current track is last in the queue and the
//     /// [loop state](playback::LoopState) is set to [`LoopState::Off`](playback::LoopState).
//     CannotGoNext,
//     /// No track at this index.
//     NoTrackAtIndex(usize),
//     /// The player position could not be set because the duration provided was invalid.
//     ///
//     /// The player will additionally refuse to seek by 0s to prevent audio popping.
//     InvalidDuration,
//     /// Overflow detected while performing a seek operation.
//     DurationOverflow,
//     /// Could not complete the operation because a [playlist](music_lib::Playlist) with the
//     /// provided name already exists.
//     PlaylistExists,
//     /// Could not perform the operation because the [music library](music_lib::MusicLibrary)
//     /// is not initialized.
//     ///
//     /// This can happen if a command is sent to early and the music library is not yet initialized.
//     LibraryNotInitialized,
//     /// There is no [playlist](music_lib::Playlist) in the
//     /// [music library](music_lib::MusicLibrary) with the provided name.
//     UnknownPlaylist(String),
//     /// The item index was out of bounds.
//     IndexOutOfBounds,
//     /// The list contained duplicate values.
//     DuplicateItems,
//     /// The track was not found in the music library.
//     UnknownTrackPath(PathBuf),
//     /// Could not read the contents of the library state file.
//     StateNotReadable,
//     /// Could not write the library state to a file.
//     StateWriteFailed,
//     /// The library state path is not a file.
//     StateNotAFile,
//     /// The path does not exist or access to it was denied.
//     PathDoesNotExist,
//     /// Could not find any audio files in the directory path.
//     DirectoryWithNoTracks,
//     /// Could not parse the M3U8 playlist.
//     ///
//     /// Please make sure that the playlist has the correct format and is not corrupted.
//     PlaylistParsingError,
//     /// Could not export the playlist to M3U8.
//     ///
//     /// This likely either means that the specified file path doesn't exists or is not writable.
//     PlaylistExportFailed,
//     /// Track with the given id does not exist in the library
//     UnknownTrack {
//         id: TrackId,
//     },
//     /// The filesystem path to the music library is not set.
//     ///
//     /// This can happen if the specified music directory doesn't exist or is unaccessible.
//     LibraryPathUnset,
// }

// impl std::error::Error for Error {}

// impl std::fmt::Display for Error {
//     fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
//         match self {
//             Self::PlayerNotConnected => write!(f, "The audio player is not connected"),
//             Self::StateNotInitialized => write!(f, "The playback state is not initialized"),
//             Self::QueueEmpty => write!(f, "The queue is empty"),
//             Self::SourceError => write!(
//                 f,
//                 "The audio file could not be opened, has an unsupported format or is corrupt"
//             ),
//             Self::PlayerPlaying => write!(f, "The player is already playing"),
//             Self::PlayerPaused => write!(f, "The player is already paused"),
//             Self::PlayerStopped => write!(f, "The player is stopped"),
//             Self::SeekNotSupported => write!(f, "Seek is not supported"),
//             Self::CannotGoPrevious => write!(f, "Cannot go to the previous track"),
//             Self::CannotGoNext => write!(f, "Cannot go to the next track"),
//             Self::NoTrackAtIndex(index) => write!(f, "No track was found at index {index}"),
//             Self::InvalidDuration => write!(
//                 f,
//                 "The player position could not be set because the duration was invalid"
//             ),
//             Self::DurationOverflow => {
//                 write!(f, "Overflow detected while performing a seek operation")
//             }
//             Self::UnknownTrackPath(path) => {
//                 write!(
//                     f,
//                     "The track track doesn't exist the music library: {path:?}"
//                 )
//             }
//             Self::PlaylistExists => write!(f, "Playlist with this name already exists"),
//             Self::LibraryNotInitialized => write!(f, "The music library is not initialized"),
//             Self::UnknownPlaylist(name) => {
//                 write!(f, "There is no playlist with the name \"{name}\"")
//             }
//             Self::IndexOutOfBounds => write!(f, "The item index was out of bounds"),
//             Self::DuplicateItems => write!(f, "The vector contained duplicate values"),
//             Self::StateNotReadable => {
//                 write!(f, "Could not read the contents of the library state file")
//             }
//             Self::StateWriteFailed => write!(f, "Could not write the library state to a file"),
//             Self::StateNotAFile => write!(f, "The library state path is not a file"),
//             Self::PathDoesNotExist => {
//                 write!(f, "The path does not exist or access to it was denied")
//             }
//             Self::DirectoryWithNoTracks => {
//                 write!(f, "Could not find any audio files in the directory path")
//             }
//             Self::PlaylistParsingError => write!(f, "Could not parse the M3U8 playlist"),
//             Self::PlaylistExportFailed => write!(f, "Could not export the playlist to M3U8"),
//             Error::PathInaccessible(path_buf) => write!(f, "Path inaccessible: {path_buf:?}"),
//             Error::PathReadonly(path_buf) => write!(f, "Path is readonly: {path_buf:?}"),
//             Error::NotADirectory(path_buf) => {
//                 write!(f, "Expected this path to be a directory: {path_buf:?}")
//             }
//             Error::DirectoryCreationFailed(path_buf, e) => {
//                 write!(f, "Could not create a directory at {path_buf:?}: {e}")
//             }
//             Error::EmptyName => write!(f, "The name is empty"),
//             Self::UnknownTrack { id } => {
//                 write!(f, "Track with id {id:?} does not exist in the library")
//             }
//             Self::LibraryPathUnset => write!(f, "The path to the music library is not set"),
//             Self::ConfigNotInitialized => {
//                 write!(f, "The backend configuration is not initizalized")
//             }
//         }
//     }
// }
