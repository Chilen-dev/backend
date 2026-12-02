mod config;
pub(crate) mod event_pipeline;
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

/// Why backend startup failed.
#[derive(Debug)]
pub enum InitError {
    /// The data directory could not be opened.
    DataDirInaccessible(String),
    /// The cache directory could not be opened.
    CacheDirInaccessible(String),
    /// The cover dispatcher could not be started.
    CoverLoopFailed(String),
    /// The audio sink could not be opened.
    SinkOpenFailed(String),
    /// The playback loop could not be started.
    PlaybackLoopFailed(String),
    /// The music library directory could not be read.
    LibrarySourceUnreadable(String),
    /// The indexer could not be started.
    IndexerFailed(String),
    /// The state saver could not be started.
    PersistenceFailed(String),
    /// A value separator is an empty string.
    EmptyValueSeparator,
    #[cfg(feature = "mpris")]
    #[cfg_attr(
        feature = "mpris",
        doc = "The [`mpris`] module could not be initialized."
    )]
    MprisLaunchFailed(String),
    /// The MPRIS identifier does not form a valid bus name.
    #[cfg(feature = "mpris")]
    InvalidMprisIdentifier(String),
    /// The MPRIS restart cooldown is below the minimum.
    #[cfg(feature = "mpris")]
    MprisRestartCooldownTooShort,
}

impl std::fmt::Display for InitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            InitError::DataDirInaccessible(e) => {
                write!(f, "The data directory is inaccessible: {e}")
            }
            InitError::CacheDirInaccessible(e) => {
                write!(f, "The cache directory is inaccessible: {e}")
            }
            InitError::CoverLoopFailed(e) => {
                write!(f, "Could not start the cover dispatcher: {e}")
            }
            InitError::SinkOpenFailed(e) => write!(f, "Could not open the audio sink: {e}"),
            InitError::PlaybackLoopFailed(e) => {
                write!(f, "Could not start the playback loop: {e}")
            }
            InitError::LibrarySourceUnreadable(e) => {
                write!(f, "The music library directory is unreadable: {e}")
            }
            InitError::IndexerFailed(e) => write!(f, "Could not start the indexer: {e}"),
            InitError::PersistenceFailed(e) => {
                write!(f, "Could not start the state saver: {e}")
            }
            InitError::EmptyValueSeparator => {
                write!(f, "Value separators must not be empty")
            }
            #[cfg(feature = "mpris")]
            InitError::MprisLaunchFailed(e) => write!(f, "Could not start the MPRIS server: {e}"),
            #[cfg(feature = "mpris")]
            InitError::InvalidMprisIdentifier(s) => {
                write!(f, "The MPRIS identifier {s:?} is not a valid bus name")
            }
            #[cfg(feature = "mpris")]
            InitError::MprisRestartCooldownTooShort => {
                write!(
                    f,
                    "The MPRIS restart cooldown must be at least five seconds"
                )
            }
        }
    }
}

impl std::error::Error for InitError {}

/// Handle to the backend.
///
/// The backend and its modules provide various methods that can be used to read and modify its
/// state. The backend sends back [events](Event) with the `handle_event` closure passed to
/// [`Backend::run`].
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
    /// Launches the backend with the given config and `handle_event` closure, and returns a handle to the backend.
    ///
    /// This function might fail with an [`InitError`] if the config provided was invalid, the
    /// specified directories were not readable or writable, the audio sink could not be opened, or
    /// if an IO error occured while spawning any of the worker threads.
    pub fn run(
        config: Config,
        handle_event: impl Fn(Event) + Send + 'static,
    ) -> Result<Self, InitError> {
        let paths = ResolvedPaths::try_new(config.cache_dir.clone(), config.data_dir.clone())?;

        let events = EventPipeline::new(handle_event);

        let sorter = Sorter::new(config.locale);

        let persistence = persistence::Persistence::try_new()?;

        let library = Arc::new(Library::try_new(
            config.library,
            paths.clone(),
            events.clone(),
            sorter.clone(),
            persistence.clone(),
        )?);
        library.request_indexing();

        let covers = Arc::new(CoverCache::try_new(
            config.covers,
            config.cache_dir,
            library.clone(),
            events.clone(),
        )?);

        #[cfg(feature = "mpris")]
        let (mpris_connection, player) = {
            let mpris_connection = MprisConnection::default();
            let player = Arc::new(Player::try_new(
                config.playback.clone(),
                library.clone(),
                covers.clone(),
                events.clone(),
                paths.clone(),
                persistence.clone(),
                &mpris_connection,
            )?);

            (mpris_connection, player)
        };
        #[cfg(not(feature = "mpris"))]
        let player = Arc::new(Player::try_new(
            config.playback.clone(),
            library.clone(),
            events.clone(),
            paths.clone(),
            persistence.clone(),
        )?);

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
    pub fn shutdown(self) -> Result<(), String> {
        info!("Flushing the backend state to disk");

        // Stop the loop before flushing so no writer can come after the flush.
        self.player.stop_loop();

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
