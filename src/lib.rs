#![doc = include_str!("../README.md")]

pub mod config;
pub(crate) mod event_pipeline;
pub mod music_lib;
pub mod playback;
pub mod statistics;
#[cfg(test)]
mod tests;
pub(crate) mod utils;

use std::sync::{Arc, OnceLock, Weak};
#[cfg(feature = "mpris")]
use std::time::Duration;

use log::{error, info};

#[cfg(feature = "mpris")]
use crate::playback::mpris::{self, MprisConnection, MprisServer};
#[cfg(all(feature = "now-playing", target_os = "macos"))]
use crate::playback::now_playing::{self, NowPlaying, NowPlayingConnection};
#[cfg(all(feature = "smtc", target_os = "windows"))]
use crate::playback::smtc::{self, Smtc, SmtcConnection};
use crate::{
    event_pipeline::EventPipeline,
    music_lib::{Library, covers::CoverCache, sorting::Sorter},
    playback::Player,
    statistics::Statistics,
};

pub use config::*;
pub use event_pipeline::Event;

/// The process-wide allocator on Windows and macOS.
///
/// Linux keeps glibc's ptmalloc, tamed with `mallopt`/`malloc_trim` (see [`Backend::run`]
/// and the cover dispatcher). Windows and macOS have no equivalent knobs, so with the
/// `mimalloc` feature they embed mimalloc in the binary, whose options and [`collect`] play
/// those two roles there instead.
///
/// [`collect`]: mimalloc::collect
#[cfg(all(feature = "mimalloc", any(target_os = "windows", target_os = "macos")))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Why a backend lifecycle operation failed: startup, or the final state flush at shutdown.
#[derive(Debug)]
pub enum Error {
    /// The data directory could not be opened.
    DataDirInaccessible(String),
    /// The cache directory could not be opened.
    CacheDirInaccessible(String),
    /// The statistics directory could not be opened.
    StatsDirInaccessible(String),
    /// The cover dispatcher could not be started.
    CoverLoopFailed(String),
    /// The audio sink could not be opened.
    SinkOpenFailed(String),
    /// The playback loop could not be started.
    PlaybackLoopFailed(String),
    /// The indexer could not be started.
    IndexerFailed(String),
    /// The state saver could not be started.
    PersistenceFailed(String),
    /// The statistics module could not be started.
    StatsFailed(String),
    /// A value separator is an empty string.
    EmptyValueSeparator,
    /// The [`mpris`] module could not be initialized.
    #[cfg(feature = "mpris")]
    MprisLaunchFailed(String),
    /// The MPRIS identifier does not form a valid bus name.
    #[cfg(feature = "mpris")]
    InvalidMprisIdentifier(String),
    /// The MPRIS restart cooldown is below the minimum; the payload carries that minimum.
    #[cfg(feature = "mpris")]
    MprisRestartCooldownTooShort(Duration),
    /// Could not start the SMTC server.
    #[cfg(all(feature = "smtc", target_os = "windows"))]
    SmtcLaunchFailed(String),
    /// Could not start the Now Playing server.
    #[cfg(all(feature = "now-playing", target_os = "macos"))]
    NowPlayingLaunchFailed(String),
    /// One or more state flushes failed at shutdown. Each entry is a complete message;
    /// display joins them with `; `.
    FlushFailed(Vec<String>),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::DataDirInaccessible(e) => {
                write!(f, "The data directory is inaccessible: {e}")
            }
            Error::CacheDirInaccessible(e) => {
                write!(f, "The cache directory is inaccessible: {e}")
            }
            Error::StatsDirInaccessible(e) => write!(f, "The stats directory is inaccessible: {e}"),
            Error::CoverLoopFailed(e) => {
                write!(f, "Could not start the cover dispatcher: {e}")
            }
            Error::SinkOpenFailed(e) => write!(f, "Could not open the audio sink: {e}"),
            Error::PlaybackLoopFailed(e) => {
                write!(f, "Could not start the playback loop: {e}")
            }
            Error::IndexerFailed(e) => write!(f, "Could not start the indexer: {e}"),
            Error::PersistenceFailed(e) => {
                write!(f, "Could not start the state saver: {e}")
            }
            Error::StatsFailed(e) => write!(f, "Could not start the statistics module: {e}"),
            Error::EmptyValueSeparator => {
                write!(f, "Value separators must not be empty")
            }
            #[cfg(feature = "mpris")]
            Error::MprisLaunchFailed(e) => write!(f, "Could not start the MPRIS server: {e}"),
            #[cfg(feature = "mpris")]
            Error::InvalidMprisIdentifier(s) => {
                write!(f, "The MPRIS identifier {s:?} is not a valid bus name")
            }
            #[cfg(feature = "mpris")]
            Error::MprisRestartCooldownTooShort(minimum) => {
                write!(f, "The MPRIS restart cooldown must be at least {minimum:?}")
            }
            #[cfg(all(feature = "smtc", target_os = "windows"))]
            Error::SmtcLaunchFailed(e) => write!(f, "Could not start the SMTC server: {e}"),
            #[cfg(all(feature = "now-playing", target_os = "macos"))]
            Error::NowPlayingLaunchFailed(e) => {
                write!(f, "Could not start the Now Playing server: {e}")
            }
            Error::FlushFailed(failures) => write!(f, "{}", failures.join("; ")),
        }
    }
}

impl std::error::Error for Error {}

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
    /// Handle to the Windows media integration (SMTC).
    #[cfg(all(feature = "smtc", target_os = "windows"))]
    pub smtc: smtc::Smtc,
    /// Handle to the macOS media integration (Now Playing).
    #[cfg(all(feature = "now-playing", target_os = "macos"))]
    pub now_playing: now_playing::NowPlaying,
    /// Handle to the playback module.
    pub player: Arc<Player>,
    /// Handle to the statistics tracking module.
    pub statistics: Arc<Statistics>,
    /// Handle to the sorter module.
    pub sorter: Sorter,
    /// Handle to the lazy cover cache module.
    pub covers: Arc<CoverCache>,
    /// Handle to the background writer.
    persistence: bg_atomic_writer::AtomicWriter,
}

impl Backend {
    /// Launches the backend with the given config and `handle_event` closure, and returns a handle to the backend.
    ///
    /// This function might fail with an [`Error`] if the config provided was invalid, the
    /// specified directories were not readable or writable, the audio sink could not be opened, or
    /// if an IO error occured while spawning any of the worker threads.
    pub fn run(
        config: Config,
        handle_event: impl Fn(Event) + Send + 'static,
    ) -> Result<Self, Error> {
        // Keep worker allocations on the main glibc arena (linux-gnu) so freed pages can
        // be returned instead of pooling one arena per thread; must run before any worker
        // thread spawns.
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        unsafe {
            libc::mallopt(libc::M_ARENA_MAX, 1)
        };

        // Freed spans are decommitted back to the OS once they age past purge_delay. Lower it so
        // worker bursts give their pages back instead of pooling them.
        #[cfg(all(feature = "mimalloc", any(target_os = "windows", target_os = "macos")))]
        mimalloc::option_set(mimalloc::sys::mi_option_purge_delay, 100);

        let paths = ResolvedPaths::try_new(config.cache_dir.clone(), config.data_dir.clone())?;

        let sorter = Sorter::new(config.locale);

        let persistence = bg_atomic_writer::AtomicWriter::try_new()
            .map_err(|e| Error::PersistenceFailed(e.to_string()))?;

        let statistics = Arc::new(Statistics::try_new(&paths.data_dir, persistence.clone())?);

        // Statistics snapshots the library's track IDs on every library change, so this
        // event doubles as that module's input alongside the frontend's handler. The player
        // revalidates its current entry on the same event: a reload can remove the track
        // that is in play.
        #[cfg(all(feature = "smtc", target_os = "windows"))]
        let smtc_connection = SmtcConnection::default();
        #[cfg(all(feature = "smtc", target_os = "windows"))]
        let smtc_for_events = smtc_connection.dispatch.clone();
        #[cfg(all(feature = "now-playing", target_os = "macos"))]
        let now_playing_connection = NowPlayingConnection::default();
        #[cfg(all(feature = "now-playing", target_os = "macos"))]
        let now_playing_for_events = now_playing_connection.dispatch.clone();

        let stats_for_events = statistics.clone();
        let player_slot = Arc::new(OnceLock::<Weak<Player>>::new());
        let player_for_events = Arc::clone(&player_slot);
        let events = EventPipeline::new(move |event| {
            if matches!(event, Event::LibraryChanged) {
                stats_for_events.library_changed();
                if let Some(player) = player_for_events.get().and_then(Weak::upgrade) {
                    player.library_changed();
                }
            }
            #[cfg(feature = "mpris")]
            {
                if matches!(event, Event::CoverExtracted | Event::CoverCachePurged)
                    && let Some(player) = player_for_events.get().and_then(Weak::upgrade)
                {
                    player.refresh_mpris_metadata();
                }
            }
            #[cfg(all(feature = "smtc", target_os = "windows"))]
            if matches!(
                event,
                Event::PlayerStateChanged | Event::CoverExtracted | Event::CoverCachePurged
            ) {
                smtc_for_events.refresh();
            }
            #[cfg(all(feature = "now-playing", target_os = "macos"))]
            if matches!(
                event,
                Event::PlayerStateChanged | Event::CoverExtracted | Event::CoverCachePurged
            ) {
                now_playing_for_events.refresh();
            }
            handle_event(event);
        });

        let library = Arc::new(Library::try_new(
            config.library,
            paths.clone(),
            events.clone(),
            sorter.clone(),
            persistence.clone(),
        )?);
        statistics.attach_library(library.clone());
        library.request_indexing();

        let covers = Arc::new(CoverCache::try_new(
            config.covers,
            config.cache_dir,
            library.clone(),
            events.clone(),
            persistence.clone(),
        )?);

        #[cfg(feature = "mpris")]
        let (mpris_connection, player) = {
            let mpris_connection = MprisConnection::default();
            let player = Arc::new(Player::try_new(
                config.playback.clone(),
                library.clone(),
                events.clone(),
                paths.clone(),
                statistics.clone(),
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
            statistics.clone(),
            persistence.clone(),
        )?);

        let _ = player_slot.set(Arc::downgrade(&player));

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
            #[cfg(all(feature = "smtc", target_os = "windows"))]
            smtc: Smtc::try_new(player.clone(), covers.clone(), smtc_connection)?,
            #[cfg(all(feature = "now-playing", target_os = "macos"))]
            now_playing: NowPlaying::try_new(
                player.clone(),
                covers.clone(),
                now_playing_connection,
            )?,
            sorter,
            statistics,
            persistence,
        })
    }

    /// Flush all persistent state to disk and evict stale cover files before the process exits.
    pub fn shutdown(self) -> Result<(), Error> {
        info!("Flushing the state to disk");

        // Stop the loop before flushing so no writer can come after the flush.
        self.player.stop_loop();
        self.covers.shutdown();
        self.statistics.shutdown();

        let mut failures: Vec<String> = Vec::new();

        // The writes below may carry bytes newer than the writer has, so flush it first.
        if let Err(e) = self.persistence.flush() {
            let msg = format!("Could not flush the queued writes: {e}");
            error!("{msg}");
            failures.push(msg);
        }

        if let Err(e) = self.player.save_state_now() {
            error!("Could not flush the player state: {e}");
            failures.push(e.to_string());
        }
        if let Err(e) = self.library.save_now() {
            error!("Could not flush the library state: {e}");
            failures.push(e.to_string());
        }

        if failures.is_empty() {
            Ok(())
        } else {
            Err(Error::FlushFailed(failures))
        }
    }
}
