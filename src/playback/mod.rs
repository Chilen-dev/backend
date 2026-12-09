pub mod config;
#[cfg(feature = "mpris")]
pub mod mpris;
mod queue;
pub(crate) mod state;
#[cfg(test)]
mod tests;

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock, RwLockReadGuard, mpsc},
    thread,
    time::Duration,
};

#[cfg(test)]
use std::sync::RwLockWriteGuard;

use log::{debug, error, info, trace, warn};
use serde::{Deserialize, Serialize};
use walkdir::WalkDir;

#[cfg(feature = "mpris")]
use crate::playback::mpris::MprisConnection;
use crate::{
    Event, ResolvedPaths,
    event_pipeline::EventPipeline,
    music_lib::{Library, Track, tracks_from_m3u8},
    persistence::Persistence,
    playback::state::persistence::{
        PlayerStateStored, RestoreError, background_save_state, read_cached_state, save_state,
        state_file,
    },
    statistics::Statistics,
};

pub use config::*;
pub use queue::*;
pub(crate) use state::PlayerState;

const MIN_SEEK_DELTA: Duration = Duration::from_secs(1);

/// Why a playback operation failed.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Error {
    // Queue navigation
    NoTrackAtIndex(usize),
    QueueEmpty,
    CannotGoNext,
    CannotGoPrevious,
    // Transport controls
    PlayerPlaying,
    PlayerPaused,
    PlayerStopped,
    SeekNotSupported,
    InvalidDuration,
    // Paths and sources handed to playback
    PathInaccessible(PathBuf),
    DirectoryWithNoTracks(PathBuf),
    EmptyM3UPlaylist,
    /// The playlist file could not be read or parsed.
    PlaylistLoadFailed(String),
    UnknownTrackPath(PathBuf),
    // Library lookups
    /// The music library is not initialized.
    ///
    /// All lookup errors originating from the [`Library`] module are assumed to be a result of an
    /// uninitialized library.
    LibraryNotInitialized,
    // Persistence
    /// Writing the player state to disk failed.
    StateWriteFailed(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::NoTrackAtIndex(i) => write!(f, "There is no track at index {i}"),
            Error::PlayerPlaying => write!(f, "The player is already playing"),
            Error::PlayerPaused => write!(f, "The player is already paused"),
            Error::PlayerStopped => write!(f, "The player is already stopped"),
            Error::QueueEmpty => write!(f, "The queue is empty"),
            Error::PathInaccessible(path) => {
                write!(f, "The path {path:?} is inaccessible or does not exist")
            }
            Error::DirectoryWithNoTracks(dir) => {
                write!(
                    f,
                    "The directory {dir:?} did not contain any indexable audio files"
                )
            }
            Error::LibraryNotInitialized => write!(f, "The music library is not initialized"),
            Error::EmptyM3UPlaylist => write!(
                f,
                "The playlist did not contain any tracks registered in the music library"
            ),
            Error::PlaylistLoadFailed(e) => write!(f, "Could not load the playlist: {e}"),
            Error::UnknownTrackPath(path) => {
                write!(f, "No track found for path {path:?} in the library")
            }
            Error::CannotGoNext => write!(f, "Cannot skip to the next track"),
            Error::CannotGoPrevious => write!(f, "Cannot go to the previous track"),
            Error::SeekNotSupported => write!(f, "Seeking is not supported"),
            Error::InvalidDuration => {
                write!(f, "The duration has to be at least {MIN_SEEK_DELTA:?}")
            }
            Error::StateWriteFailed(e) => write!(f, "Could not save the player state: {e}"),
        }
    }
}

impl std::error::Error for Error {}

/// Playback state of the player.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PlaybackState {
    /// The player is playing.
    Playing,
    /// The player is paused.
    Paused,
    /// The player is stopped.
    ///
    /// Playing will play the current track from the beginning.
    #[default]
    Stopped,
}

/// Specifies how the player loops playback.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LoopState {
    /// The playback will stop when there are no more tracks to play.
    #[default]
    Off,
    /// The playback will loop through the entire queue.
    Playlist,
    /// The current track will start again from the beginning once it has finished playing.
    Track,
}

impl LoopState {
    pub fn cycle(&self) -> Self {
        match self {
            Self::Off => Self::Playlist,
            Self::Playlist => Self::Track,
            Self::Track => Self::Off,
        }
    }
}
/// Shuffle state of the player.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ShuffleState {
    /// Play tracks in their original order.
    ///
    /// For example tracks from a playlist will be played in the order they appear in the playlist.
    #[default]
    Off,
    /// Shuffle the tracks in the queue.
    On,
}

impl ShuffleState {
    pub fn enabled(&self) -> bool {
        self == &Self::On
    }

    pub fn toggle(self) -> Self {
        match self {
            Self::Off => Self::On,
            Self::On => Self::Off,
        }
    }
}

/// Signed duration type used for seeking.
///
/// This is just a bare bones type that shouldn't be used as a [`Duration`] replacement in most
/// cases.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SignedDuration {
    Positive(Duration),
    Negative(Duration),
}

impl SignedDuration {
    pub fn from_secs<T: Into<i64> + Copy>(secs: T) -> SignedDuration {
        let secs = secs.into();
        // `unsigned_abs` stays defined for `i64::MIN`, where `abs` would overflow.
        let magnitude = secs.unsigned_abs();
        if secs < 0 {
            SignedDuration::Negative(Duration::from_secs(magnitude))
        } else {
            SignedDuration::Positive(Duration::from_secs(magnitude))
        }
    }
}

/// Player volume.
///
/// Values passed to this struct will be clamped between `0.0` (no sound at all) and `1.0`
/// (regular volume). A `NaN` input becomes `0.0`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct PlayerVolume {
    volume: f64,
}

impl Default for PlayerVolume {
    fn default() -> Self {
        Self { volume: 1.0 }
    }
}

impl PlayerVolume {
    /// Clamps into `[0.0, 1.0]`; `NaN` cannot be clamped, so it becomes silence.
    fn sanitize(volume: f64) -> f64 {
        if volume.is_nan() {
            0.0
        } else {
            volume.clamp(0.0, 1.0)
        }
    }

    /// Create a new [`PlayerVolume`] struct with the specified volume.
    ///
    /// The passed `volume` parameter will be clamped between `0.0` and `1.0`.
    pub fn new(volume: f64) -> Self {
        Self {
            volume: Self::sanitize(volume),
        }
    }

    /// Set the volume.
    ///
    /// The passed `volume` parameter will be clamped between 0.0 and 1.0.
    pub fn set(&mut self, volume: f64) {
        self.volume = Self::sanitize(volume);
    }

    /// Get the wrapped value.
    pub fn get(&self) -> f64 {
        self.volume
    }
}

pub struct Player {
    player_handle: Arc<rodio::Player>,
    /// The device sink owning the OS audio stream; dropping it stops all audio, so it
    /// lives exactly as long as this handle (opened in [`Player::try_new`]). Never read,
    /// held purely for its `Drop`.
    _device_sink: rodio::MixerDeviceSink,
    library: Arc<Library>,
    state: Arc<RwLock<PlayerState>>,
    config: ConfigCells,
    paths: ResolvedPaths,
    persistence: Persistence,
    dispatch: mpsc::Sender<Command>,
    loop_handle: Mutex<Option<thread::JoinHandle<()>>>,
}

// Identity-only: the player owns threads, sinks and locks - print the type, not the guts.
impl std::fmt::Debug for Player {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Player").finish_non_exhaustive()
    }
}

impl Player {
    /// When seeking, if the resulting position would result in a value smaller than this threshold,
    /// set the position to 0s.
    ///
    /// Similarly, if the difference between the duration of the current track and the resulting
    /// position would be smaller than this value, skip to the next track.
    ///
    /// This is to avoid the track not playing from the start when the user likely intends to seek
    /// to the start or playing for a split second when the user likely meant to skip to the next
    /// track by seeking forward.
    const SEEK_ROUND_THRESHOLD: Duration = Duration::from_secs(1);

    /// Read access to the audio player handle.
    fn player_handle(&self) -> &rodio::Player {
        &self.player_handle
    }

    /// Reads the [`PlayerState`], acquiring the lock here so call sites cannot forget it.
    fn player_state_ref(&self) -> RwLockReadGuard<'_, PlayerState> {
        self.state.read().unwrap()
    }

    /// The mutable counterpart of [`Player::player_state_ref`]. The playback loop is the
    /// only writer in production; tests use this to arrange fixtures directly.
    #[cfg(test)]
    fn player_state_mut(&self) -> RwLockWriteGuard<'_, PlayerState> {
        self.state.write().unwrap()
    }

    /// Flush the player state to disk synchronously.
    ///
    /// The background saver's queue may not be drained before process exit, so
    /// `Backend::shutdown` writes the current state directly through [`save_state`].
    pub(crate) fn save_state_now(&self) -> Result<(), Error> {
        let state = self.player_state_ref().clone();
        let cache_dir = self.paths.cache_dir.clone();
        save_state(state, cache_dir.clone())?;
        // This write bypassed the saver, so drop its memory of the path: the unchanged-skip
        // would otherwise keep comparing against bytes that are no longer on disk.
        self.persistence.forget(state_file(cache_dir));
        Ok(())
    }

    /// Signals the playback loop to exit and waits for it to finish the current command.
    pub(crate) fn stop_loop(&self) {
        let _ = self.dispatch.send(Command::Shutdown);
        if let Some(handle) = self.loop_handle.lock().unwrap().take()
            && let Err(e) = handle.join()
        {
            error!("The playback loop panicked during shutdown: {e:?}");
        }
    }

    /// Hands a command to the playback loop.
    fn send_command(&self, command: Command) {
        if self.dispatch.send(command).is_err() {
            warn!("The playback loop is not running; command dropped");
        }
    }

    /// Waits until the loop has executed every command sent so far. Test-only: commands
    /// are asynchronous, so assertions need a barrier. Never call while holding a state
    /// guard, or the loop blocks on the lock this thread holds.
    #[cfg(test)]
    pub(crate) fn pump(&self) {
        let (tx, rx) = mpsc::channel();
        if self.dispatch.send(Command::Barrier(tx)).is_err() {
            return;
        }
        let _ = rx.recv();
    }

    /// Test-only: reset to a fresh, muted state with a stopped sink.
    #[cfg(test)]
    pub(crate) fn reset_for_tests(&self) {
        self.player_handle().set_volume(0.0);
        self.player_handle().stop();
        let mut state = self.player_state_mut();
        *state = PlayerState::mock();
        state.set_player_volume(PlayerVolume::new(0.0));
    }

    pub(crate) fn try_new(
        config: Config,
        library: Arc<Library>,
        events: EventPipeline,
        paths: ResolvedPaths,
        statistics: Arc<Statistics>,
        persistence: Persistence,
        #[cfg(feature = "mpris")] mpris_connection: &MprisConnection,
    ) -> Result<Self, crate::Error> {
        trace!("Initializing the playback module");

        // Resolving the cached queue needs the library, which the indexer installs later.
        let (pending_restore, cache_corrupt) = match read_cached_state(paths.cache_dir.clone()) {
            Ok(stored) => {
                if stored.is_some() {
                    debug!("Decoded the cached player state; it applies once the library loads");
                }
                (stored, false)
            }
            Err(RestoreError::Unreadable(e)) => {
                error!("Could not restore player state from cache: {e}");
                (None, false)
            }
            Err(RestoreError::Corrupt(e)) => {
                error!("Player state cache is corrupt, recreating: {e}");
                (None, true)
            }
        };

        #[cfg(feature = "mpris")]
        let state = PlayerState::empty(events.clone(), mpris_connection.dispatch.clone());
        #[cfg(not(feature = "mpris"))]
        let state = PlayerState::empty(events.clone());
        if cache_corrupt {
            debug!("Creating a new state and attempting to save it in cache");
            background_save_state(&persistence, state.clone(), paths.cache_dir.clone());
        }
        trace!("Player state ready!");

        // TODO: This doesn't seem to default to the sample rate of the audio device?
        // TODO: Allow setting custom sinks
        let mut handle = match rodio::DeviceSinkBuilder::open_default_sink() {
            Ok(sink) => sink,
            Err(e) => {
                error!("Could not open the default sink: {e}");
                return Err(crate::Error::SinkOpenFailed(e.to_string()));
            }
        };
        // Ownership is deliberate (the `device_sink` field keeps the stream alive), so
        // rodio's drop warning would only ever fire at a clean shutdown.
        handle.log_on_drop(false);
        let player = rodio::Player::connect_new(handle.mixer());
        player.set_volume(state.player_volume.get());
        let player = Arc::new(player);
        trace!("Player handle initialized, audio playback should work fine!");

        events.emit(Event::PlayerStateChanged);

        trace!("Playback module initialized");

        let state = Arc::new(RwLock::new(state));
        let (dispatch, command_receiver) = mpsc::channel();
        let loop_handle = {
            let player = player.clone();
            let state = state.clone();
            let cache_dir = paths.cache_dir.clone();
            let persistence = persistence.clone();
            let library = library.clone();
            thread::Builder::new()
                .name("playback_loop".to_owned())
                .spawn(move || {
                    playback_loop(
                        player,
                        state,
                        cache_dir,
                        statistics,
                        persistence,
                        library,
                        command_receiver,
                    )
                })
        };
        let loop_handle = match loop_handle {
            Ok(handle) => Mutex::new(Some(handle)),
            Err(e) => {
                error!("Could not start the playback loop: {e}");
                return Err(crate::Error::PlaybackLoopFailed(e.to_string()));
            }
        };

        if let Some(stored) = pending_restore {
            let ready = library.ready_receiver();
            let sender = dispatch.clone();
            if let Err(e) = thread::Builder::new()
                .name("player_state_restore".to_owned())
                .spawn(move || {
                    // Wakes on the indexer's install, or errors when the library handle
                    // is dropped without ever loading; either way nothing is overwritten.
                    if ready.recv().is_err() {
                        trace!("The library never loaded; keeping the cached player state");
                    } else if sender.send(Command::RestoreStored(stored)).is_err() {
                        trace!("The playback loop is gone; keeping the cached player state");
                    }
                })
            {
                error!("Couldn't start the player state restore: {e}");
            }
        }

        Ok(Self {
            player_handle: player,
            _device_sink: handle,
            library,
            state,
            config: ConfigCells::new(config),
            paths,
            persistence,
            dispatch,
            loop_handle,
        })
    }

    /// Play the current track or a track at a specified index in the queue.
    pub fn play(&self, index: Option<usize>) -> Result<(), Error> {
        if let Some(id) = index {
            trace!("Playing a track at index {id}");
            if id >= self.player_state_ref().tracks.len() {
                error!("No track at index {id}");
                return Err(Error::NoTrackAtIndex(id));
            }
        } else {
            trace!("Playing the current media");
            {
                let state = self.player_state_ref();
                if state.playback_state == PlaybackState::Playing {
                    return Err(Error::PlayerPlaying);
                }
                if state.queue_empty() {
                    return Err(Error::QueueEmpty);
                }
            }
        }
        self.send_command(Command::Play(index));
        Ok(())
    }

    pub fn pause(&self) -> Result<(), Error> {
        trace!("Pausing the current media");
        if self.player_state_ref().playback_state == PlaybackState::Paused {
            return Err(Error::PlayerPaused);
        }
        self.send_command(Command::Pause);
        Ok(())
    }

    pub fn stop(&self) -> Result<(), Error> {
        trace!("Stopping the playback");
        if self.player_state_ref().playback_state == PlaybackState::Stopped {
            return Err(Error::PlayerStopped);
        }
        self.send_command(Command::Stop);
        Ok(())
    }

    pub fn toggle_playing(&self) -> Result<(), Error> {
        trace!("Toggling playback state");
        let state = self.player_state_ref();
        let playback_state = state.playback_state;

        match playback_state {
            PlaybackState::Paused => {
                drop(state);
                self.play(None)
            }
            PlaybackState::Playing => {
                drop(state);
                self.pause()
            }
            PlaybackState::Stopped => {
                if state.current().is_some() {
                    let pos = state.position;
                    drop(state);
                    self.play(Some(pos))
                } else {
                    Err(Error::QueueEmpty)
                }
            }
        }
    }

    /// The current playback state: playing, paused, or stopped.
    pub fn playback_state(&self) -> PlaybackState {
        self.player_state_ref().playback_state
    }

    /// The current repeat mode.
    pub fn loop_state(&self) -> LoopState {
        self.player_state_ref().loop_state
    }

    /// Whether shuffling is on or off.
    pub fn shuffle_state(&self) -> ShuffleState {
        self.player_state_ref().shuffle_state
    }

    /// The playback position within the current track.
    pub fn position(&self) -> Duration {
        self.player_state_ref().player_position
    }

    /// The sink's volume.
    pub fn volume(&self) -> PlayerVolume {
        PlayerVolume::new(self.player_handle().volume())
    }

    /// Whether playback can be started.
    pub fn can_play(&self) -> bool {
        self.player_state_ref().can_play()
    }

    /// Whether playback can be paused.
    pub fn can_pause(&self) -> bool {
        self.player_state_ref().can_pause()
    }

    /// Whether [`Self::toggle_playing`] would succeed right now: the probe for enabling
    /// a play/pause control without issuing the command.
    pub fn can_toggle_playing(&self) -> bool {
        self.player_state_ref().can_toggle_playing()
    }

    /// Whether skipping to the next track is possible.
    pub fn can_go_next(&self) -> bool {
        self.player_state_ref().can_go_next()
    }

    /// Whether [`Self::skip_previous`] would do something: with loop off, a step past
    /// the first track, or a restart of the current one once past the rewind threshold.
    pub fn can_go_previous(&self) -> bool {
        let state = self.player_state_ref();
        if state.can_go_previous() {
            return true;
        }
        let Some(threshold) = self.config.rewind_threshold() else {
            return false;
        };
        !state.queue_empty() && state.player_position > threshold
    }

    /// Whether seeking within the current track is possible.
    pub fn can_seek(&self) -> bool {
        self.player_state_ref().can_seek()
    }

    /// The index of the current track within the queue.
    pub fn queue_position(&self) -> usize {
        self.player_state_ref().position
    }

    /// A clone of the queue in play order: shuffled when shuffle is on, so indexing it
    /// at [`Self::queue_position`] yields the current track while the queue is non-empty.
    pub fn tracks(&self) -> Vec<Arc<Track>> {
        self.player_state_ref().queue_tracks()
    }

    /// Maps an index in the queue to that track's index in the unshuffled order.
    ///
    /// The identity when shuffle is off; [`None`] when the index is out of bounds.
    pub fn real_track_index(&self, index: usize) -> Option<usize> {
        self.player_state_ref().real_track_index(index)
    }

    /// The unshuffled index of the currently playing track: what
    /// [`Self::real_track_index`] returns for [`Self::queue_position`]. [`None`] when the
    /// queue is empty.
    pub fn real_queue_index(&self) -> Option<usize> {
        self.player_state_ref().real_queue_index()
    }

    /// Where the current queue came from.
    pub fn queue_source(&self) -> QueueSource {
        self.player_state_ref().queue_source.clone()
    }

    /// The number of tracks in the queue: the length of [`Self::tracks`], so `0` means
    /// empty and every index below the returned value is a valid queue index.
    pub fn queue_len(&self) -> usize {
        self.player_state_ref().queue_len()
    }

    /// Whether the queue holds no tracks.
    pub fn queue_empty(&self) -> bool {
        self.player_state_ref().queue_empty()
    }

    /// The current track, shuffle-aware.
    pub fn current(&self) -> Option<Arc<Track>> {
        self.player_state_ref().current().cloned()
    }

    /// Whether playback is stopped.
    pub fn stopped(&self) -> bool {
        self.player_state_ref().stopped()
    }

    /// Whether the sink is paused.
    pub fn is_paused(&self) -> bool {
        self.player_state_ref().is_paused()
    }

    // TEST: Add tests for this
    /// Opens a URI that can either be a track, a directory with tracks, or an M3U8 playlist file.
    pub fn open_uri(&self, uri: &Path) -> Result<(), Error> {
        trace!("Opening URI {uri:?}");
        match uri.try_exists() {
            Ok(exists) => {
                if !exists {
                    return Err(Error::PathInaccessible(uri.to_path_buf()));
                }
            }
            Err(e) => {
                error!("Could not check if the URI {uri:?} exists: {e}");
                return Err(Error::PathInaccessible(uri.to_path_buf()));
            }
        }
        if uri.is_dir() {
            trace!("The provided URI {uri:?} is a directory, indexing it");

            let mut files = Vec::new();
            let label = uri.to_string_lossy().to_string();
            for result in WalkDir::new(uri).into_iter() {
                let entry = match result {
                    Ok(entry) => entry,
                    Err(e) => {
                        warn!("Error while trying to access the file: {e}");
                        continue;
                    }
                };

                match entry.metadata() {
                    Ok(meta) => {
                        if meta.is_file() {
                            files.push(PathBuf::from(entry.path()));
                        }
                    }
                    Err(e) => {
                        warn!("Could not get path metadata: {e}");
                        continue;
                    }
                };
            }

            let result = self
                .library
                .tracks_from_paths(&files.iter().map(|p| p.as_path()).collect::<Vec<_>>());
            match result {
                Ok(result) => {
                    if result.matched.is_empty() {
                        let e = Error::DirectoryWithNoTracks(uri.to_path_buf());
                        error!("{e}");
                        Err(e)
                    } else {
                        self.set_queue(Queue::Custom {
                            label,
                            tracks: result.matched,
                        })
                    }
                }
                Err(e) => {
                    error!("Could not lookup tracks by paths: {e}");
                    Err(Error::LibraryNotInitialized)
                }
            }
        } else {
            trace!(
                "The provided URI {uri:?} is a file, so we're either opening an audio file or a playlist"
            );
            match tracks_from_m3u8(uri) {
                Ok(Some(paths)) => {
                    trace!("Loaded M3U8 playlist {uri:?}");
                    let result = self
                        .library
                        .tracks_from_paths(&paths.iter().map(|p| p.as_path()).collect::<Vec<_>>());
                    return match result {
                        Ok(result) => {
                            if !result.matched.is_empty() {
                                self.set_queue(Queue::Custom {
                                    label: uri.to_string_lossy().to_string(),
                                    tracks: result.matched,
                                })
                            } else {
                                error!("The playlist {uri:?} has no tracks");
                                Err(Error::EmptyM3UPlaylist)
                            }
                        }
                        Err(e) => {
                            error!("Could not lookup tracks by paths: {e}");
                            Err(Error::LibraryNotInitialized)
                        }
                    };
                }
                Ok(None) => trace!("The file does not appear to be an M3U8 playlist"),
                Err(crate::music_lib::Error::PlaylistParseFailed(e)) => {
                    let err = Error::PlaylistLoadFailed(e);
                    error!("Couldn't load the playlist {uri:?}: {err}");
                    return Err(err);
                }
                Err(e) => {
                    warn!("Couldn't read {uri:?} to classify it: {e}; trying it as a track");
                }
            }
            let label = uri.to_string_lossy().to_string();

            let track = match self.library.track_from_path(uri) {
                Ok(track) => {
                    if let Some(track) = track {
                        track
                    } else {
                        let e = Error::UnknownTrackPath(uri.to_path_buf());
                        error!("Couldn't open URI: {e}");
                        return Err(e);
                    }
                }
                Err(e) => {
                    error!("Could not lookup track by path: {e}");
                    return Err(Error::LibraryNotInitialized);
                }
            };
            self.set_queue(Queue::Custom {
                label,
                tracks: vec![track],
            })
        }
    }

    /// Set a new queue and play a track at a specific index in that queue.
    ///
    /// If the index is unspecified, then it will be reset to 0. Additionally, if shuffle is enabled,
    /// the queue will be shuffled fully, meaning that setting a new queue without specifying the index
    /// while shuffle is enabled will start the queue from a random track.
    ///
    /// If the index is specified, then playback will start from the track at index in the queue, even
    /// if shuffle is enabled.
    pub fn play_new_queue(
        &self,
        queue: impl Into<Queue>,
        index: Option<usize>,
    ) -> Result<(), Error> {
        self.send_command(Command::PlayNewQueue(queue.into(), index));
        Ok(())
    }

    /// Set the queue to a list of tracks.
    ///
    /// Note that if shuffle is enabled, the queue will be shuffled immediately after setting it. For
    /// that reason, please use [`Self::play_new_queue`] for setting the queue and then playing a
    /// track at a specific index in that queue.
    pub fn set_queue(&self, queue: impl Into<Queue>) -> Result<(), Error> {
        trace!("Setting a new queue");
        self.send_command(Command::SetQueue(queue.into()));
        Ok(())
    }

    pub fn append_to_queue(&self, queue: Vec<Arc<Track>>) {
        trace!("Appending tracks to queue");
        self.send_command(Command::AppendQueue(queue));
    }

    pub fn remove_from_queue(&self, indices: Vec<usize>) -> Result<(), Error> {
        trace!("Removing {} tracks from queue", indices.len());
        let length = self.player_state_ref().tracks.len();
        if let Some(bad) = indices
            .iter()
            .copied()
            .filter(|&index| index >= length)
            .min()
        {
            error!("Cannot remove tracks from the queue: Track index {bad} is out of bounds");
            return Err(Error::NoTrackAtIndex(bad));
        }
        self.send_command(Command::RemoveFromQueue(indices));
        Ok(())
    }

    pub fn skip_next(&self) -> Result<(), Error> {
        trace!("Skipping to the next track");
        {
            let state = self.player_state_ref();
            if state.queue_empty() {
                info!("Cannot skip to the next track, queue is empty");
                return Err(Error::QueueEmpty);
            }
            if matches!(state.loop_state, LoopState::Off)
                && state.position >= state.tracks.len() - 1
            {
                info!("Cannot skip to the next track");
                return Err(Error::CannotGoNext);
            }
        }
        self.send_command(Command::SkipNext);
        Ok(())
    }

    pub fn skip_previous(&self) -> Result<(), Error> {
        trace!("Skipping to the previous track");

        // The rewind threshold needs no mutation: a position beyond it just seeks home.
        if let Some(threshold) = self.config.rewind_threshold()
            && self.player_state_ref().player_position > threshold
        {
            trace!("Player position above skip threshold, resetting player position instead");
            return self.set_position(Duration::ZERO);
        }

        {
            let state = self.player_state_ref();
            if state.queue_empty() {
                info!("Cannot go to the previous track, queue is empty");
                return Err(Error::QueueEmpty);
            }
            if matches!(state.loop_state, LoopState::Off) && state.position == 0 {
                info!("Cannot go to the previous track");
                return Err(Error::CannotGoPrevious);
            }
        }
        self.send_command(Command::SkipPrevious);
        Ok(())
    }

    pub fn set_loop_state(&self, loop_state: LoopState) {
        trace!("Setting loop state to {loop_state:?}");
        self.send_command(Command::SetLoopState(loop_state));
    }

    pub fn cycle_loop_state(&self) {
        trace!("Cycling loop state");
        self.send_command(Command::CycleLoopState);
    }

    pub fn set_shuffle_state(&self, shuffle_state: ShuffleState) -> Result<(), Error> {
        self.send_command(Command::SetShuffleState(shuffle_state));
        Ok(())
    }

    pub fn toggle_shuffle_state(&self) -> Result<(), Error> {
        trace!("Toggling shuffle state");
        self.send_command(Command::ToggleShuffleState);
        Ok(())
    }

    pub fn set_position(&self, position: Duration) -> Result<(), Error> {
        trace!("Setting player position to {:?}", position.as_secs());
        let state = self.player_state_ref();
        if state.playback_state == PlaybackState::Stopped {
            return Err(Error::PlayerStopped);
        }
        if state.queue_empty() {
            return Err(Error::QueueEmpty);
        }
        if let Some(track) = state.current()
            && position > track.duration
        {
            drop(state);
            return self.skip_next();
        }
        drop(state);
        self.send_command(Command::SetPosition(position));
        Ok(())
    }

    pub fn seek(&self, delta: SignedDuration) -> Result<(), Error> {
        {
            let dur = match delta {
                SignedDuration::Positive(dur) => dur,
                SignedDuration::Negative(dur) => dur,
            };
            if dur < MIN_SEEK_DELTA {
                info!("Refusing to seek by less than {MIN_SEEK_DELTA:?}");
                return Err(Error::InvalidDuration);
            }
        }

        if self.player_state_ref().queue_empty() {
            return Err(Error::QueueEmpty);
        }
        self.send_command(Command::Seek(delta));
        Ok(())
    }

    pub fn set_volume(&self, volume: PlayerVolume) {
        trace!("Setting player volume to {:?}", volume);
        self.send_command(Command::SetVolume(volume));
    }
}

/// What the [`Player`] handle sends to the playback loop: the loop is the only writer of
/// both the player state and the audio sink.
enum Command {
    Play(Option<usize>),
    Pause,
    Stop,
    PlayNewQueue(Queue, Option<usize>),
    SetQueue(Queue),
    AppendQueue(Vec<Arc<Track>>),
    RemoveFromQueue(Vec<usize>),
    SkipNext,
    SkipPrevious,
    SetPosition(Duration),
    Seek(SignedDuration),
    SetVolume(PlayerVolume),
    SetLoopState(LoopState),
    CycleLoopState,
    SetShuffleState(ShuffleState),
    ToggleShuffleState,
    /// Applies the decoded cache once the library has loaded; sent by the one-shot
    /// restore thread in [`Player::try_new`].
    RestoreStored(PlayerStateStored),
    #[cfg(test)]
    Barrier(mpsc::Sender<()>),
    Shutdown,
}

fn playback_loop(
    player: Arc<rodio::Player>,
    state: Arc<RwLock<PlayerState>>,
    cache_dir: PathBuf,
    statistics: Arc<Statistics>,
    persistence: Persistence,
    library: Arc<Library>,
    receiver: mpsc::Receiver<Command>,
) {
    // The player position is enqueued for persistence periodically, so a crash loses at most
    // this much of the current position. The saver coalesces these with any pending operation
    // saves, so the cost is negligible; paused sessions skip the periodic save entirely.
    const POSITION_SAVE_TICKS: u32 = 100;

    // The statistics module is heartbeated this often while playing: short listening
    // spans let its gap rule tell real listening from a device that slept while the
    // clock kept ticking.
    const HEARTBEAT_TICKS: u32 = 300; // 30 s at SLEEP_DURATION

    /// The duration between ticks.
    const SLEEP_DURATION: Duration = Duration::from_millis(100);
    let mut ticks_since_save: u32 = 0;
    let mut ticks_since_heartbeat: u32 = 0;

    loop {
        // Commands execute the moment they arrive; the timeout only fires the periodic
        // tick (position tracking, EOF advance, autosave) after a quiet period.
        match receiver.recv_timeout(SLEEP_DURATION) {
            Ok(Command::Shutdown) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                info!("Playback loop stopped");
                break;
            }
            #[cfg(test)]
            Ok(Command::Barrier(reply)) => {
                let _ = reply.send(());
            }
            Ok(command) => {
                execute(
                    &player,
                    &state,
                    &statistics,
                    &persistence,
                    &cache_dir,
                    &library,
                    command,
                );
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                ticks_since_save += 1;
                #[cfg(not(test))]
                run_tick(&player, &state, &statistics, &persistence, &cache_dir);
                ticks_since_heartbeat += 1;
                if ticks_since_heartbeat >= HEARTBEAT_TICKS {
                    ticks_since_heartbeat = 0;
                    if state.read().unwrap().is_playing() {
                        statistics.heartbeat();
                    }
                }
                if ticks_since_save >= POSITION_SAVE_TICKS {
                    let snapshot = {
                        let s = state.read().unwrap();
                        s.is_playing().then(|| s.clone())
                    };
                    if let Some(snapshot) = snapshot {
                        ticks_since_save = 0;
                        background_save_state(&persistence, snapshot, cache_dir.clone());
                    }
                }
            }
        }
    }
}

/// Periodic work: advance a track that played out and keep the state position in step with the
/// sink.
#[cfg(not(test))]
fn run_tick(
    player: &rodio::Player,
    state: &RwLock<PlayerState>,
    statistics: &Statistics,
    persistence: &Persistence,
    cache_dir: &Path,
) {
    let mut s = state.write().unwrap();
    if s.is_playing() && player.empty() {
        // Commands always leave the sink holding what they loaded, so an empty sink
        // while Playing can only be a natural end: advance per the repeat mode.
        s.set_player_position(Duration::ZERO);
        if let Some(track) = s.next_track().map(|t| t.track_id()) {
            statistics.played(track, s.queue_source.clone());
        } else {
            info!("Playback reached the end of the queue");
            s.set_playback_state(PlaybackState::Stopped);
            statistics.paused();
            return;
        }
        drop(s);
        load_current(player, state, statistics, persistence, cache_dir);
        return;
    }
    if !player.is_paused() && !player.empty() {
        let position = player.get_pos();
        if position != s.player_position {
            s.track_player_position(position);
        }
    }
}

/// Executes one command: mutate the state under the lock, then bring the sink in line.
/// Only the playback loop thread calls this, so nothing else can interleave between the
/// mutation and the sink work - there are no premise checks to re-verify after an open.
fn execute(
    player: &rodio::Player,
    state: &RwLock<PlayerState>,
    statistics: &Statistics,
    persistence: &Persistence,
    cache_dir: &Path,
    library: &Library,
    command: Command,
) {
    match command {
        Command::Play(index) => match index {
            Some(id) => {
                {
                    let mut s = state.write().unwrap();
                    if let Some(track) = s.play_track(id).map(|t| t.track_id()) {
                        s.set_playback_state(PlaybackState::Playing);
                        statistics.played(track, s.queue_source.clone());
                    } else {
                        error!("No track at index {id}");
                        return;
                    }
                }
                load_current(player, state, statistics, persistence, cache_dir);
            }
            None => {
                let mut s = state.write().unwrap();
                if s.queue_empty() {
                    warn!("Resuming with an empty queue");
                    return;
                }
                s.set_playback_state(PlaybackState::Playing);
                if let Some(track) = s.current().map(|t| t.track_id()) {
                    statistics.played(track, s.queue_source.clone());
                }
                let needs_load = player.empty();
                drop(s);
                if needs_load {
                    load_current(player, state, statistics, persistence, cache_dir);
                } else {
                    player.play();
                }
            }
        },
        Command::Pause => {
            let mut s = state.write().unwrap();
            if s.playback_state == PlaybackState::Paused {
                return;
            }
            statistics.paused();
            // FIX: Audio popping by adding a 10ms fade out effect here
            // NOTE: This is a missing feature in Rodio, see https://github.com/RustAudio/rodio/issues/889
            player.pause();
            s.set_playback_state(PlaybackState::Paused);
        }
        Command::Stop => {
            {
                let mut s = state.write().unwrap();
                if s.playback_state == PlaybackState::Stopped {
                    return;
                }
                s.set_playback_state(PlaybackState::Stopped);
            }
            statistics.paused();
            player.stop();
            player.clear();
        }
        Command::PlayNewQueue(queue, index) => {
            let has_target = {
                let mut s = state.write().unwrap();
                s.play_new_queue(queue, index);
                let track = s.current().map(|t| t.track_id());
                if let Some(track) = track {
                    s.set_playback_state(PlaybackState::Playing);
                    statistics.queue_started(s.queue_source.clone());
                    statistics.played(track, s.queue_source.clone());
                    true
                } else {
                    false
                }
            };
            if has_target {
                load_current(player, state, statistics, persistence, cache_dir);
            } else {
                // Drop the outgoing track and leave the transport as the state mutation left it
                statistics.paused();
                player.stop();
                player.clear();
            }
        }
        Command::SetQueue(queue) => {
            {
                let mut s = state.write().unwrap();
                s.set_queue(queue);
                if !s.queue_empty() {
                    statistics.queue_started(s.queue_source.clone());
                }
            }
            statistics.paused();
            player.stop();
            player.clear();
        }
        Command::AppendQueue(mut tracks) => {
            let mut s = state.write().unwrap();
            s.append_tracks(&mut tracks);
        }
        Command::RemoveFromQueue(indices) => {
            let (clear, load) = {
                let mut s = state.write().unwrap();
                let previous_state = s.playback_state;
                let previous = s.current().cloned();
                if s.remove_tracks(indices).is_err() {
                    return;
                }
                if previous.as_ref() == s.current() {
                    (false, false)
                } else if previous_state == PlaybackState::Playing {
                    if let Some(track) = s.current().map(|t| t.track_id()) {
                        s.set_player_position(Duration::ZERO);
                        statistics.played(track, s.queue_source.clone());
                        (false, true)
                    } else {
                        s.set_playback_state(PlaybackState::Stopped);
                        statistics.paused();
                        (true, false)
                    }
                } else {
                    // Keep a removed track from resuming; the resume paths reload on
                    // demand (an `append` to a paused sink blocks).
                    s.set_player_position(Duration::ZERO);
                    s.set_playback_state(previous_state);
                    statistics.paused();
                    (true, false)
                }
            };
            if load {
                load_current(player, state, statistics, persistence, cache_dir);
            } else if clear {
                player.stop();
                player.clear();
            }
        }
        Command::SkipNext => {
            skip_next_exec(player, state, statistics, persistence, cache_dir);
        }
        Command::SkipPrevious => {
            {
                let mut s = state.write().unwrap();
                if let Some(track) = s.previous_track().map(|t| t.track_id()) {
                    statistics.played(track, s.queue_source.clone());
                } else {
                    info!("Cannot go to the previous track");
                    return;
                }
                s.set_player_position(Duration::ZERO);
                s.set_playback_state(PlaybackState::Playing);
            }
            load_current(player, state, statistics, persistence, cache_dir);
        }
        Command::SetPosition(pos) => {
            let past_end = {
                let s = state.read().unwrap();
                if s.playback_state == PlaybackState::Stopped || s.queue_empty() {
                    return;
                }
                matches!(s.current(), Some(track) if pos > track.duration)
            };
            if past_end {
                skip_next_exec(player, state, statistics, persistence, cache_dir);
            } else {
                // The sink seek runs with no lock held: `try_seek` waits on the audio
                // callback, and holding the state lock across that wait would freeze
                // every reader if the callback stalls. Publishing the position only
                // after the sink applies it keeps the invariant readers care about:
                // never a state position the sink has not reached. An empty sink gets
                // the position anyway; the load path seeks to it.
                if !player.empty()
                    && let Err(e) = player.try_seek(pos)
                {
                    error!("Could not set player position: {e}");
                    // Prevent MPRIS from showing incorrect info
                    #[cfg(feature = "mpris")]
                    state.write().unwrap().notify_seek_failed();
                    return;
                }
                state.write().unwrap().set_player_position(pos);
            }
        }
        Command::Seek(delta) => {
            let target = {
                let s = state.read().unwrap();
                let Some(current) = s.current().cloned() else {
                    return;
                };
                let base = s.player_position;
                match delta {
                    SignedDuration::Positive(positive_dur) => {
                        let sum = positive_dur.saturating_add(base);
                        if sum
                            > current
                                .duration
                                .saturating_sub(Player::SEEK_ROUND_THRESHOLD)
                        {
                            None
                        } else {
                            trace!("Seeking player by {positive_dur:?}");
                            Some(sum)
                        }
                    }
                    SignedDuration::Negative(negative_dur) => {
                        trace!("Seeking player by -{negative_dur:?}");
                        let sub = base.saturating_sub(negative_dur);
                        Some(if sub < Player::SEEK_ROUND_THRESHOLD {
                            Duration::ZERO
                        } else {
                            sub
                        })
                    }
                }
            };
            match target {
                None => skip_next_exec(player, state, statistics, persistence, cache_dir),
                Some(pos) => {
                    // See `Command::SetPosition`: no lock across the sink's callback wait.
                    if !player.empty()
                        && let Err(e) = player.try_seek(pos)
                    {
                        error!("Could not set player position: {e}");
                        return;
                    }
                    state.write().unwrap().set_player_position(pos);
                }
            }
        }
        Command::SetVolume(volume) => {
            player.set_volume(volume.get());
            let mut s = state.write().unwrap();
            s.set_player_volume(volume);
        }
        Command::SetLoopState(loop_state) => {
            let mut s = state.write().unwrap();
            s.set_loop_state(loop_state);
        }
        Command::CycleLoopState => {
            let mut s = state.write().unwrap();
            let new_loop = s.loop_state.cycle();
            s.set_loop_state(new_loop);
        }
        Command::SetShuffleState(shuffle_state) => {
            let reshuffled = {
                let mut s = state.write().unwrap();
                trace!("Setting shuffle state to {shuffle_state:?}");
                let reshuffled = s.set_shuffle_state(shuffle_state);
                if reshuffled && s.playback_state != PlaybackState::Stopped {
                    s.set_playback_state(PlaybackState::Stopped);
                    statistics.paused();
                }
                reshuffled
            };
            if reshuffled {
                player.stop();
                player.clear();
            }
        }
        Command::ToggleShuffleState => {
            let reshuffled = {
                let mut s = state.write().unwrap();
                let shuffle_state = s.shuffle_state.toggle();
                trace!("Setting shuffle state to {shuffle_state:?}");
                let reshuffled = s.set_shuffle_state(shuffle_state);
                if reshuffled && s.playback_state != PlaybackState::Stopped {
                    s.set_playback_state(PlaybackState::Stopped);
                    statistics.paused();
                }
                reshuffled
            };
            if reshuffled {
                player.stop();
                player.clear();
            }
        }
        Command::RestoreStored(stored) => {
            let applied = {
                let mut s = state.write().unwrap();
                stored.apply(&mut s, library)
            };
            if let Err(e) = applied {
                // Not corruption: the cache file stays untouched so the next startup can
                // try again against a loaded library.
                error!("Could not apply the cached player state: {e}");
                return;
            }
            info!("Restored the cached player state");
            // The sink was created from the empty state's volume, not the restored one.
            player.set_volume(state.read().unwrap().player_volume.get());
        }
        // Intercepted by the loop before execution; listed for exhaustiveness only.
        Command::Shutdown => return,
        #[cfg(test)]
        Command::Barrier(_) => return,
    }
    // Every path that mutated the state falls through to here; races that found nothing
    // to do returned early. The saver coalesces bursts.
    background_save_state(
        persistence,
        state.read().unwrap().clone(),
        cache_dir.to_path_buf(),
    );
}

/// Advances to the next track and loads it; shared by the skip command and the past-end
/// seek paths. The handle has already classified queue-end errors, so a `None` here means
/// the queue moved between validation and execution.
fn skip_next_exec(
    player: &rodio::Player,
    state: &RwLock<PlayerState>,
    statistics: &Statistics,
    persistence: &Persistence,
    cache_dir: &Path,
) {
    {
        let mut s = state.write().unwrap();
        if let Some(track) = s.next_track().map(|t| t.track_id()) {
            statistics.played(track, s.queue_source.clone());
        } else {
            info!("Cannot skip to the next track");
            return;
        }
        s.set_player_position(Duration::ZERO);
        s.set_playback_state(PlaybackState::Playing);
    }
    load_current(player, state, statistics, persistence, cache_dir);
}

/// Test builds compile source opening out entirely: tests assert on state, and test
/// tracks have no real sources to open.
#[cfg(test)]
fn load_current(
    _player: &rodio::Player,
    _state: &RwLock<PlayerState>,
    _statistics: &Statistics,
    _persistence: &Persistence,
    _cache_dir: &Path,
) {
}

/// Opens the current track's file and prepares its decoder.
///
/// Only compiled into the playback loop's load path: opening may block on slow storage, so
/// it must never run on a caller thread.
#[cfg(not(test))]
fn open_track_source(
    track: &Track,
) -> Result<rodio::Decoder<std::io::BufReader<std::fs::File>>, String> {
    let file = std::fs::File::open(&track.path).map_err(|e| e.to_string())?;
    rodio::Decoder::try_from(file).map_err(|e| e.to_string())
}

/// Opens the current track and puts it in the sink. Must run on the playback loop
/// thread: opening may block on storage. Callers leave the state transport as they want
/// it; this only brings the sink in line with it.
#[cfg(not(test))]
fn load_current(
    player: &rodio::Player,
    state: &RwLock<PlayerState>,
    statistics: &Statistics,
    persistence: &Persistence,
    cache_dir: &Path,
) {
    let (track, resume_at) = {
        let s = state.read().unwrap();
        match s.current() {
            Some(track) => (track.clone(), s.player_position),
            None => return,
        }
    };
    let source = match open_track_source(&track) {
        Ok(source) => source,
        Err(e) => {
            error!("Could not open audio source: {e}");
            player.stop();
            player.clear();
            let mut s = state.write().unwrap();
            s.set_playback_state(PlaybackState::Stopped);
            statistics.paused();
            background_save_state(persistence, s.clone(), cache_dir.to_path_buf());
            return;
        }
    };
    // Clear before appending: residue from the previous source would block `append` in
    // `sleep_until_end` forever.
    player.stop();
    player.clear();
    player.append(source);
    if resume_at > Duration::ZERO
        && let Err(e) = player.try_seek(resume_at)
    {
        error!("Couldn't restore the player position: {e}");
        state.write().unwrap().set_player_position(Duration::ZERO);
    }
    player.play();
}
