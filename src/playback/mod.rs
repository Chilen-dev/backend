mod config;
#[cfg(feature = "mpris")]
pub(crate) mod mpris;
mod queue;
pub(crate) mod state;
#[cfg(test)]
mod tests;

use std::{
    path::PathBuf,
    sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard},
    thread,
    time::Duration,
};

use log::{debug, error, info, trace, warn};
use serde::{Deserialize, Serialize};
use walkdir::WalkDir;

#[cfg(feature = "mpris")]
use crate::playback::mpris::{MprisConnection, MprisDispatch};
#[cfg(feature = "mpris")]
use crate::music_lib::covers::CoverCache;
use crate::{
    Error, Event, ResolvedPaths,
    event_pipeline::EventPipeline,
    music_lib::{Library, Track, tracks_from_m3u8},
    playback::state::persistence::{
        RestoreError, background_save_state, restore_state_from_cache, save_state,
    },
};

pub use config::*;
pub use queue::*;
pub use state::PlayerState;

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
        if secs.into() < 0 {
            SignedDuration::Negative(Duration::from_secs(secs.into().abs().try_into().unwrap()))
        } else {
            SignedDuration::Positive(Duration::from_secs(secs.into().abs().try_into().unwrap()))
        }
    }
}

/// Player volume.
///
/// Values passed to this struct will be clamped between `0.0` (no sound at all) and `1.0` (regular
/// volume).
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
    /// Create a new [`PlayerVolume`] struct with the specified volume.
    ///
    /// The passed `volume` parameter will be clamped between `0.0` and `1.0`.
    pub fn new(volume: f64) -> Self {
        Self {
            volume: volume.clamp(0.0, 1.0),
        }
    }

    /// Set the volume.
    ///
    /// The passed `volume` parameter will be clamped between 0.0 and 1.0.
    pub fn set(&mut self, volume: f64) {
        self.volume = volume.clamp(0.0, 1.0);
    }

    /// Get the wrapped value.
    pub fn get(&self) -> f64 {
        self.volume
    }
}

#[derive(Debug)]
pub enum InitError {
    SinkOpenFailed(String),
    PlaybackLoopFailed(String),
}

pub struct Player {
    player_handle: Arc<rodio::Player>,
    library: Arc<Library>,
    state: Arc<RwLock<PlayerState>>,
    config: ConfigCells,
    /// Only read by the mpris metadata path (`current_meta`), so it exists for that feature alone.
    #[cfg(feature = "mpris")]
    cover_cache: Arc<CoverCache>,
    paths: ResolvedPaths,
    #[cfg(feature = "mpris")]
    mpris_dispatch: MprisDispatch,
}

impl Player {
    /// When seeking, if the resulting position would result in a value smaller than this threshold, set
    /// the position to 0s.
    ///
    /// Similarly, if the difference between the duration of the current track and the resulting
    /// position would be smaller than this value, skip to the next track.
    ///
    /// This is to avoid the track not playing from the start when the user likely intends to seek to
    /// the start or playing for a split second when the user likely meant to skip to the next track by
    /// seeking forward.
    const SEEK_ROUND_THRESHOLD: Duration = Duration::from_secs(1);

    /// Read access to the audio player handle.
    fn player_handle(&self) -> &rodio::Player {
        &self.player_handle
    }

    /// Reads the [`PlayerState`], acquiring the lock here so call sites cannot forget it.
    fn player_state_ref(&self) -> RwLockReadGuard<'_, PlayerState> {
        self.state.read().unwrap()
    }

    /// The mutable counterpart of [`Player::player_state_ref`].
    fn player_state_mut(&self) -> RwLockWriteGuard<'_, PlayerState> {
        self.state.write().unwrap()
    }

    /// Flush the player state to disk synchronously.
    ///
    /// The background saver's queue may not be drained before process exit, so
    /// `Backend::shutdown` writes the current state directly through [`save_state`].
    pub(crate) fn save_state_now(&self) -> Result<(), String> {
        let state = self.player_state_ref().clone();
        save_state(state, self.paths.cache_dir.clone())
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
        #[cfg(feature = "mpris")]
        cover_cache: Arc<CoverCache>,
        events: EventPipeline,
        paths: ResolvedPaths,
        #[cfg(feature = "mpris")] mpris_connection: &MprisConnection,
    ) -> Result<Self, InitError> {
        let config = config.into();

        trace!("Initializing the playback module");

        #[cfg(feature = "mpris")]
        let result = restore_state_from_cache(
            paths.cache_dir.clone(),
            &library,
            events.clone(),
            mpris_connection.dispatch.clone(),
        );
        #[cfg(not(feature = "mpris"))]
        let result = restore_state_from_cache(paths.cache_dir.clone(), &library, events.clone());

        let mut state = match result {
            Ok(state) => {
                debug!("Restored player state from cache");
                state
            }
            Err(restore_error) => {
                // Only a corrupt cache file is overwritten with a fresh state after this; an I/O
                // failure leaves the existing file untouched, since it is not known to be broken.
                #[cfg(feature = "mpris")]
                let state = PlayerState::empty(events.clone(), mpris_connection.dispatch.clone());
                #[cfg(not(feature = "mpris"))]
                let state = PlayerState::empty(events.clone());
                if matches!(restore_error, RestoreError::Corrupt(_)) {
                    debug!("Creating a new state and attempting to save it in cache");
                    background_save_state(state.clone(), paths.cache_dir.clone());
                }
                match restore_error {
                    RestoreError::Unreadable(e) => {
                        error!("Could not restore player state from cache: {e}")
                    }
                    RestoreError::Corrupt(e) => {
                        error!("Player state cache is corrupt, recreating: {e}")
                    }
                }
                state
            }
        };
        trace!("Player state ready!");

        // TODO: This doesn't seem to default to the sample rate of the audio device?
        // TODO: Allow setting custom sinks
        let handle = match rodio::DeviceSinkBuilder::open_default_sink() {
            Ok(sink) => sink,
            Err(e) => {
                error!("Could not open the default sink: {e}");
                return Err(InitError::SinkOpenFailed(e.to_string()));
            }
        };
        let player = rodio::Player::connect_new(handle.mixer());
        // `handle` owns the cpal stream. Dropping it stops the audio callback, and every
        // mixer-cooperative call (`try_seek`, `sleep_until_end`) then hangs forever waiting
        // for a reply that can never come. Leak it for the life of the process.
        std::mem::forget(handle);
        player.set_volume(state.player_volume.get());
        let player = Arc::new(player);
        trace!("Player handle initialized, audio playback should work fine!");

        events.emit(Event::PlayerStateChanged);

        if let Some(track) = state.current() {
            match track.open_source() {
                Ok(source) => {
                    player.append(source);
                    player.pause();
                    if let Err(e) = player.try_seek(state.player_position) {
                        error!("Couldn't set initial player position: {e}");
                        state.set_player_position(Duration::ZERO);
                    }
                }
                Err(e) => {
                    error!("Couldn't open the current track: {e}");
                    state.set_playback_state(PlaybackState::Stopped);
                }
            }
        }

        trace!("Playback module initialized");

        let state = Arc::new(RwLock::new(state));
        if let Err(e) = {
            let player = player.clone();
            let state = state.clone();
            let cache_dir = paths.cache_dir.clone();
            thread::Builder::new()
                .name("playback_loop".to_owned())
                .spawn(move || playback_loop(player, state, cache_dir))
        } {
            error!("Could not start the playback loop: {e}");
            return Err(InitError::PlaybackLoopFailed(e.to_string()));
        }

        Ok(Self {
            player_handle: player,
            library,
            state,
            config,
            #[cfg(feature = "mpris")]
            cover_cache,
            paths,
            #[cfg(feature = "mpris")]
            mpris_dispatch: mpris_connection.dispatch.clone(),
        })
    }

    /// Play the current track or a track at a specified index in the queue.
    pub fn play(&self, index: Option<usize>) -> Result<(), Error> {
        let player = self.player_handle();
        let mut state = self.player_state_mut();
        if let Some(id) = index {
            trace!("Playing a track at index {id}");
            let track = match state.play_track(id) {
                Some(track) => track,
                None => {
                    error!("No track at index {id}");
                    return Err(Error::NoTrackAtIndex(id));
                }
            };
            match track.open_source() {
                Ok(source) => {
                    player.clear();
                    player.append(source);
                    player.play();
                    state.set_playback_state(PlaybackState::Playing);
                }
                Err(e) => {
                    error!("Could not open audio source: {e}");
                    player.stop();
                    state.set_playback_state(PlaybackState::Stopped);
                    return Err(Error::SourceError);
                }
            }
            background_save_state(state.clone(), self.paths.cache_dir.clone());
            Ok(())
        } else {
            trace!("Playing the current media");
            if !player.is_paused() && !player.empty() {
                Err(Error::PlayerPlaying)
            } else if player.empty() {
                if let Some(track) = state.current() {
                    match track.open_source() {
                        Ok(source) => {
                            player.append(source);
                            state.set_playback_state(PlaybackState::Playing);
                        }
                        Err(e) => {
                            error!("Could not open audio source: {e}");
                            player.stop();
                            state.set_playback_state(PlaybackState::Stopped);
                            return Err(Error::SourceError);
                        }
                    }
                    background_save_state(state.clone(), self.paths.cache_dir.clone());
                    Ok(())
                } else {
                    Err(Error::QueueEmpty)
                }
            } else {
                player.play();
                state.set_playback_state(PlaybackState::Playing);
                Ok(())
            }
        }
    }

    pub fn pause(&self) -> Result<(), Error> {
        trace!("Pausing the current media");
        let player = self.player_handle();
        if player.is_paused() {
            Err(Error::PlayerPaused)
        } else {
            // FIX: Audio popping by adding a 10ms fade out effect here
            // NOTE: This is a missing feature in Rodio, see https://github.com/RustAudio/rodio/issues/889
            player.pause();
            let mut state = self.player_state_mut();
            state.set_playback_state(PlaybackState::Paused);
            Ok(())
        }
    }

    pub fn stop(&self) -> Result<(), Error> {
        trace!("Stopping the playback");
        let player = self.player_handle();
        if player.empty() {
            Err(Error::PlayerStopped)
        } else {
            player.stop();
            let mut state = self.player_state_mut();
            state.set_playback_state(PlaybackState::Stopped);
            Ok(())
        }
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

    #[cfg(feature = "mpris")]
    pub(crate) fn playback_state(&self) -> PlaybackState {
        self.player_state_ref().playback_state
    }

    #[cfg(feature = "mpris")]
    pub(crate) fn current_meta(&self) -> Option<mpris_server::Metadata> {
        let state = self.player_state_ref();
        state
            .current()
            .map(|track| mpris::get_meta(&self.cover_cache, track, state.position))
    }

    #[cfg(feature = "mpris")]
    pub(crate) fn loop_state(&self) -> LoopState {
        self.player_state_ref().loop_state
    }

    #[cfg(feature = "mpris")]
    pub(crate) fn shuffle_state(&self) -> ShuffleState {
        self.player_state_ref().shuffle_state
    }

    #[cfg(feature = "mpris")]
    pub(crate) fn position(&self) -> Duration {
        self.player_state_ref().player_position
    }

    #[cfg(feature = "mpris")]
    pub(crate) fn volume(&self) -> PlayerVolume {
        PlayerVolume::new(self.player_handle().volume())
    }

    #[cfg(feature = "mpris")]
    pub(crate) fn can_play(&self) -> bool {
        self.player_state_ref().can_play()
    }

    #[cfg(feature = "mpris")]
    pub(crate) fn can_pause(&self) -> bool {
        self.player_state_ref().playback_state == PlaybackState::Playing
    }

    #[cfg(feature = "mpris")]
    pub(crate) fn can_go_next(&self) -> bool {
        self.player_state_ref().can_go_next()
    }

    #[cfg(feature = "mpris")]
    pub(crate) fn can_go_previous(&self) -> bool {
        self.player_state_ref().can_go_previous()
    }

    #[cfg(feature = "mpris")]
    pub(crate) fn can_seek(&self) -> bool {
        self.player_state_ref().can_seek()
    }

    // TEST: Add tests for this
    /// Opens a URI that can either be a track, a directory with tracks, or an M3U8 playlist file.
    pub fn open_uri(&self, uri: PathBuf) -> Result<(), Error> {
        trace!("Opening URI {uri:?}");
        match uri.try_exists() {
            Ok(exists) => {
                if !exists {
                    return Err(Error::PathDoesNotExist);
                }
            }
            Err(e) => {
                error!("Could not check if the URI {uri:?} exists: {e}");
                return Err(Error::PathInaccessible(uri));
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
            let tracks = self.library.tracks_from_paths(&files, true)?;
            if tracks.is_empty() {
                Err(Error::DirectoryWithNoTracks)
            } else {
                self.set_queue(Queue::Custom { label, tracks })
            }
        } else {
            trace!(
                "The provided URI {uri:?} is a file, so we're either opening an audio file or a playlist"
            );
            if let Ok(paths) = tracks_from_m3u8(&uri) {
                trace!("Loaded M3U8 playlist {uri:?}");
                let tracks = self.library.tracks_from_paths(&paths, true)?;
                return self.set_queue(Queue::Custom {
                    label: uri.to_string_lossy().to_string(),
                    tracks,
                });
            } else {
                trace!("The file does not appear to be an M3U8 playlist");
            }
            let label = uri.to_string_lossy().to_string();
            let track = self.library.tracks_from_paths(&[uri], false)?;
            self.set_queue(Queue::Custom {
                label,
                tracks: track,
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
        let queue = queue.into();
        let mut state = self.player_state_mut();
        state.play_new_queue(queue, index);

        let player = self.player_handle();
        player.stop();
        // `stop` leaves `sound_count > 0`; the next `append` would then `sleep_until_end`
        // on residue the stopped mixer never drains (infinite block). Clearing first makes
        // that wait a no-op.
        player.clear();
        if let Some(track) = state.current() {
            match track.open_source() {
                Ok(source) => {
                    player.append(source);
                    player.play();
                    state.set_playback_state(PlaybackState::Playing);
                }
                Err(e) => {
                    error!("Could not open audio source: {e}");
                    state.set_playback_state(PlaybackState::Stopped);
                    player.stop();
                    return Err(Error::SourceError);
                }
            }
        }
        background_save_state(state.clone(), self.paths.cache_dir.clone());
        Ok(())
    }

    /// Set the queue to a list of track.
    ///
    /// Note that if shuffle is enabled, the queue will be shuffled immediately after setting it. For
    /// that reason, please use the `[play_new_queue]` function for setting the queue and then playing a
    /// track at a specific index in that queue.
    pub fn set_queue(&self, queue: impl Into<Queue>) -> Result<(), Error> {
        trace!("Setting a new queue");
        let queue = queue.into();
        let mut state = self.player_state_mut();
        state.set_queue(queue);
        let player = self.player_handle();
        player.stop();
        // Same as `play_new_queue`: clear the stopped sink's residue so `append` below
        // doesn't block forever in `sleep_until_end`.
        player.clear();
        if let Some(track) = state.current() {
            match track.open_source() {
                Ok(source) => {
                    player.append(source);
                    player.pause();
                }
                Err(e) => {
                    error!("Could not open audio source: {e}");
                    player.stop();
                    state.set_playback_state(PlaybackState::Stopped);
                    return Err(Error::SourceError);
                }
            }
        }
        background_save_state(state.clone(), self.paths.cache_dir.clone());
        Ok(())
    }

    pub fn append_to_queue(&self, queue: &mut Vec<Arc<Track>>) {
        trace!("Appending tracks to queue");
        let mut state = self.player_state_mut();
        state.append_tracks(queue);
        background_save_state(state.clone(), self.paths.cache_dir.clone());
    }

    pub fn remove_from_queue(&self, indices: Vec<usize>) -> Result<(), Error> {
        trace!("Removing {} tracks from queue", indices.len());
        let player = self.player_handle();
        let mut state = self.player_state_mut();
        let previous_state = state.playback_state;
        let previous = state.current().cloned();
        state.remove_tracks(indices)?;
        if previous.as_ref() != state.current() {
            if previous_state == PlaybackState::Playing {
                if let Some(track) = state.current() {
                    match track.open_source() {
                        Ok(source) => {
                            state.set_player_position(Duration::ZERO);
                            state.set_playback_state(PlaybackState::Playing);
                            player.clear();
                            player.append(source);
                            player.play();
                        }
                        Err(e) => {
                            error!("Could not open audio source: {e}");
                            player.stop();
                            state.set_playback_state(PlaybackState::Stopped);
                            return Err(Error::SourceError);
                        }
                    }
                } else {
                    player.stop();
                    state.set_playback_state(PlaybackState::Stopped);
                }
            } else {
                // `Player::append` feeds the mixer buffer up front and blocks forever on a
                // paused/stopped sink whose buffer can no longer drain, so a swapped-in
                // track is only loaded while the transport is Playing. The resume paths
                // (`play(None)` on an empty sink, skip fns, seek) load on demand.
                state.set_player_position(Duration::ZERO);
                player.stop();
                state.set_playback_state(previous_state);
            }
        }
        background_save_state(state.clone(), self.paths.cache_dir.clone());
        Ok(())
    }

    pub fn skip_next(&self) -> Result<(), Error> {
        trace!("Skipping to the next track");
        let player = self.player_handle();
        let mut state = self.player_state_mut();
        if let Some(track) = state.next_track() {
            match track.open_source() {
                Ok(source) => {
                    state.set_player_position(Duration::ZERO);
                    state.set_playback_state(PlaybackState::Playing);
                    player.clear();
                    player.append(source);
                    player.play();
                }
                Err(e) => {
                    error!("Could not open audio source: {e}");
                    state.set_playback_state(PlaybackState::Stopped);
                    player.stop();
                    return Err(Error::SourceError);
                }
            }
            background_save_state(state.clone(), self.paths.cache_dir.clone());
            Ok(())
        } else if state.queue_empty() {
            info!("Cannot skip to the next track, queue is empty");
            Err(Error::QueueEmpty)
        } else {
            info!("Cannot skip to the next track");
            Err(Error::CannotGoNext)
        }
    }

    pub fn skip_previous(&self) -> Result<(), Error> {
        trace!("Skipping to the previous track");
        let player = self.player_handle();
        let mut state = self.player_state_mut();

        if let Some(threshold) = self.config.rewind_threshold()
            && state.player_position > threshold
        {
            trace!("Player position above skip threshold, resetting player position instead");
            drop(state);
            return self.set_position(Duration::ZERO);
        }

        if let Some(track) = state.previous_track() {
            match track.open_source() {
                Ok(source) => {
                    state.set_player_position(Duration::ZERO);
                    state.set_playback_state(PlaybackState::Playing);
                    player.clear();
                    player.append(source);
                    player.play();
                }
                Err(e) => {
                    error!("Could not open audio source: {e}");
                    player.stop();
                    state.set_playback_state(PlaybackState::Stopped);
                    return Err(Error::SourceError);
                }
            };
            background_save_state(state.clone(), self.paths.cache_dir.clone());
            Ok(())
        } else if state.queue_empty() {
            info!("Cannot go to the previous track, queue is empty");
            Err(Error::QueueEmpty)
        } else {
            info!("Cannot go to the previous track");
            Err(Error::CannotGoPrevious)
        }
    }

    pub fn set_loop_state(&self, loop_state: LoopState) {
        trace!("Setting loop state to {loop_state:?}");
        let mut state = self.player_state_mut();
        state.set_loop_state(loop_state);
        background_save_state(state.clone(), self.paths.cache_dir.clone());
    }

    pub fn cycle_loop_state(&self) {
        trace!("Cycling loop state");
        let mut state = self.player_state_mut();
        let new_loop = state.loop_state.cycle();
        state.set_loop_state(new_loop);
        background_save_state(state.clone(), self.paths.cache_dir.clone());
    }

    pub fn set_shuffle_state(&self, shuffle_state: ShuffleState) -> Result<(), Error> {
        trace!("Setting shuffle state to {shuffle_state:?}");
        let mut state = self.player_state_mut();
        if state.set_shuffle_state(shuffle_state) {
            drop(state);
            self.stop()?;
        } else {
            background_save_state(state.clone(), self.paths.cache_dir.clone());
        }
        Ok(())
    }

    pub fn toggle_shuffle_state(&self) -> Result<(), Error> {
        trace!("Toggling shuffle state");
        let mut state = self.player_state_mut();
        let shuffle_state = state.shuffle_state.toggle();
        trace!("Setting shuffle state to {shuffle_state:?}");
        if state.set_shuffle_state(shuffle_state) {
            drop(state);
            self.stop()?;
        } else {
            background_save_state(state.clone(), self.paths.cache_dir.clone());
        }
        Ok(())
    }

    pub fn set_position(&self, position: Duration) -> Result<(), Error> {
        trace!("Setting player position to {:?}", position.as_secs());
        let player = self.player_handle();
        let mut state = self.player_state_mut();
        if state.playback_state == PlaybackState::Stopped {
            return Err(Error::PlayerStopped);
        }
        if player.empty() {
            Err(Error::QueueEmpty)
        } else if let Some(track) = state.current()
            && position > track.duration
        {
            drop(state);
            self.skip_next()
        } else if let Err(e) = player.try_seek(position) {
            error!("Could not set player position: {e}");
            // Prevent MPRIS from showing incorrect data if seek is not supported
            #[cfg(feature = "mpris")]
            self.mpris_dispatch.seeked();
            Err(Error::SeekNotSupported)
        } else {
            state.set_player_position(position);
            Ok(())
        }
    }

    pub fn seek(&self, delta: SignedDuration) -> Result<(), Error> {
        {
            let dur = match delta {
                SignedDuration::Positive(dur) => dur,
                SignedDuration::Negative(dur) => dur,
            };
            if dur == Duration::ZERO {
                info!("Refusing to seek by 0s");
                return Err(Error::InvalidDuration);
            }
        }

        let player = self.player_handle();
        if player.empty() {
            return Err(Error::QueueEmpty);
        }
        let pos = match delta {
            SignedDuration::Positive(positive_dur) => {
                let current_track = {
                    let state = self.player_state_mut();
                    state.current().cloned()
                };

                let sum = positive_dur.saturating_add(player.get_pos());
                if let Some(track) = current_track
                    && sum > track.duration.saturating_sub(Player::SEEK_ROUND_THRESHOLD)
                {
                    return self.skip_next();
                } else {
                    trace!("Seeking player by {positive_dur:?}");
                    sum
                }
            }
            SignedDuration::Negative(negative_dur) => {
                trace!("Seeking player by -{negative_dur:?}");
                let sub = player.get_pos().saturating_sub(negative_dur);
                if sub < Player::SEEK_ROUND_THRESHOLD {
                    Duration::ZERO
                } else {
                    sub
                }
            }
        };
        if let Err(e) = player.try_seek(pos) {
            error!("Could not set player position: {e}");
            Err(Error::SeekNotSupported)
        } else {
            self.player_state_mut().set_player_position(pos);
            Ok(())
        }
    }

    pub fn set_volume(&self, volume: PlayerVolume) {
        trace!("Setting player volume to {:?}", volume);
        let player = self.player_handle();
        player.set_volume(volume.get());
        let mut state = self.player_state_mut();
        state.set_player_volume(volume);
        background_save_state(state.clone(), self.paths.cache_dir.clone());
    }
}

fn playback_loop(player: Arc<rodio::Player>, state: Arc<RwLock<PlayerState>>, cache_dir: PathBuf) {
    // The player position is enqueued for persistence periodically, so a crash loses at most
    // this much of the current position. The saver coalesces these with any pending operation
    // saves, so the cost is negligible; paused sessions skip the periodic save entirely.
    const POSITION_SAVE_TICKS: u32 = 100;

    /// The duration between ticks.
    const SLEEP_DURATION: Duration = Duration::from_millis(100);
    let mut ticks_since_save: u32 = 0;

    loop {
        thread::sleep(SLEEP_DURATION);
        let mut state = state.write().unwrap();

        if !player.is_paused() && !player.empty() {
            state.increment_player_position(SLEEP_DURATION);
        } else if player.empty() && state.is_playing() {
            state.set_player_position(Duration::ZERO);
            let track = match state.next_track() {
                Some(track) => track,
                None => {
                    state.set_playback_state(PlaybackState::Stopped);
                    continue;
                }
            };
            match track.open_source() {
                Ok(source) => {
                    player.append(source);
                    state.set_playback_state(PlaybackState::Playing);
                }
                Err(e) => {
                    error!("Could not open audio source: {e}");
                    player.stop();
                    state.set_playback_state(PlaybackState::Stopped);
                    continue;
                }
            }
        }
        // The position only changes while playing, so paused sessions skip the periodic save.
        ticks_since_save += 1;
        if ticks_since_save >= POSITION_SAVE_TICKS && state.is_playing() {
            ticks_since_save = 0;
            background_save_state(state.clone(), cache_dir.clone());
        }
    }
}
