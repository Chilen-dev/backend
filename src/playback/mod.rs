#[cfg(feature = "mpris")]
mod mpris;
mod queue;
pub(crate) mod state;
#[cfg(test)]
mod tests;

use std::{
    ops::Deref,
    path::PathBuf,
    sync::{Arc, LazyLock, RwLock, RwLockReadGuard},
    thread,
    time::Duration,
};

use log::{debug, error, info, trace, warn};
use rodio::Player;
use serde::{Deserialize, Serialize};
use walkdir::WalkDir;

use crate::{
    Error, event_pipeline,
    music_lib::{Track, tracks_from_m3u8, tracks_from_paths},
    playback::state::{
        PLAYER_STATE,
        persistence::{RestoreError, background_save_state, restore_state_from_cache},
        player_state_mut, player_state_ref,
    },
};

pub use queue::*;
pub use state::{Event, PlayerState};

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

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Config {
    /// Minimum allowed player position where skipping to the previous track doesn't rewind the
    /// player position to the start of the track.
    ///
    /// Setting this to [`None`] disables the behavior completely.
    pub rewind_threshold: Option<Duration>,
}

#[cfg(not(test))]
static PLAYER_HANDLE: LazyLock<Arc<RwLock<Option<Arc<rodio::Player>>>>> =
    LazyLock::new(|| Arc::new(RwLock::new(None)));
#[cfg(test)]
pub(crate) static PLAYER_HANDLE: LazyLock<Arc<RwLock<Option<Arc<rodio::Player>>>>> =
    LazyLock::new(|| Arc::new(RwLock::new(None)));

/// A read-locked view of the audio [`Player`], guaranteed to be connected by [`player_handle`].
pub(crate) struct PlayerHandleRef(RwLockReadGuard<'static, Option<Arc<Player>>>);

impl Deref for PlayerHandleRef {
    type Target = Player;

    fn deref(&self) -> &Self::Target {
        // Guaranteed to be `Some` by the acquiring function.
        self.0
            .as_ref()
            .map(Arc::as_ref)
            .expect("player handle should be connected")
    }
}

/// Reads the audio player handle, acquiring the lock here so call sites cannot forget it.
///
/// Fails with [`Error::PlayerNotConnected`] when the handle is not initialized.
pub(crate) fn player_handle() -> Result<PlayerHandleRef, Error> {
    let guard = PLAYER_HANDLE.read().unwrap();
    if guard.is_some() {
        Ok(PlayerHandleRef(guard))
    } else {
        warn!("The player handle is not connected");
        Err(Error::PlayerNotConnected)
    }
}

/// Play the current track or a track at a specified index in the queue.
pub fn play(index: Option<usize>) -> Result<(), Error> {
    let player = player_handle()?;
    let mut state = player_state_mut()?;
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
        background_save_state(state.clone());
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
                background_save_state(state.clone());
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

pub fn pause() -> Result<(), Error> {
    trace!("Pausing the current media");
    let player = player_handle()?;
    if player.is_paused() {
        Err(Error::PlayerPaused)
    } else {
        // FIX: Audio popping by adding a 10ms fade out effect here
        // NOTE: This is a missing feature in Rodio, see https://github.com/RustAudio/rodio/issues/889
        player.pause();
        let mut state = player_state_mut()?;
        state.set_playback_state(PlaybackState::Paused);
        Ok(())
    }
}

pub fn stop() -> Result<(), Error> {
    trace!("Stopping the playback");
    let player = player_handle()?;
    if player.empty() {
        Err(Error::PlayerStopped)
    } else {
        player.stop();
        let mut state = player_state_mut()?;
        state.set_playback_state(PlaybackState::Stopped);
        Ok(())
    }
}

pub fn toggle_playing() -> Result<(), Error> {
    trace!("Toggling playback state");
    let state = player_state_ref()?;
    let playback_state = state.playback_state;

    match playback_state {
        PlaybackState::Paused => {
            drop(state);
            play(None)
        }
        PlaybackState::Playing => {
            drop(state);
            pause()
        }
        PlaybackState::Stopped => {
            if state.current().is_some() {
                let pos = state.position;
                drop(state);
                play(Some(pos))
            } else {
                Err(Error::QueueEmpty)
            }
        }
    }
}

#[cfg(feature = "mpris")]
pub(crate) fn get_playback_state() -> Result<PlaybackState, Error> {
    let state = player_state_ref()?;
    Ok(state.playback_state)
}

#[cfg(feature = "mpris")]
pub(crate) fn get_current_meta() -> Result<Option<mpris_server::Metadata>, Error> {
    let state = player_state_ref()?;
    match state.current() {
        Some(track) => Ok(Some(mpris::get_meta(track, state.position))),
        None => Ok(None),
    }
}

#[cfg(feature = "mpris")]
pub(crate) fn get_loop_state() -> Result<LoopState, Error> {
    let state = player_state_ref()?;
    Ok(state.loop_state)
}

#[cfg(feature = "mpris")]
pub(crate) fn get_shuffle_state() -> Result<ShuffleState, Error> {
    let state = player_state_ref()?;
    Ok(state.shuffle_state)
}

#[cfg(feature = "mpris")]
pub(crate) fn get_player_position() -> Result<Duration, Error> {
    let state = player_state_ref()?;
    Ok(state.player_position)
}

#[cfg(feature = "mpris")]
pub(crate) fn get_player_volume() -> Result<PlayerVolume, Error> {
    let player = player_handle()?;
    Ok(PlayerVolume::new(player.volume()))
}

#[cfg(feature = "mpris")]
pub(crate) fn can_play() -> Result<bool, Error> {
    let state = player_state_ref()?;
    Ok(state.can_play())
}

#[cfg(feature = "mpris")]
pub(crate) fn can_pause() -> Result<bool, Error> {
    let state = player_state_ref()?;
    Ok(state.playback_state == PlaybackState::Playing)
}

#[cfg(feature = "mpris")]
pub(crate) fn can_go_next() -> Result<bool, Error> {
    let state = player_state_ref()?;
    Ok(state.can_go_next())
}

#[cfg(feature = "mpris")]
pub(crate) fn can_go_previous() -> Result<bool, Error> {
    let state = player_state_ref()?;
    Ok(state.can_go_previous())
}

// TEST: Add tests for this
/// Opens a URI that can either be a track, a directory with tracks, or an M3U8 playlist file.
pub fn open_uri(uri: PathBuf) -> Result<(), Error> {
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
        let tracks = tracks_from_paths(&files, true)?;
        if tracks.is_empty() {
            Err(Error::DirectoryWithNoTracks)
        } else {
            set_queue(Queue::Custom { label, tracks })
        }
    } else {
        trace!(
            "The provided URI {uri:?} is a file, so we're either opening an audio file or a playlist"
        );
        if let Ok(paths) = tracks_from_m3u8(&uri) {
            trace!("Loaded M3U8 playlist {uri:?}");
            let tracks = tracks_from_paths(&paths, true)?;
            return set_queue(Queue::Custom {
                label: uri.to_string_lossy().to_string(),
                tracks,
            });
        } else {
            trace!("The file does not appear to be an M3U8 playlist");
        }
        let label = uri.to_string_lossy().to_string();
        let track = tracks_from_paths(&[uri], false)?;
        set_queue(Queue::Custom {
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
pub fn play_new_queue(queue: impl Into<Queue>, index: Option<usize>) -> Result<(), Error> {
    let queue = queue.into();
    let mut state = player_state_mut()?;
    state.play_new_queue(queue, index);

    let player = player_handle()?;
    player.stop();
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
    background_save_state(state.clone());
    Ok(())
}

/// Set the queue to a list of track.
///
/// Note that if shuffle is enabled, the queue will be shuffled immediately after setting it. For
/// that reason, please use the `[play_new_queue]` function for setting the queue and then playing a
/// track at a specific index in that queue.
pub fn set_queue(queue: impl Into<Queue>) -> Result<(), Error> {
    trace!("Setting a new queue");
    let queue = queue.into();
    let mut state = player_state_mut()?;
    state.set_queue(queue);
    let player = player_handle()?;
    player.stop();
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
    background_save_state(state.clone());
    Ok(())
}

pub fn append_to_queue(queue: &mut Vec<Arc<Track>>) -> Result<(), Error> {
    trace!("Appending tracks to queue");
    let mut state = player_state_mut()?;
    state.append_tracks(queue);
    background_save_state(state.clone());
    Ok(())
}

pub fn remove_from_queue(indices: Vec<usize>) -> Result<(), Error> {
    trace!("Removing {} tracks from queue", indices.len());
    let player = player_handle()?;
    let mut state = player_state_mut()?;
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
    background_save_state(state.clone());
    Ok(())
}

pub fn skip_next() -> Result<(), Error> {
    trace!("Skipping to the next track");
    let player = player_handle()?;
    let mut state = player_state_mut()?;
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
        background_save_state(state.clone());
        Ok(())
    } else if state.queue_empty() {
        info!("Cannot skip to the next track, queue is empty");
        Err(Error::QueueEmpty)
    } else {
        info!("Cannot skip to the next track");
        Err(Error::CannotGoNext)
    }
}

pub fn skip_previous() -> Result<(), Error> {
    trace!("Skipping to the previous track");
    let player = player_handle()?;
    let mut state = player_state_mut()?;

    let guard = crate::CONFIG.read().unwrap();
    let config = guard.as_ref().unwrap();
    if let Some(threshold) = config.playback.rewind_threshold
        && state.player_position > threshold
    {
        trace!("Player position above skip threshold, resetting player position instead");
        drop(state);
        drop(player);
        return set_player_position(Duration::ZERO);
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
        background_save_state(state.clone());
        Ok(())
    } else if state.queue_empty() {
        info!("Cannot go to the previous track, queue is empty");
        Err(Error::QueueEmpty)
    } else {
        info!("Cannot go to the previous track");
        Err(Error::CannotGoPrevious)
    }
}

pub fn set_loop_state(loop_state: LoopState) -> Result<(), Error> {
    trace!("Setting loop state to {loop_state:?}");
    let mut state = player_state_mut()?;
    state.set_loop_state(loop_state);
    background_save_state(state.clone());
    Ok(())
}

pub fn cycle_loop_state() -> Result<(), Error> {
    trace!("Cycling loop state");
    let mut state = player_state_mut()?;
    let new_loop = state.loop_state.cycle();
    state.set_loop_state(new_loop);
    background_save_state(state.clone());
    Ok(())
}

pub fn set_shuffle_state(shuffle_state: ShuffleState) -> Result<(), Error> {
    trace!("Setting shuffle state to {shuffle_state:?}");
    let mut state = player_state_mut()?;
    state.set_shuffle_state(shuffle_state);
    background_save_state(state.clone());
    Ok(())
}

pub fn toggle_shuffle_state() -> Result<(), Error> {
    trace!("Toggling shuffle state");
    let mut state = player_state_mut()?;
    let shuffle_state = state.shuffle_state.toggle();
    trace!("Setting shuffle state to {shuffle_state:?}");
    state.set_shuffle_state(shuffle_state);
    background_save_state(state.clone());
    Ok(())
}

pub fn set_player_position(position: Duration) -> Result<(), Error> {
    trace!("Setting player position to {:?}", position.as_secs());
    let player = player_handle()?;
    let mut state = player_state_mut()?;
    if state.playback_state == PlaybackState::Stopped {
        return Err(Error::PlayerStopped);
    }
    if player.empty() {
        Err(Error::QueueEmpty)
    } else if let Some(track) = state.current()
        && position > track.duration
    {
        drop(state);
        skip_next()
    } else if let Err(e) = player.try_seek(position) {
        error!("Could not set player position: {e}");
        // Prevent MPRIS from showing incorrect data if seek is not supported
        #[cfg(feature = "mpris")]
        mpris::set_position(state.player_position);
        Err(Error::SeekNotSupported)
    } else {
        state.set_player_position(position);
        Ok(())
    }
}

/// When seeking, if the resulting position would result in a value smaller than this threshold, set
/// the position to 0s.
///
/// Similarly, if the difference between the duration of the current track and the resulting
/// position would be smaller than this value, skip to the next track.
///
/// This is to avoid the track not playing from the start when the user likely intends to seek to
/// the start or playing for a split second when the user likely meant to skip to the next track by
/// seeking forward.
static SEEK_ROUND_THRESHOLD: Duration = Duration::from_secs(1);

/// Mime types the backend can open via [`open_uri`], reported as the MPRIS `SupportedMimeType`s
/// property.
///
/// Audio mime types mirror the enabled `codec-*` features. Codec is only listed when its decoder is
/// actually compiled in. Playlist types are always listed.
#[cfg(feature = "mpris")]
static SUPPORTED_MIME_TYPES: LazyLock<Vec<String>> = LazyLock::new(|| {
    let mut mime_types: Vec<&str> = Vec::new();

    #[cfg(feature = "codec-mp3")]
    mime_types.extend(["audio/mpeg", "audio/MPA", "audio/mpa-robust"]);
    #[cfg(feature = "codec-mpa")]
    mime_types.extend(["audio/MPA", "audio/mpa-robust"]);
    #[cfg(feature = "codec-vorbis")]
    mime_types.extend(["audio/ogg", "audio/vorbis", "audio/vorbis-config"]);
    #[cfg(feature = "codec-opus")]
    mime_types.extend(["audio/ogg", "audio/webm"]);
    #[cfg(feature = "codec-flac")]
    mime_types.extend(["audio/flac", "audio/x-flac"]);
    #[cfg(feature = "codec-aac")]
    mime_types.extend(["audio/aac", "audio/mp4"]);
    #[cfg(feature = "codec-alac")]
    mime_types.extend(["audio/mp4"]);
    #[cfg(feature = "codec-wav")]
    mime_types.extend(["audio/vnd.wave", "audio/wav", "audio/wave", "audio/x-wav"]);
    #[cfg(feature = "codec-aiff")]
    mime_types.extend(["audio/aiff", "audio/x-aiff"]);
    #[cfg(feature = "codec-caf")]
    mime_types.extend(["audio/x-caf"]);
    #[cfg(feature = "codec-mkv")]
    mime_types.extend(["audio/matroska", "audio/webm"]);

    // `open_uri` reads M3U(M8) playlists directly, regardless of the codec features.
    mime_types.extend(["audio/x-mpegurl", "application/vnd.apple.mpegurl"]);

    mime_types.sort_unstable();
    mime_types.dedup();
    mime_types.into_iter().map(String::from).collect()
});

pub fn seek(delta: SignedDuration) -> Result<(), Error> {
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

    let player = player_handle()?;
    let pos = match delta {
        SignedDuration::Positive(positive_dur) => {
            let current_track = {
                let state = player_state_mut()?;
                state.current().cloned()
            };

            let sum = positive_dur.saturating_add(player.get_pos());
            if let Some(track) = current_track
                && sum > track.duration.saturating_sub(SEEK_ROUND_THRESHOLD)
            {
                drop(player);
                return skip_next();
            } else {
                trace!("Seeking player by {positive_dur:?}");
                sum
            }
        }
        SignedDuration::Negative(negative_dur) => {
            trace!("Seeking player by -{negative_dur:?}");
            let sub = player.get_pos().saturating_sub(negative_dur);
            if sub < SEEK_ROUND_THRESHOLD {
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
        player_state_mut()?.set_player_position(pos);
        Ok(())
    }
}

pub fn set_player_volume(volume: PlayerVolume) -> Result<(), Error> {
    trace!("Setting player volume to {:?}", volume);
    let player = player_handle()?;
    player.set_volume(volume.get());
    let mut state = player_state_mut()?;
    state.set_player_volume(volume);
    background_save_state(state.clone());
    Ok(())
}

pub(crate) fn init(
    #[cfg(feature = "mpris")] identity: String,
    #[cfg(feature = "mpris")] identifier: String,
) {
    trace!("Initializing the playback module");

    let state = match restore_state_from_cache() {
        Ok(state) => {
            debug!("Restored player state from cache");
            state
        }
        Err(restore_error) => {
            // Only a corrupt cache file is overwritten with a fresh state after this; an I/O
            // failure leaves the existing file untouched, since it is not known to be broken.
            let state = PlayerState::default();
            if matches!(restore_error, RestoreError::Corrupt(_)) {
                debug!("Creating a new state and attempting to save it in cache");
                background_save_state(state.clone());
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
            error!("Could not open the default sink, audio playback will not work: {e}");
            return;
        }
    };
    let player = Player::connect_new(handle.mixer());
    player.set_volume(state.player_volume.get());
    trace!("Player handle initialized, audio playback should work fine!");

    *PLAYER_STATE.write().unwrap() = Some(state.clone());
    *PLAYER_HANDLE.write().unwrap() = Some(Arc::new(player));

    event_pipeline::emit(crate::Event::Playback(Event::Initialized(state)));

    let mut state_guard = PLAYER_STATE.write().unwrap();
    let state = state_guard.as_mut().unwrap();
    if let Some(track) = state.current() {
        match track.open_source() {
            Ok(source) => {
                // It's fine to unwrap here, since we've just set the handle
                let player_guard = PLAYER_HANDLE.read().unwrap();
                let player = player_guard.as_ref().unwrap();
                player.append(source);
                player.pause();
                if let Err(e) = player.try_seek(state.player_position) {
                    error!("Couldn't set initial player position: {e}");
                    state.set_player_position(Duration::ZERO);
                }
                drop(player_guard);
            }
            Err(e) => {
                error!("Couldn't open the current track: {e}");
                state.set_playback_state(PlaybackState::Stopped);
            }
        }
    }
    drop(state_guard);

    #[cfg(feature = "mpris")]
    mpris::launch_server(identity, identifier);

    trace!("Playback module initialized");

    // The player position is enqueued for persistence periodically, so a crash loses at most
    // this much of the current position. The saver coalesces these with any pending operation
    // saves, so the cost is negligible; paused sessions skip the periodic save entirely.
    const POSITION_SAVE_TICKS: u32 = 100;
    let mut ticks_since_save: u32 = 0;

    let sleep_duration = Duration::from_millis(100);
    loop {
        thread::sleep(sleep_duration);
        let mut state_guard = PLAYER_STATE.write().unwrap();
        let state = state_guard.as_mut().unwrap();

        // Same here, we assume that the handle is valid for as long as this runs
        let player_guard = PLAYER_HANDLE.read().unwrap();
        let player = player_guard.as_ref().unwrap();
        if !player.is_paused() && !player.empty() {
            state.increment_player_position(sleep_duration);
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
            background_save_state(state.clone());
        }
        drop(state_guard);
        drop(player_guard);
    }
}
