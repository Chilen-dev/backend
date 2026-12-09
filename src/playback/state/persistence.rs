use std::{fs::read, path::PathBuf, time::Duration};

use log::{error, trace, warn};
use serde::{Deserialize, Serialize};
use serde_json::{Deserializer, Serializer};

use crate::{
    music_lib::{self, Library, PlaylistId, Track, TrackId},
    persistence::Persistence,
    playback::{
        Error, LoopState, PlaybackState, PlayerState, PlayerVolume, QueueSource, ShuffleState,
    },
};

pub(crate) fn state_file(mut cache_dir: PathBuf) -> PathBuf {
    cache_dir.push("player_state");
    cache_dir
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PlayerStateStored {
    position: usize,
    player_position: Duration,
    player_volume: PlayerVolume,
    track_ids: Vec<TrackId>,
    shuffled_track_indices: Vec<usize>,
    queue_source: QueueSource,
    shuffle_state: ShuffleState,
    loop_state: LoopState,
}

impl From<PlayerState> for PlayerStateStored {
    fn from(value: PlayerState) -> Self {
        let track_ids = Track::get_track_ids(value.tracks);
        Self {
            position: value.position,
            player_position: value.player_position,
            player_volume: value.player_volume,
            track_ids,
            shuffled_track_indices: value.shuffled_track_indices,
            queue_source: value.queue_source,
            shuffle_state: value.shuffle_state,
            loop_state: value.loop_state,
        }
    }
}

impl PlayerStateStored {
    fn serialize_to_bytes(self) -> Result<Vec<u8>, String> {
        let mut bytes = Vec::new();
        if let Err(e) = self.serialize(&mut Serializer::new(&mut bytes)) {
            error!("Could not serialize the player state: {e}");
            return Err(e.to_string());
        }
        Ok(bytes)
    }
}

impl PlayerStateStored {
    /// Resolves the stored ids against the loaded library and writes the result into
    /// `state`, leaving its event pipeline and MPRIS dispatch untouched.
    ///
    /// Notifications fire last, so listeners never observe a half-applied state.
    pub(crate) fn apply(
        &self,
        state: &mut PlayerState,
        library: &Library,
    ) -> Result<(), music_lib::Error> {
        let (tracks, shuffled_track_indices) = {
            let result = library.find_tracks_by_ids(&self.track_ids)?;
            if !result.unmatched.is_empty() {
                warn!("{} missing tracks in the queue", result.unmatched.len());
                let indices = result.matched.iter().enumerate().map(|(i, _)| i).collect();
                (result.matched, indices)
            } else {
                let mut indices_deduped = self.shuffled_track_indices.clone();
                indices_deduped.dedup();
                if result.matched.len() == indices_deduped.len()
                    && indices_deduped.iter().copied().max().unwrap_or(0) < result.matched.len()
                {
                    (result.matched, indices_deduped)
                } else {
                    let indices = result.matched.iter().enumerate().map(|(i, _)| i).collect();
                    (result.matched, indices)
                }
            }
        };
        let playback_state = if tracks.is_empty() {
            PlaybackState::Stopped
        } else {
            PlaybackState::Paused
        };
        state.position = self.position.min(tracks.len().saturating_sub(1));
        state.player_position = self.player_position;
        state.player_volume = self.player_volume;
        state.tracks = tracks;
        state.shuffled_track_indices = shuffled_track_indices;
        state.queue_source = self.queue_source.clone();
        // Files written before queue sources carried a playlist id hold the default; a
        // name lookup restores the real one. A miss keeps the stored values: the
        // playlist may have been renamed while the backend was off.
        if let QueueSource::Playlist { id, name } = state.queue_source.clone()
            && id == PlaylistId::default()
            && let Ok(playlist) = library.find_playlist_by_name(&name)
        {
            state.queue_source = QueueSource::Playlist {
                id: playlist.playlist_id(),
                name,
            };
        }
        state.shuffle_state = self.shuffle_state;
        state.loop_state = self.loop_state;
        state.set_playback_state(playback_state);
        if !state.tracks.is_empty() {
            state.on_track_changed();
        }
        Ok(())
    }
}

pub(crate) fn save_state(state: PlayerState, cache_dir: PathBuf) -> Result<(), Error> {
    let state_stored: PlayerStateStored = state.into();
    let bytes = state_stored
        .serialize_to_bytes()
        .map_err(Error::StateWriteFailed)?;

    // Synchronous so `shutdown` can rely on the save being flushed when this returns.
    crate::persistence::write_atomic(&state_file(cache_dir), &bytes).map_err(|e| {
        error!("Could not save the player state to cache: {e}");
        Error::StateWriteFailed(e.to_string())
    })
}

/// Queues a serialized snapshot of the player state for the saver thread.
pub(crate) fn background_save_state(
    persistence: &Persistence,
    state: PlayerState,
    cache_dir: PathBuf,
) {
    let state_stored: PlayerStateStored = state.into();
    let bytes = if let Ok(bytes) = state_stored.serialize_to_bytes() {
        bytes
    } else {
        return;
    };

    persistence.queue_save(crate::persistence::SaveJob {
        path: state_file(cache_dir),
        bytes,
    });
}

/// Why restoring the player state from cache failed.
#[derive(Debug)]
pub(crate) enum RestoreError {
    Unreadable(String),
    Corrupt(String),
}

impl std::fmt::Display for RestoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unreadable(e) => write!(f, "The player state cache is unreadable: {e}"),
            Self::Corrupt(e) => write!(f, "The player state cache is corrupt: {e}"),
        }
    }
}

impl std::error::Error for RestoreError {}

/// Reads the cached player state without touching the library: `Ok(None)` when there is
/// no cache file. Resolving the queue happens later, via [`PlayerStateStored::apply`],
/// once the library has loaded, so a library that is still indexing never fails this.
pub(crate) fn read_cached_state(
    cache_dir: PathBuf,
) -> Result<Option<PlayerStateStored>, RestoreError> {
    let state_file = state_file(cache_dir);

    trace!("Reading player state from {state_file:?}");

    let state_exists = match state_file.try_exists() {
        Ok(exists) => exists,
        Err(e) => {
            error!("Could not check if the player state file exists: {e}");
            return Err(RestoreError::Unreadable(e.to_string()));
        }
    };

    if !state_exists {
        return Ok(None);
    }

    let data = match read(state_file) {
        Ok(data) => data,
        Err(e) => {
            error!("Could not read the player state cache: {e}");
            return Err(RestoreError::Unreadable(e.to_string()));
        }
    };

    match PlayerStateStored::deserialize(&mut Deserializer::from_slice(&data)) {
        Ok(stored) => Ok(Some(stored)),
        Err(e) => {
            error!("Could not decode the contents of the player state file: {e}");
            Err(RestoreError::Corrupt(e.to_string()))
        }
    }
}
