use std::{fs::read, path::PathBuf, sync::LazyLock, time::Duration};

use log::{error, trace, warn};
use serde::{Deserialize, Serialize};
use serde_json::{Deserializer, Serializer};

use crate::{
    Error,
    music_lib::{CACHE_DIR, Track, find_tracks_by_hashes},
    playback::{LoopState, PlaybackState, PlayerState, PlayerVolume, QueueSource, ShuffleState},
};

static STATE_FILE: LazyLock<PathBuf> = LazyLock::new(|| {
    let mut data = CACHE_DIR.read().unwrap().clone().unwrap();
    data.push("player_state");
    data
});

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PlayerStateStored {
    position: usize,
    player_position: Duration,
    player_volume: PlayerVolume,
    track_hashes: Vec<u64>,
    shuffled_track_indices: Vec<usize>,
    queue_source: QueueSource,
    shuffle_state: ShuffleState,
    loop_state: LoopState,
}

impl From<PlayerState> for PlayerStateStored {
    fn from(value: PlayerState) -> Self {
        let track_hashes = Track::hash_tracks(value.tracks);
        Self {
            position: value.position,
            player_position: value.player_position,
            player_volume: value.player_volume,
            track_hashes,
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

impl TryFrom<PlayerStateStored> for PlayerState {
    type Error = Error;
    fn try_from(value: PlayerStateStored) -> Result<Self, Self::Error> {
        let (tracks, shuffled_track_indices) = {
            let result = find_tracks_by_hashes(value.track_hashes)?;
            if !result.unmatched.is_empty() {
                warn!("{} missing tracks in the queue", result.unmatched.len());
                let indices = result.matched.iter().enumerate().map(|(i, _)| i).collect();
                (result.matched, indices)
            } else {
                let mut indices_deduped = value.shuffled_track_indices;
                indices_deduped.dedup();
                if result.matched.len() == indices_deduped.len()
                    && indices_deduped.iter().max().unwrap_or(&0) < &result.matched.len()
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
        let position = value.position.min(tracks.len().saturating_sub(1));
        Ok(Self {
            position,
            player_position: value.player_position,
            player_volume: value.player_volume,
            playback_state,
            tracks,
            shuffled_track_indices,
            queue_source: value.queue_source,
            shuffle_state: value.shuffle_state,
            loop_state: value.loop_state,
        })
    }
}

pub(crate) fn save_state(state: PlayerState) -> Result<(), String> {
    let state_stored: PlayerStateStored = state.into();
    let bytes = state_stored.serialize_to_bytes()?;

    // Synchronous so `shutdown` can rely on the save being flushed when this returns.
    crate::persistence::write_atomic(&STATE_FILE.clone(), &bytes).map_err(|e| {
        error!("Could not save the player state to cache: {e}");
        e.to_string()
    })
}

/// Queues a serialized snapshot of the player state for the persistence thread.
///
/// Does nothing when the cache directory is not configured (e.g. in tests without config), since
/// there would be nowhere to persist to.
pub(crate) fn background_save_state(state: PlayerState) {
    if CACHE_DIR.read().unwrap().is_none() {
        warn!("The cache directory is not set - this is expected in a testing environment");
        return;
    }

    let state_stored: PlayerStateStored = state.into();
    let bytes = if let Ok(bytes) = state_stored.serialize_to_bytes() {
        bytes
    } else {
        return;
    };

    crate::persistence::queue_save(crate::persistence::SaveJob {
        path: STATE_FILE.clone(),
        bytes,
    });
}

/// Why restoring the player state from cache failed.
///
/// Distinguishes I/O failures from corrupt data: a corrupt cache file is replaced with a fresh
/// state on the next save, while an I/O failure leaves the existing file untouched.
#[derive(Debug)]
pub(crate) enum RestoreError {
    Unreadable(String),
    Corrupt(String),
}

pub(crate) fn restore_state_from_cache() -> Result<PlayerState, RestoreError> {
    let state_file = STATE_FILE.clone();

    trace!("Restoring player state from {state_file:?}");

    let state_exists = match state_file.try_exists() {
        Ok(exists) => exists,
        Err(e) => {
            error!("Could not check if the player state file exists: {e}");
            return Err(RestoreError::Unreadable(e.to_string()));
        }
    };

    if state_exists {
        let data = match read(state_file) {
            Ok(data) => data,
            Err(e) => {
                error!("Could not read the player state cache: {e}");
                return Err(RestoreError::Unreadable(e.to_string()));
            }
        };

        let state_raw = match PlayerStateStored::deserialize(&mut Deserializer::from_slice(&data)) {
            Ok(data) => data,
            Err(e) => {
                error!("Could not decode the contents of the player state file: {e}");
                return Err(RestoreError::Corrupt(e.to_string()));
            }
        };

        match PlayerState::try_from(state_raw) {
            Ok(state) => Ok(state),
            Err(e) => {
                error!("Could not restore player state from cache: {e}");
                Err(RestoreError::Corrupt(e.to_string()))
            }
        }
    } else {
        Ok(PlayerState::default())
    }
}
