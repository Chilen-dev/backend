use std::{fs::read, path::PathBuf, time::Duration};

use log::{error, trace, warn};
use serde::{Deserialize, Serialize};
use serde_json::{Deserializer, Serializer};

#[cfg(feature = "mpris")]
use crate::playback::mpris::MprisDispatch;
use crate::{
    event_pipeline::EventPipeline,
    music_lib::{self, Library, Track, TrackId},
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
struct PlayerStateStored {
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
    pub fn restore(
        self,
        library: &Library,
        events: EventPipeline,
        #[cfg(feature = "mpris")] mpris_dispatch: MprisDispatch,
    ) -> Result<PlayerState, music_lib::Error> {
        let (tracks, shuffled_track_indices) = {
            let result = library.find_tracks_by_ids(&self.track_ids)?;
            if !result.unmatched.is_empty() {
                warn!("{} missing tracks in the queue", result.unmatched.len());
                let indices = result.matched.iter().enumerate().map(|(i, _)| i).collect();
                (result.matched, indices)
            } else {
                let mut indices_deduped = self.shuffled_track_indices;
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
        let position = self.position.min(tracks.len().saturating_sub(1));
        Ok(PlayerState {
            position,
            player_position: self.player_position,
            player_volume: self.player_volume,
            playback_state,
            tracks,
            shuffled_track_indices,
            queue_source: self.queue_source,
            shuffle_state: self.shuffle_state,
            loop_state: self.loop_state,
            events,
            #[cfg(feature = "mpris")]
            mpris_dispatch,
        })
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

pub(crate) fn restore_state_from_cache(
    cache_dir: PathBuf,
    library: &Library,
    events: EventPipeline,
    #[cfg(feature = "mpris")] mpris_dispatch: MprisDispatch,
) -> Result<PlayerState, RestoreError> {
    let state_file = state_file(cache_dir);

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

        #[cfg(feature = "mpris")]
        let result = state_raw.restore(library, events, mpris_dispatch);
        #[cfg(not(feature = "mpris"))]
        let result = state_raw.restore(library, events);

        match result {
            Ok(state) => Ok(state),
            Err(e) => {
                error!("Could not restore player state from cache: {e}");
                Err(RestoreError::Corrupt(e.to_string()))
            }
        }
    } else {
        #[cfg(feature = "mpris")]
        {
            Ok(PlayerState::empty(events, mpris_dispatch))
        }
        #[cfg(not(feature = "mpris"))]
        {
            Ok(PlayerState::empty(events))
        }
    }
}
