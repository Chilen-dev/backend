use std::{fs::read, path::PathBuf, time::Duration};

use log::{error, trace, warn};
use serde::{Deserialize, Serialize};
use serde_json::{Deserializer, Serializer};

use crate::{
    music_lib::{self, Library},
    persistence::Persistence,
    playback::{
        Error, LoopState, PlaybackState, PlayerState, PlayerVolume, QueueEntry, QueueSourceKey,
        ShuffleState,
    },
};

pub(crate) fn state_file(mut cache_dir: PathBuf) -> PathBuf {
    cache_dir.push("player_state");
    cache_dir
}

/// The persisted player state: queue ids with provenance, never resolved tracks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PlayerStateStored {
    position: usize,
    player_position: Duration,
    player_volume: PlayerVolume,
    entries: Vec<QueueEntry>,
    shuffled_track_indices: Vec<usize>,
    queue_source: QueueSourceKey,
    shuffle_state: ShuffleState,
    loop_state: LoopState,
}

impl From<PlayerState> for PlayerStateStored {
    fn from(value: PlayerState) -> Self {
        Self {
            position: value.position,
            player_position: value.player_position,
            player_volume: value.player_volume,
            entries: value.entries,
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
    /// Filters the stored entries against the loaded library and writes the result into
    /// `state`, leaving its event pipeline and MPRIS dispatch untouched. Entries whose
    /// id no longer resolves are dropped at restore. Notifications fire last, so
    /// listeners never observe a half-applied state.
    pub(crate) fn apply(
        &self,
        state: &mut PlayerState,
        library: &Library,
    ) -> Result<(), music_lib::Error> {
        let (entries, dropped) = {
            let lib = library.library_ref()?;
            let mut entries = Vec::with_capacity(self.entries.len());
            let mut dropped = 0;
            for entry in &self.entries {
                if lib.find_track_by_id(entry.id).is_some() {
                    entries.push(entry.clone());
                } else {
                    dropped += 1;
                }
            }
            if dropped > 0 {
                warn!("{dropped} missing tracks in the queue");
            }
            (entries, dropped)
        };

        // Stored shuffle positions index the pre-filter order; if anything was dropped
        // (or the stored permutation doesn't fit the restored queue), fall back to the
        // identity permutation rather than trusting stale indices.
        let shuffled_track_indices = if dropped > 0 {
            (0..entries.len()).collect()
        } else {
            let mut indices_deduped = self.shuffled_track_indices.clone();
            indices_deduped.dedup();
            if indices_deduped.len() == entries.len()
                && indices_deduped.iter().copied().max().unwrap_or(0) < entries.len()
            {
                indices_deduped
            } else {
                (0..entries.len()).collect()
            }
        };
        let playback_state = if entries.is_empty() {
            PlaybackState::Stopped
        } else {
            PlaybackState::Paused
        };
        state.position = self.position.min(entries.len().saturating_sub(1));
        state.player_position = self.player_position;
        state.player_volume = self.player_volume;
        state.entries = entries;
        state.shuffled_track_indices = shuffled_track_indices;
        state.queue_source = self.queue_source.clone();
        state.shuffle_state = self.shuffle_state;
        state.loop_state = self.loop_state;
        state.set_playback_state(playback_state);
        if !state.entries.is_empty() {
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
/// no cache file. Filtering the queue happens later, via [`PlayerStateStored::apply`],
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{music_lib::TrackId, tests::test_library};

    fn stored(entries: Vec<QueueEntry>, shuffled: Vec<usize>) -> PlayerStateStored {
        PlayerStateStored {
            position: 1,
            player_position: Duration::ZERO,
            player_volume: PlayerVolume::default(),
            entries,
            shuffled_track_indices: shuffled,
            queue_source: QueueSourceKey::Custom {
                label: "test".into(),
            },
            shuffle_state: ShuffleState::Off,
            loop_state: LoopState::Off,
        }
    }

    #[test]
    fn restore_drops_entries_the_library_never_knew() {
        // An id whose track is gone must be dropped at restore and the shuffle
        // permutation rebuilt to fit.
        let library = test_library();
        let live = crate::tests::test_tracks();
        let live_id = live[0].track_id();
        let dead = QueueEntry {
            id: TrackId(u64::MAX),
            source: QueueSourceKey::Library,
            source_index: 4,
        };
        let keep = QueueEntry {
            id: live_id,
            source: QueueSourceKey::Library,
            source_index: 5,
        };
        // A permutation over the *stored* three-entry order must not survive one entry
        // being dropped: it would point past the restored queue.
        let stored = stored(vec![dead, keep.clone()], vec![2, 0, 1]);

        let mut state = PlayerState::mock();
        stored.apply(&mut state, library).expect("apply");

        assert_eq!(
            state.entries,
            vec![keep.clone()],
            "unresolvable ids are dropped; provenance rides along for the survivors"
        );
        assert_eq!(
            state.shuffled_track_indices,
            vec![0],
            "stale shuffle indices are rebuilt when entries were dropped"
        );
        assert_eq!(state.position, 0, "position clamps to the restored queue");
        assert_eq!(state.playback_state, PlaybackState::Paused);
        assert_eq!(
            state.queue_source,
            QueueSourceKey::Custom {
                label: "test".into()
            }
        );
    }

    #[test]
    fn restore_keeps_a_valid_shuffle_permutation() {
        let library = test_library();
        let live = crate::tests::test_tracks();
        let entries: Vec<QueueEntry> = live
            .iter()
            .map(|track| QueueEntry {
                id: track.track_id(),
                source: QueueSourceKey::Library,
                source_index: 0,
            })
            .collect();
        let len = entries.len();
        let mut shuffled: Vec<usize> = (0..len).collect();
        shuffled.swap(0, len - 1);
        let stored = stored(entries.clone(), shuffled.clone());

        let mut state = PlayerState::mock();
        stored.apply(&mut state, library).expect("apply");

        assert_eq!(state.entries, entries, "nothing to filter, nothing dropped");
        assert_eq!(
            state.shuffled_track_indices, shuffled,
            "a permutation fitting the queue survives the roundtrip"
        );
    }
}
