use std::sync::Arc;

use crate::{
    music_lib::{Track, TrackId},
    playback::{PlayerState, QueueSourceKey, ShuffleState},
};

/// The ids of the given tracks, in order - what the queue stores.
fn ids_of(tracks: &[Arc<Track>]) -> Vec<TrackId> {
    tracks.iter().map(|t| t.track_id()).collect()
}

fn custom_source() -> QueueSourceKey {
    QueueSourceKey::Custom {
        label: String::new(),
    }
}

// `play_new_queue` should clamp out-of-range indices instead of panicking (shuffle on)
// or carrying an invalid position (shuffle off)
#[test]
fn play_new_queue_clamps_oob_index_with_shuffle() {
    let tracks: Vec<_> = Track::unique_tracks(3).into_iter().map(Arc::new).collect();
    let ids = ids_of(&tracks);
    let mut state = PlayerState::mock();
    assert!(!state.set_shuffle_state(ShuffleState::On));

    state.play_new_queue(custom_source(), ids.clone(), Some(7));

    // Clamped to the last track, then `shuffle()` moves it first and resets the position.
    assert_eq!(state.position, 0);
    assert_eq!(state.current_id(), tracks.last().map(|t| t.track_id()));
    let queued = state.entries.iter().map(|e| e.id).collect::<Vec<_>>();
    assert_eq!(queued, ids, "the queue stores identities, in order");
    // Every entry records its source and its index within it.
    assert!(
        state
            .entries
            .iter()
            .enumerate()
            .all(|(i, entry)| entry.source == custom_source() && entry.source_index == i),
        "each entry carries the source it came from and its in-source index"
    );
    assert_eq!(state.queue_source, custom_source());
}

#[test]
fn play_new_queue_empty_queue_with_index_is_safe() {
    let mut state = PlayerState::mock();

    state.play_new_queue(custom_source(), Vec::new(), Some(0));

    assert_eq!(state.position, 0);
    assert_eq!(state.current_id(), None);
}
