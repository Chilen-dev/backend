use std::sync::Arc;

use crate::{
    music_lib::{Track, TrackId},
    playback::{LoopState, PlaybackState, PlayerState, QueueEntry, QueueSourceKey, ShuffleState},
    statistics::Statistics,
    tests::{test_library, test_tracks},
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

/// A playing state parked at `position` over the given entries, shuffle and loop off.
fn playing_at(position: usize, entries: Vec<QueueEntry>) -> PlayerState {
    let mut state = PlayerState::mock();
    state.entries = entries;
    state.shuffled_track_indices = (0..state.entries.len()).collect();
    state.position = position;
    state.shuffle_state = ShuffleState::Off;
    state.loop_state = LoopState::Off;
    state.set_playback_state(PlaybackState::Playing);
    state
}

fn queue_entry(id: TrackId, source_index: usize) -> QueueEntry {
    QueueEntry {
        id,
        source: custom_source(),
        source_index,
    }
}

// A reload that removed the playing track must stop playback on the next entry.
#[test]
fn gone_current_track_stops_on_the_next_entry() {
    let library = test_library();
    let live = test_tracks()[0].track_id();
    let mut state = playing_at(
        0,
        vec![queue_entry(TrackId(u64::MAX), 0), queue_entry(live, 1)],
    );

    assert!(state.stop_if_current_gone(library, &Statistics::mock()));
    assert_eq!(state.position, 1, "jumped one entry forward");
    assert_eq!(state.current_id(), Some(live));
    assert_eq!(state.playback_state, PlaybackState::Stopped);
}

// A current track that still resolves must not interrupt playback.
#[test]
fn a_resolvable_current_track_keeps_playing() {
    let library = test_library();
    let live = test_tracks()[0].track_id();
    let mut state = playing_at(0, vec![queue_entry(live, 0)]);

    assert!(!state.stop_if_current_gone(library, &Statistics::mock()));
    assert_eq!(state.position, 0);
    assert_eq!(state.playback_state, PlaybackState::Playing);
}

// With no next entry there is nowhere to jump: stop in place instead.
#[test]
fn a_gone_current_at_the_end_stops_in_place() {
    let library = test_library();
    let mut state = playing_at(0, vec![queue_entry(TrackId(u64::MAX), 0)]);

    assert!(state.stop_if_current_gone(library, &Statistics::mock()));
    assert_eq!(state.position, 0, "nowhere to jump");
    assert_eq!(state.playback_state, PlaybackState::Stopped);
}
