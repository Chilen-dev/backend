use std::sync::Arc;

use crate::{
    music_lib::Track,
    playback::{PlayerState, ShuffleState},
};

// `play_new_queue` should clamp out-of-range indices instead of panicking (shuffle on)
// or carrying an invalid position (shuffle off)
#[test]
fn play_new_queue_clamps_oob_index_with_shuffle() {
    let tracks: Vec<_> = Track::unique_tracks(3).into_iter().map(Arc::new).collect();
    let mut state = PlayerState::default();
    assert!(!state.set_shuffle_state(ShuffleState::On));

    state.play_new_queue(
        crate::playback::Queue::Custom {
            label: String::new(),
            tracks: tracks.clone(),
        },
        Some(7),
    );

    // Clamped to the last track, then `shuffle()` moves it first and resets the position.
    assert_eq!(state.position, 0);
    assert_eq!(state.current(), tracks.last());
    assert_eq!(state.tracks, tracks);
}

#[test]
fn play_new_queue_empty_queue_with_index_is_safe() {
    let mut state = PlayerState::default();

    state.play_new_queue(
        crate::playback::Queue::Custom {
            label: String::new(),
            tracks: Vec::new(),
        },
        Some(0),
    );

    assert_eq!(state.position, 0);
    assert_eq!(state.current(), None);
}
