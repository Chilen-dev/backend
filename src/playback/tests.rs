use std::{sync::Arc, time::Duration};

use crate::{
    music_lib::Track,
    playback::{
        Error, LoopState, PlaybackState, Queue, ShuffleState, SignedDuration, state::PlayerState,
    },
    tests::{setup_test_env, test_player, test_tracks},
};

// Higher values will reduce the chance of false positives but will increase the runtime of some
// tests.
const TEST_ITER_COUNT: u32 = 100;

/// A fresh state carrying the given tracks. Struct-update syntax (`..Default::default()`)
/// can't be built from here because `PlayerState` has a private mpris field.
fn state_with(tracks: Vec<Arc<Track>>) -> PlayerState {
    let mut state = PlayerState::mock();
    state.tracks = tracks;
    state
}

#[test]
fn removing_current_track_while_paused_stays_paused() {
    // Regression: removing the current track force-marked the state `Playing` without a
    // `player.play()` - silent sink, desynced state/MPRIS.
    let _guard = setup_test_env();
    let player = test_player();

    player
        .set_queue(Queue::Custom {
            label: String::new(),
            tracks: test_tracks(),
        })
        .expect("Couldn't set the queue");
    player.pump();
    player
        .player_state_mut()
        .set_playback_state(PlaybackState::Paused);

    player
        .remove_from_queue(vec![0])
        .expect("Couldn't remove the current track");
    player.pump();

    assert_eq!(
        player.player_state_ref().playback_state,
        PlaybackState::Paused
    );
}

#[test]
fn remove_tracks_non_adjacent_duplicates() {
    // Regression: non-adjacent duplicates double-counted `position_shift`, landing the queue on
    // the wrong track.
    let tracks: Vec<_> = Track::unique_tracks(5).into_iter().map(Arc::new).collect();
    let mut state = state_with(tracks.clone());
    state.position = 4;

    state.remove_tracks(vec![3, 1, 3]).unwrap();

    assert_eq!(state.tracks.len(), 3);
    assert_eq!(state.position, 2);
    assert_eq!(state.current().unwrap(), &tracks[4]);
}

#[test]
fn skip_next() {
    let mut state = state_with(Track::unique_tracks(5).into_iter().map(Arc::new).collect());
    while state.can_go_next() {
        println!("Position: {}", state.position);
        state.next_track().unwrap();
    }
    assert!(state.next_track().is_none());
    assert!(!state.set_shuffle_state(ShuffleState::On));
    state.position = 0;
    while state.can_go_next() {
        println!("Position: {}", state.position);
        state.next_track().unwrap();
    }
    assert!(state.next_track().is_none());
}

#[test]
fn skip_previous() {
    let mut state = state_with(Track::unique_tracks(5).into_iter().map(Arc::new).collect());
    while state.can_go_previous() {
        state.previous_track().unwrap();
    }
    assert!(state.previous_track().is_none());
    assert!(!state.set_shuffle_state(ShuffleState::On));
    state.position = 0;
    while state.can_go_previous() {
        state.previous_track().unwrap();
    }
    assert!(state.previous_track().is_none());
}

#[test]
fn track_loop() {
    let mut state = state_with(Track::unique_tracks(3).into_iter().map(Arc::new).collect());
    state.position = 1;
    state.loop_state = LoopState::Track;
    let track = state.tracks[state.position].clone();
    for _ in 0..state.tracks.len() {
        assert_eq!(state.next_track().unwrap(), &track);
    }
    for _ in 0..state.tracks.len() {
        assert_eq!(state.previous_track().unwrap(), &track);
    }

    state.position = 1;
    assert!(!state.set_shuffle_state(ShuffleState::On));
    for _ in 0..state.tracks.len() {
        assert_eq!(state.next_track().unwrap(), &track);
    }
    for _ in 0..state.tracks.len() {
        assert_eq!(state.previous_track().unwrap(), &track);
    }
}

#[test]
fn playlist_loop() {
    let mut state = state_with(Track::unique_tracks(4).into_iter().map(Arc::new).collect());
    state.loop_state = LoopState::Playlist;
    for _ in 0..state.tracks.len() + 2 {
        state.next_track().unwrap();
    }
    assert_eq!(&state.tracks[2], state.current().unwrap());
    for _ in 0..state.tracks.len() + 2 {
        state.previous_track().unwrap();
    }
    assert_eq!(&state.tracks[0], state.current().unwrap());
}

#[test]
fn shuffle_works() {
    let tracks: Vec<_> = Track::unique_tracks(10).into_iter().map(Arc::new).collect();
    let mut state = state_with(tracks.clone());
    assert!(!state.set_shuffle_state(ShuffleState::On));
    for _ in 0..TEST_ITER_COUNT {
        state.shuffle();
        assert_eq!(state.tracks, tracks);
        let track_indices: Vec<_> = tracks.iter().enumerate().map(|(i, _)| i).collect();
        if track_indices != state.shuffled_track_indices {
            return;
        }
    }
    panic!("Shuffle doesn't seem to be working!");
}

#[test]
fn shuffle_track_stays_the_same() {
    let mut state = state_with(Track::unique_tracks(10).into_iter().map(Arc::new).collect());
    state.position = rand::random_range(0..state.tracks.len());
    assert!(!state.set_shuffle_state(ShuffleState::On));
    let loops = [LoopState::Off, LoopState::Track, LoopState::Playlist];
    for loop_state in loops {
        state.set_loop_state(loop_state);
        println!("For loop state: {loop_state:?}");
        for i in 0..TEST_ITER_COUNT {
            let pre_track = if loop_state == LoopState::Track {
                Some(state.current().unwrap().clone())
            } else {
                None
            };
            if rand::random_range(0..5) == 1 {
                if state.shuffle_state.enabled() {
                    println!("Disabling shuffle!");
                    let track = &state.tracks[state.shuffled_track_indices[state.position]].clone();
                    assert!(!state.set_shuffle_state(ShuffleState::Off));
                    assert_eq!(state.current().unwrap(), &track.clone());
                } else {
                    println!("Enabling shuffle!");
                    let track = &state.tracks[state.position].clone();
                    assert!(!state.set_shuffle_state(ShuffleState::On));
                    assert_eq!(state.current().unwrap(), &track.clone());
                }
            }
            println!(
                "i: {i}, position: {}, shuffle: {:?}, tracks: {}, shuffled_tracks: {}",
                state.position,
                state.shuffle_state,
                state.tracks.len(),
                state.shuffled_track_indices.len()
            );
            let track = if rand::random() && state.can_go_next() {
                println!("Right!");
                state.next_track()
            } else {
                println!("Left!");
                state.previous_track()
            };
            if loop_state == LoopState::Track {
                assert_eq!(track, pre_track.as_ref());
            }
        }
    }
}

#[test]
fn test_set_queue() {
    let _guard = setup_test_env();
    let player = test_player();
    let tracks = test_tracks();

    player
        .set_queue(Queue::Custom {
            label: String::new(),
            tracks: tracks.clone(),
        })
        .expect("Couldn't set the track queue");
    player.pump();

    let state = player.player_state_ref();
    // The sink is deliberately untouched: loading it belongs to the playback loop, which
    // test builds compile out.
    assert_eq!(state.playback_state, PlaybackState::Stopped);
    assert_eq!(state.player_position, Duration::ZERO);
    assert_eq!(state.position, 0);
    assert_eq!(state.tracks, tracks);
}

// TEST: Playing a queue with no specified index
#[test]
fn test_play_new_queue() {
    const TEST_ITER_COUNT: usize = 100;

    let tracks: Vec<_> = Track::unique_tracks(10).into_iter().map(Arc::new).collect();
    let mut state = PlayerState::mock();

    for _ in 0..TEST_ITER_COUNT {
        assert!(!state.set_shuffle_state(ShuffleState::Off));
        let index = rand::random_range(0..tracks.len());
        let expected = tracks.get(index).cloned();
        state.play_new_queue(
            crate::playback::Queue::Custom {
                label: String::new(),
                tracks: tracks.clone(),
            },
            Some(index),
        );
        assert_eq!(state.current(), expected.as_ref());
        assert_eq!(state.position, index);

        assert!(!state.set_shuffle_state(ShuffleState::On));
        let index = rand::random_range(0..tracks.len());
        let expected = tracks.get(index).cloned();
        state.play_new_queue(
            crate::playback::Queue::Custom {
                label: String::new(),
                tracks: tracks.clone(),
            },
            Some(index),
        );
        assert_eq!(state.current(), expected.as_ref());
        assert_eq!(state.position, 0);
    }
}

#[test]
fn seek_zero_delta_is_rejected() {
    let _guard = setup_test_env();
    let result = test_player().seek(SignedDuration::Positive(Duration::ZERO));
    assert!(matches!(result, Err(Error::InvalidDuration)));
}

#[test]
fn seek_on_sub_threshold_track_skips_next() {
    let _guard = setup_test_env();
    let player = test_player();
    let tracks = test_tracks();

    player
        .set_queue(Queue::Custom {
            label: String::new(),
            tracks: tracks.clone(),
        })
        .expect("Couldn't set the queue");
    player.pump();

    let mut short = Track::unique_tracks(1).into_iter().next().unwrap();
    short.duration = Duration::from_millis(500);

    let mut state = state_with(tracks.clone());
    state.tracks.insert(0, Arc::new(short));
    *player.state.write().unwrap() = state;

    // Pre-fix, `duration - SEEK_ROUND_THRESHOLD` underflowed and panicked while holding the
    // state write lock, poisoning it for every later backend call.
    player
        .seek(SignedDuration::Positive(Duration::from_secs(1)))
        .expect("Seeking on a sub-threshold track must not panic");
    player.pump();

    let state = player.player_state_ref();
    assert_eq!(state.position, 1);
    assert_eq!(state.playback_state, PlaybackState::Playing);
}

#[test]
fn volume_and_seek_duration_sanitize_extremes() {
    // NaN slips through f64::clamp; it must not reach the audio pipeline.
    assert_eq!(crate::playback::PlayerVolume::new(f64::NAN).get(), 0.0);
    assert_eq!(crate::playback::PlayerVolume::new(-1.0).get(), 0.0);
    assert_eq!(crate::playback::PlayerVolume::new(2.0).get(), 1.0);
    // `abs` overflows on i64::MIN; the magnitude must still be representable.
    assert_eq!(
        SignedDuration::from_secs(i64::MIN),
        SignedDuration::Negative(Duration::from_secs(1 << 63))
    );
}

#[test]
fn seek_below_round_threshold_seeks_in_place() {
    let _guard = setup_test_env();
    let player = test_player();
    let tracks = test_tracks();

    // Set the queue first: seeks reason from the state, which the queue populates.
    player
        .set_queue(Queue::Custom {
            label: String::new(),
            tracks: tracks.clone(),
        })
        .expect("Couldn't set the queue");
    player.pump();

    let state = state_with(tracks);
    *player.state.write().unwrap() = state;

    player
        .seek(SignedDuration::Positive(Duration::from_secs(1)))
        .expect("Seeking within the threshold must succeed");
    player.pump();

    // The delta seek lands at 1s plus whatever the sink had already pulled before it
    // paused, so exact equality would be a race. The skip path would land at 0s and
    // fails the lower bound.
    let position = player.player_state_ref().player_position;
    assert!(
        position >= Duration::from_secs(1) && position < Duration::from_secs(2),
        "expected an in-place seek to roughly 1s, got {position:?}"
    );
}
