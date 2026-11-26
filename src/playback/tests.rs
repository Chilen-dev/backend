use std::{
    sync::{Arc, mpsc},
    time::Duration,
};

use crate::{
    EVENT_SENDER,
    music_lib::{Track, get_library},
    playback::{
        LoopState, PlaybackState, Queue, ShuffleState, SignedDuration, player_handle,
        remove_from_queue, seek, set_queue,
        state::{PLAYER_STATE, PlayerState},
    },
    tests::setup_test_env,
};

// Higher values will reduce the chance of false positives but will increase the runtime of some
// tests.
const TEST_ITER_COUNT: u32 = 100;

#[test]
fn removing_current_track_while_paused_stays_paused() {
    // Regression for T1.10: removing the current track force-marked the state
    // `Playing` without a `player.play()` — silent sink, desynced state/MPRIS.
    setup_test_env();
    let lib = get_library();

    set_queue(Queue::Custom {
        label: String::new(),
        tracks: lib.tracks.clone(),
    })
    .expect("Couldn't set the queue");
    {
        let mut guard = PLAYER_STATE.write().unwrap();
        guard
            .as_mut()
            .unwrap()
            .set_playback_state(PlaybackState::Paused);
    }

    remove_from_queue(vec![0]).expect("Couldn't remove the current track");

    let guard = PLAYER_STATE.read().unwrap();
    let state = guard.as_ref().unwrap();
    assert_eq!(state.playback_state, PlaybackState::Paused);
}

#[test]
fn remove_tracks_non_adjacent_duplicates() {
    // Regression for T1.11: non-adjacent duplicates double-counted `position_shift`,
    // landing the queue on the wrong track.
    let tracks: Vec<_> = Track::unique_tracks(5).into_iter().map(Arc::new).collect();
    let mut state = PlayerState {
        tracks: tracks.clone(),
        position: 4,
        ..Default::default()
    };

    state.remove_tracks(vec![3, 1, 3]).unwrap();

    assert_eq!(state.tracks.len(), 3);
    assert_eq!(state.position, 2);
    assert_eq!(state.current().unwrap(), &tracks[4]);
}

#[test]
fn skip_next() {
    let mut state = PlayerState {
        tracks: Track::unique_tracks(5).into_iter().map(Arc::new).collect(),
        ..Default::default()
    };
    while state.can_go_next() {
        println!("Position: {}", state.position);
        state.next_track().unwrap();
    }
    assert!(state.next_track().is_none());
    state.set_shuffle_state(ShuffleState::On);
    state.position = 0;
    while state.can_go_next() {
        println!("Position: {}", state.position);
        state.next_track().unwrap();
    }
    assert!(state.next_track().is_none());
}

#[test]
fn skip_previous() {
    let mut state = PlayerState {
        tracks: Track::unique_tracks(5).into_iter().map(Arc::new).collect(),
        ..Default::default()
    };
    while state.can_go_previous() {
        state.previous_track().unwrap();
    }
    assert!(state.previous_track().is_none());
    state.set_shuffle_state(ShuffleState::On);
    state.position = 0;
    while state.can_go_previous() {
        state.previous_track().unwrap();
    }
    assert!(state.previous_track().is_none());
}

#[test]
fn track_loop() {
    let mut state = PlayerState {
        tracks: Track::unique_tracks(3).into_iter().map(Arc::new).collect(),
        ..Default::default()
    };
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
    state.set_shuffle_state(ShuffleState::On);
    for _ in 0..state.tracks.len() {
        assert_eq!(state.next_track().unwrap(), &track);
    }
    for _ in 0..state.tracks.len() {
        assert_eq!(state.previous_track().unwrap(), &track);
    }
}

#[test]
fn playlist_loop() {
    let mut state = PlayerState {
        tracks: Track::unique_tracks(4).into_iter().map(Arc::new).collect(),
        ..Default::default()
    };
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
    let mut state = PlayerState {
        tracks: tracks.clone(),
        ..Default::default()
    };
    state.set_shuffle_state(ShuffleState::On);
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
    let mut state = PlayerState {
        tracks: Track::unique_tracks(10).into_iter().map(Arc::new).collect(),
        ..Default::default()
    };
    state.position = rand::random_range(0..state.tracks.len() - 1);
    state.set_shuffle_state(ShuffleState::On);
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
                    state.set_shuffle_state(ShuffleState::Off);
                    assert_eq!(state.current().unwrap(), &track.clone());
                } else {
                    println!("Enabling shuffle!");
                    let track = &state.tracks[state.position].clone();
                    state.set_shuffle_state(ShuffleState::On);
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
    setup_test_env();
    let lib = get_library();
    let tracks: Vec<_> = lib.tracks;
    set_queue(crate::playback::Queue::Custom {
        label: String::new(),
        tracks: tracks.clone(),
    })
    .expect("Couldn't set the track queue");
    let mut state_guard = PLAYER_STATE.write().unwrap();
    let state = state_guard.as_mut().unwrap();
    let player = player_handle().unwrap();
    assert!(player.is_paused());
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
    let mut state = PlayerState::default();

    for _ in 0..TEST_ITER_COUNT {
        state.set_shuffle_state(ShuffleState::Off);
        let index = rand::random_range(0..tracks.len() - 1);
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

        state.set_shuffle_state(ShuffleState::On);
        let index = rand::random_range(0..tracks.len() - 1);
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

// Checks whether setting the queue via `set_queue` triggers the `TracksChanged` event.
#[test]
fn test_set_queue_emits_tracks_changed() {
    let (sender, receiver) = mpsc::channel();
    {
        let mut sender_guard = EVENT_SENDER.write().unwrap();
        *sender_guard = Some(sender);
    }
    let mut state = PlayerState::default();

    let dummy_track = Arc::new(Track::default());
    let queue = Queue::Custom {
        label: "Test Queue".to_string(),
        tracks: vec![dummy_track],
    };

    state.set_queue(queue);

    let mut found_tracks_changed = false;
    while let Ok(event) = receiver.try_recv() {
        if let crate::Event::Playback(crate::playback::Event::TracksChanged { .. }) = event {
            found_tracks_changed = true;
            break;
        }
    }

    assert!(
        found_tracks_changed,
        "set_queue did not emit Event::TracksChanged"
    );
}

#[test]
fn seek_zero_delta_is_rejected() {
    setup_test_env();
    let result = seek(SignedDuration::Positive(Duration::ZERO));
    assert!(matches!(result, Err(crate::Error::InvalidDuration)));
}

#[test]
fn seek_on_sub_threshold_track_skips_next() {
    setup_test_env();
    let lib = get_library();

    set_queue(Queue::Custom {
        label: String::new(),
        tracks: lib.tracks.clone(),
    })
    .expect("Couldn't set the queue");

    let mut short = Track::unique_tracks(1).into_iter().next().unwrap();
    short.duration = Duration::from_millis(500);

    let mut state = PlayerState {
        tracks: lib.tracks.clone(),
        ..PlayerState::default()
    };
    state.tracks.insert(0, Arc::new(short));
    *PLAYER_STATE.write().unwrap() = Some(state);

    // Pre-fix, `duration - SEEK_ROUND_THRESHOLD` underflowed and panicked while holding the
    // `PLAYER_STATE` write lock, poisoning it for every later backend call.
    seek(SignedDuration::Positive(Duration::from_millis(300)))
        .expect("Seeking on a sub-threshold track must not panic");

    let state_guard = PLAYER_STATE.read().unwrap();
    let state = state_guard.as_ref().unwrap();
    assert_eq!(state.position, 1);
    assert_eq!(state.playback_state, PlaybackState::Playing);
}

#[test]
fn seek_below_round_threshold_seeks_in_place() {
    setup_test_env();
    let lib = get_library();

    let state = PlayerState {
        tracks: lib.tracks.clone(),
        ..PlayerState::default()
    };
    *PLAYER_STATE.write().unwrap() = Some(state);

    seek(SignedDuration::Positive(Duration::from_secs(1)))
        .expect("Seeking within the threshold must succeed");

    let state_guard = PLAYER_STATE.read().unwrap();
    assert_eq!(
        state_guard.as_ref().unwrap().player_position,
        Duration::from_secs(1)
    );
}
