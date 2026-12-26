use std::{sync::Arc, time::Duration};

use crate::{
    music_lib::{Track, TrackId},
    playback::{
        Error, LoopState, PlaybackState, Player, Queue, QueueEntry, QueueSourceKey, ShuffleState,
        SignedDuration, seek_target, state::PlayerState,
    },
    tests::{setup_test_env, test_player, test_tracks},
};

// Higher values will reduce the chance of false positives but will increase the runtime of some
// tests.
const TEST_ITER_COUNT: u32 = 100;

/// The ids of the given tracks, in order - what the queue stores.
fn ids_of(tracks: &[Arc<Track>]) -> Vec<TrackId> {
    tracks.iter().map(|t| t.track_id()).collect()
}

fn custom_source() -> QueueSourceKey {
    QueueSourceKey::Custom {
        label: String::new(),
    }
}

fn custom_queue(tracks: Vec<Arc<Track>>) -> Queue {
    Queue::Custom {
        key: custom_source(),
        tracks,
    }
}

/// A fresh state carrying the given tracks as identities with provenance. Struct-update
/// syntax (`..Default::default()`) can't be built from here because `PlayerState` has a
/// private mpris field.
fn state_with(tracks: Vec<Arc<Track>>) -> PlayerState {
    let mut state = PlayerState::mock();
    state.entries = QueueEntry::batch(&custom_source(), &ids_of(&tracks));
    state.shuffled_track_indices = (0..state.entries.len()).collect();
    state
}

#[test]
fn removing_current_track_while_paused_stays_paused() {
    // Regression: removing the current track force-marked the state `Playing` without a
    // `player.play()` - silent sink, desynced state/MPRIS.
    let _guard = setup_test_env();
    let player = test_player();

    player
        .set_queue(custom_queue(test_tracks()))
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

    assert_eq!(state.entries.len(), 3);
    assert_eq!(state.position, 2);
    assert_eq!(state.current_id(), Some(tracks[4].track_id()));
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
    let id = state.entries[state.position].id;
    for _ in 0..state.entries.len() {
        assert_eq!(state.next_track().unwrap(), id);
    }
    for _ in 0..state.entries.len() {
        assert_eq!(state.previous_track().unwrap(), id);
    }

    state.position = 1;
    assert!(!state.set_shuffle_state(ShuffleState::On));
    for _ in 0..state.entries.len() {
        assert_eq!(state.next_track().unwrap(), id);
    }
    for _ in 0..state.entries.len() {
        assert_eq!(state.previous_track().unwrap(), id);
    }
}

#[test]
fn playlist_loop() {
    let mut state = state_with(Track::unique_tracks(4).into_iter().map(Arc::new).collect());
    state.loop_state = LoopState::Playlist;
    for _ in 0..state.entries.len() + 2 {
        state.next_track().unwrap();
    }
    assert_eq!(state.entries[2].id, state.current_id().unwrap());
    for _ in 0..state.entries.len() + 2 {
        state.previous_track().unwrap();
    }
    assert_eq!(state.entries[0].id, state.current_id().unwrap());
}

#[test]
fn shuffle_works() {
    let tracks: Vec<_> = Track::unique_tracks(10).into_iter().map(Arc::new).collect();
    let ids = ids_of(&tracks);
    let mut state = state_with(tracks);
    assert!(!state.set_shuffle_state(ShuffleState::On));
    for _ in 0..TEST_ITER_COUNT {
        state.shuffle();
        let queued = state.entries.iter().map(|e| e.id).collect::<Vec<_>>();
        assert_eq!(queued, ids, "shuffling permutes play order, not the queue");
        let track_indices: Vec<_> = (0..ids.len()).collect();
        if track_indices != state.shuffled_track_indices {
            return;
        }
    }
    panic!("Shuffle doesn't seem to be working!");
}

#[test]
fn shuffle_track_stays_the_same() {
    let mut state = state_with(Track::unique_tracks(10).into_iter().map(Arc::new).collect());
    state.position = rand::random_range(0..state.entries.len());
    assert!(!state.set_shuffle_state(ShuffleState::On));
    let loops = [LoopState::Off, LoopState::Track, LoopState::Playlist];
    for loop_state in loops {
        state.set_loop_state(loop_state);
        println!("For loop state: {loop_state:?}");
        for i in 0..TEST_ITER_COUNT {
            let pre_track = if loop_state == LoopState::Track {
                state.current_id()
            } else {
                None
            };
            if rand::random_range(0..5) == 1 {
                if state.shuffle_state.enabled() {
                    println!("Disabling shuffle!");
                    let id = state.entries[state.shuffled_track_indices[state.position]].id;
                    assert!(!state.set_shuffle_state(ShuffleState::Off));
                    assert_eq!(state.current_id(), Some(id));
                } else {
                    println!("Enabling shuffle!");
                    let id = state.entries[state.position].id;
                    assert!(!state.set_shuffle_state(ShuffleState::On));
                    assert_eq!(state.current_id(), Some(id));
                }
            }
            println!(
                "i: {i}, position: {}, shuffle: {:?}, entries: {}, shuffled: {}",
                state.position,
                state.shuffle_state,
                state.entries.len(),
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
                assert_eq!(track, pre_track);
            }
        }
    }
}

#[test]
fn test_set_queue() {
    let _guard = setup_test_env();
    let player = test_player();
    let tracks = test_tracks();
    let ids = ids_of(&tracks);

    player
        .set_queue(custom_queue(tracks))
        .expect("Couldn't set the track queue");
    player.pump();

    let state = player.player_state_ref();
    // The sink is deliberately untouched: loading it belongs to the playback loop, which
    // test builds compile out.
    assert_eq!(state.playback_state, PlaybackState::Stopped);
    assert_eq!(state.player_position, Duration::ZERO);
    assert_eq!(state.position, 0);
    let queued = state.entries.iter().map(|e| e.id).collect::<Vec<_>>();
    assert_eq!(
        queued, ids,
        "the queue stores the ids it was given, in order"
    );
    // Each entry records the index it held in the source.
    assert!(
        state
            .entries
            .iter()
            .enumerate()
            .all(|(i, entry)| entry.source_index == i && entry.source == custom_source()),
        "provenance rides every entry"
    );
    assert_eq!(state.queue_source, custom_source());
}

#[test]
fn current_entry_from_filters_by_source_key() {
    let _guard = setup_test_env();
    let player = test_player();

    assert_eq!(
        player.current_entry_from(&custom_source()),
        None,
        "no current track yields None"
    );

    player
        .set_queue(custom_queue(test_tracks()))
        .expect("Couldn't set the queue");
    player.pump();

    assert_eq!(
        player.current_entry_from(&custom_source()),
        player.current_entry(),
        "the entry's own source key passes the filter"
    );
    assert_eq!(
        player.current_entry_from(&QueueSourceKey::Library),
        None,
        "a different key is filtered out"
    );
}

#[test]
fn queue_commands_reject_unknown_ids() {
    // Commands look ids up: one the library doesn't have fails the whole command.
    let _guard = setup_test_env();
    let player = test_player();

    let unknown_track = Arc::new(Track::unique_tracks(1).remove(0));
    let unknown = unknown_track.track_id();
    let err = player
        .set_queue(custom_queue(vec![unknown_track.clone()]))
        .expect_err("an id outside the library must be rejected");
    assert!(matches!(err, Error::UnknownTrack(id) if id == unknown));

    let err = player
        .append_to_queue(custom_queue(vec![unknown_track]))
        .expect_err("append must reject ids outside the library too");
    assert!(matches!(err, Error::UnknownTrack(id) if id == unknown));

    // Nothing leaked into the queue.
    player.pump();
    assert!(player.queue_empty());
}

// TEST: Playing a queue with no specified index
#[test]
fn test_play_new_queue() {
    const TEST_ITER_COUNT: usize = 100;

    let tracks: Vec<_> = Track::unique_tracks(10).into_iter().map(Arc::new).collect();
    let ids = ids_of(&tracks);
    let mut state = PlayerState::mock();

    for _ in 0..TEST_ITER_COUNT {
        assert!(!state.set_shuffle_state(ShuffleState::Off));
        let index = rand::random_range(0..ids.len());
        let expected = ids.get(index).copied();
        state.play_new_queue(custom_source(), ids.clone(), Some(index));
        assert_eq!(state.current_id(), expected);
        assert_eq!(state.position, index);

        assert!(!state.set_shuffle_state(ShuffleState::On));
        let index = rand::random_range(0..ids.len());
        let expected = ids.get(index).copied();
        state.play_new_queue(custom_source(), ids.clone(), Some(index));
        assert_eq!(state.current_id(), expected);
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
fn seek_on_unresolvable_current_skips_next() {
    // The current entry's id is no longer in the library, so there is no duration to
    // seek within - the seek skips to the next track, like the past-end path. (The old
    // sub-second underflow regression now has direct coverage in
    // `seek_target_skips_past_end_without_underflowing`.)
    let _guard = setup_test_env();
    let player = test_player();
    let tracks = test_tracks();

    player
        .set_queue(custom_queue(tracks.clone()))
        .expect("Couldn't set the queue");
    player.pump();

    // A track the library has never heard of, queued ahead of the real ones.
    let unknown = Track::unique_tracks(1).remove(0);
    let mut state = state_with(tracks);
    state.entries.insert(
        0,
        QueueEntry {
            id: unknown.track_id(),
            source: custom_source(),
            source_index: 0,
        },
    );
    *player.state.write().unwrap() = state;

    player
        .seek(SignedDuration::Positive(Duration::from_secs(1)))
        .expect("Seeking past an unresolvable track must not panic");
    player.pump();

    let state = player.player_state_ref();
    assert_eq!(state.position, 1, "the seek skipped the unresolvable entry");
    assert_eq!(state.playback_state, PlaybackState::Playing);
}

#[test]
fn seek_target_skips_past_end_without_underflowing() {
    // Regression: `duration - SEEK_ROUND_THRESHOLD` underflowed and panicked while
    // holding the state write lock, poisoning it for every later backend call. The
    // arithmetic now lives in `seek_target`, saturating over sub-threshold durations.
    let track = Duration::from_secs(100);
    let threshold = Player::SEEK_ROUND_THRESHOLD;

    // Forward seek landing exactly on the last in-place instant stays; one tick past skips.
    let last_in_place = track - threshold;
    assert_eq!(
        seek_target(
            Duration::ZERO,
            track,
            SignedDuration::Positive(last_in_place)
        ),
        Some(last_in_place)
    );
    assert_eq!(
        seek_target(
            Duration::ZERO,
            track,
            SignedDuration::Positive(last_in_place + Duration::from_millis(1))
        ),
        None
    );

    // Regression: a track shorter than the threshold used to underflow here.
    assert_eq!(
        seek_target(
            Duration::ZERO,
            Duration::from_millis(500),
            SignedDuration::Positive(Duration::from_secs(1))
        ),
        None
    );

    // Rewinds below the round threshold snap home instead of landing near zero.
    assert_eq!(
        seek_target(
            Duration::from_millis(500),
            track,
            SignedDuration::Negative(Duration::from_secs(1))
        ),
        Some(Duration::ZERO)
    );
    assert_eq!(
        seek_target(
            Duration::from_secs(60),
            track,
            SignedDuration::Negative(Duration::from_secs(10))
        ),
        Some(Duration::from_secs(50))
    );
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
        .set_queue(custom_queue(tracks.clone()))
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

#[test]
fn resuming_a_stopped_queue_with_a_gone_entry_starts_on_the_stopped_track() {
    // Regression: the stopped branch of `toggle_playing` passed the play position to
    // `play(Some(..))`, a view-index API. The gone entry drops its row from the view,
    // so the resume started one entry past the stopped track.
    let _guard = setup_test_env();
    let player = test_player();

    let tracks = test_tracks();
    let stopped = tracks[1].track_id();
    let mut state = PlayerState::mock();
    state.entries = vec![
        QueueEntry {
            id: tracks[0].track_id(),
            source: custom_source(),
            source_index: 0,
        },
        QueueEntry {
            id: TrackId(u64::MAX),
            source: custom_source(),
            source_index: 1,
        },
        QueueEntry {
            id: stopped,
            source: custom_source(),
            source_index: 2,
        },
        QueueEntry {
            id: tracks[2].track_id(),
            source: custom_source(),
            source_index: 3,
        },
    ];
    state.shuffled_track_indices = (0..state.entries.len()).collect();
    state.position = 2;
    state.set_playback_state(PlaybackState::Stopped);
    *player.state.write().unwrap() = state;

    player.toggle_playing().expect("the resume must succeed");
    player.pump();

    assert_eq!(
        player.player_state_ref().current_id(),
        Some(stopped),
        "resume must start on the stopped track, not the entry after it"
    );
    assert_eq!(
        player.player_state_ref().playback_state,
        PlaybackState::Playing
    );
}

#[test]
fn every_load_swaps_in_a_fresh_player() {
    // Regression: sharing one queue across loads desynced the sink from the state with
    // no recovery short of restart. The fix is one player per load, so a skip must hand
    // the loop a new one.
    let _guard = setup_test_env();
    let player = test_player();

    player
        .set_queue(custom_queue(test_tracks()))
        .expect("Couldn't set the queue");
    player.pump();
    let before = player.player_handle();

    player.skip_next().expect("Couldn't skip to the next track");
    player.pump();
    let after = player.player_handle();

    assert!(
        !Arc::ptr_eq(&before, &after),
        "a load must install a fresh rodio player, not reuse the previous queue"
    );
}
