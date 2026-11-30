//! Out-of-band pipeline between the backend and the frontend event channel.
//!
//! Producers enqueue at constant cost through [`emit`]; a dedicated worker owns the real
//! frontend channel and forwards with two guarantees over a raw channel:
//!
//! - **Keep-latest-per-kind** within one drain pass: high-frequency and snapshot kinds collapse to
//!   their newest occurrence, so a slow consumer sees the freshest state instead of a stale backlog.
//! - **Ordering**: a merged event keeps the slot of its first occurrence, so different kinds
//!   never jump past each other.
//!
//! Structural kinds (queue source, shuffle/loop changes, progress, failures, actions like
//! `Raise`/`Quit`) never merge - every occurrence is forwarded.
//!
//! Background: the raw channel handed out by `init` is unbounded, so `send` itself cannot drop
//! events on full buffers - but a high-volume burst would still degrade a slow consumer, and
//! frontends forwarding into their own bounded channels have been observed to lose events.
//! Merging caps the forwarded volume at the drain rate. MPRIS property updates bypass this
//! pipeline by design (in-process calls); this only shapes what the frontend sees.
//!
//! Emission-order note: coalescing preserves the relative order of different kinds, so
//! order-sensitive transitions keep their sequence as long as producers emit in the documented
//! order.

use std::{
    sync::{
        Arc, LazyLock, RwLock,
        mpsc::{self, Receiver},
    },
    thread,
};

use log::error;

use crate::{
    music_lib::{self, MusicLibrary, covers},
    playback::{self, state::Event as PlaybackEvent},
};

#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    Raise,
    Quit,
    SetFullscreen(bool),
    Playback(playback::Event),
    LoadProgressChanged(music_lib::Progress),
    LibraryLoadFailed(String),
    LibraryChanged(Box<MusicLibrary>),
    Covers(covers::Event),
}

pub(crate) struct EventPipeline {
    dispatch: mpsc::Sender<Event>,
}

impl EventPipeline {
    pub fn new(handle_event: impl Fn(Event) + Send + 'static) -> Self {
        Self {
            dispatch: run_dispatch(Box::new(handle_event)),
        }
    }
}

pub(super) static EVENT_SENDER: LazyLock<Arc<RwLock<Option<mpsc::Sender<Event>>>>> =
    LazyLock::new(|| Arc::new(RwLock::new(None)));

fn tmp_send_event(event: Event) {
    let _ = EVENT_SENDER.read().unwrap().clone().unwrap().send(event);
}

fn dispatch_loop(receiver: Receiver<Event>, handle_event: impl Fn(Event) + Send + 'static) {
    loop {
        // Block for the first event of the batch, then drain everything queued right now:
        // the batch is the coalescing window.
        let Ok(first) = receiver.recv() else {
            return;
        };
        let mut batch = vec![first];
        while let Ok(event) = receiver.try_recv() {
            batch.push(event);
        }

        for event in coalesce(batch) {
            handle_event(event)
        }
    }
}

fn run_dispatch(handle_event: impl Fn(Event) + Send + 'static) -> mpsc::Sender<Event> {
    let (sender, receiver) = mpsc::channel::<Event>();

    let _ = thread::Builder::new()
        .name("event_pipeline".to_string())
        .spawn(move || dispatch_loop(receiver, handle_event));

    sender
}

#[cfg(not(test))]
fn tmp_handle_event(event: Event) {
    let _ = EVENT_SENDER
        .read()
        .unwrap()
        .clone()
        .unwrap()
        .clone()
        .send(event);
}

/// Internal queue feeding the pipeline worker.
#[cfg(not(test))]
static EVENT_QUEUE: LazyLock<mpsc::Sender<Event>> =
    LazyLock::new(|| run_dispatch(Box::new(tmp_handle_event)));

/// Enqueues an event for the frontend; never blocks and never drops on a busy consumer.
///
/// The event reaches the frontend after the pipeline worker's next drain pass.
pub fn emit(event: Event) {
    #[cfg(not(test))]
    if let Err(e) = EVENT_QUEUE.send(event) {
        error!("Could not enqueue the event: {e}");
    }

    // The pipeline worker is a long-lived global; tests bypass it and send directly so receivers
    // keep today's deterministic delivery.
    #[cfg(test)]
    if let Some(sender) = EVENT_SENDER.read().unwrap().as_ref() {
        if let Err(e) = sender.send(event) {
            error!("Could not send the event: {e}");
        }
    } else {
        use log::warn;

        warn!(
            "The event sender is not initialized - this is expected during testing, in production this would be a serious bug though"
        )
    }
}

/// Collapses a drained batch: the last occurrence of a mergeable kind wins, keeping the slot of
/// its first occurrence, so different kinds never jump past each other. Non-mergeable events
/// always pass through.
fn coalesce(batch: Vec<Event>) -> Vec<Event> {
    let mut slots: Vec<Event> = Vec::with_capacity(batch.len());
    'event: for event in batch {
        if mergeable(&event) {
            for slot in slots.iter_mut().rev() {
                if same_kind(slot, &event) {
                    *slot = event;
                    continue 'event;
                }
            }
        }
        slots.push(event);
    }
    slots
}

/// Which event kinds may collapse to their newest occurrence within one drain pass.
fn mergeable(event: &Event) -> bool {
    matches!(
        event,
        Event::Playback(
            PlaybackEvent::PositionChanged(_)
                | PlaybackEvent::PlayerPositionChanged(_)
                | PlaybackEvent::PlayerVolumeChanged(_)
                | PlaybackEvent::PlaybackStateChanged(_)
                | PlaybackEvent::TracksChanged { .. }
                | PlaybackEvent::ShuffledTrackIndicesChanged(_)
        ) | Event::LibraryChanged(_)
    )
}

/// Whether two mergeable events are of the same kind (and thus coalesce into one).
fn same_kind(a: &Event, b: &Event) -> bool {
    matches!(
        (a, b),
        (
            Event::Playback(PlaybackEvent::PositionChanged(_)),
            Event::Playback(PlaybackEvent::PositionChanged(_))
        ) | (
            Event::Playback(PlaybackEvent::PlayerPositionChanged(_)),
            Event::Playback(PlaybackEvent::PlayerPositionChanged(_))
        ) | (
            Event::Playback(PlaybackEvent::PlayerVolumeChanged(_)),
            Event::Playback(PlaybackEvent::PlayerVolumeChanged(_))
        ) | (
            Event::Playback(PlaybackEvent::PlaybackStateChanged(_)),
            Event::Playback(PlaybackEvent::PlaybackStateChanged(_))
        ) | (
            Event::Playback(PlaybackEvent::TracksChanged { .. }),
            Event::Playback(PlaybackEvent::TracksChanged { .. })
        ) | (
            Event::Playback(PlaybackEvent::ShuffledTrackIndicesChanged(_)),
            Event::Playback(PlaybackEvent::ShuffledTrackIndicesChanged(_))
        ) | (Event::LibraryChanged(_), Event::LibraryChanged(_))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        music_lib::{MusicLibrary, covers},
        playback::{PlayerState, QueueSource},
    };
    use std::time::Duration;

    fn empty_library() -> Box<MusicLibrary> {
        Box::new(MusicLibrary::new_testing(vec![]))
    }

    #[test]
    fn high_frequency_kinds_collapse_to_the_latest() {
        let batch = vec![
            Event::Playback(PlaybackEvent::PositionChanged(10)),
            Event::LibraryChanged(empty_library()),
            Event::Playback(PlaybackEvent::PositionChanged(20)),
            Event::LibraryChanged(empty_library()),
            Event::Playback(PlaybackEvent::PositionChanged(30)),
        ];

        assert_eq!(
            coalesce(batch),
            vec![
                Event::Playback(PlaybackEvent::PositionChanged(30)),
                Event::LibraryChanged(empty_library()),
            ]
        );
    }

    #[test]
    fn structural_kinds_never_merge_and_order_is_kept() {
        let batch = vec![
            Event::Playback(PlaybackEvent::PositionChanged(1)),
            Event::Playback(PlaybackEvent::QueueSourceChanged(QueueSource::Library)),
            Event::Playback(PlaybackEvent::PositionChanged(2)),
            Event::Playback(PlaybackEvent::PlaybackStateChanged(
                crate::playback::PlaybackState::Paused,
            )),
        ];

        // The two `PositionChanged` collapse in their first slot; the structural kinds pass
        // through in order.
        assert_eq!(
            coalesce(batch),
            vec![
                Event::Playback(PlaybackEvent::PositionChanged(2)),
                Event::Playback(PlaybackEvent::QueueSourceChanged(QueueSource::Library,)),
                Event::Playback(PlaybackEvent::PlaybackStateChanged(
                    crate::playback::PlaybackState::Paused,
                )),
            ]
        );
    }

    #[test]
    fn equal_but_distinct_kinds_do_not_cross_merge() {
        let batch = vec![
            Event::Playback(PlaybackEvent::PlayerPositionChanged(Duration::ZERO)),
            Event::Playback(PlaybackEvent::PositionChanged(0)),
        ];

        // `Position` and `PlayerPosition` look related but are distinct kinds.
        assert_eq!(coalesce(batch).len(), 2);
    }

    /// One sample per `Event`/`playback::Event` variant. Adding a variant without extending this
    /// list is still safe: unclassified kinds default to structural passthrough in `mergeable`,
    /// so they can only be coalesced away if someone consciously extends the policy.
    fn sample_events() -> Vec<Event> {
        vec![
            Event::Raise,
            Event::Quit,
            Event::SetFullscreen(true),
            Event::Playback(PlaybackEvent::Initialized(PlayerState::default())),
            Event::Playback(PlaybackEvent::PositionChanged(3)),
            Event::Playback(PlaybackEvent::PlayerPositionChanged(Duration::from_secs(1))),
            Event::Playback(PlaybackEvent::PlayerVolumeChanged(
                crate::playback::PlayerVolume::new(0.0),
            )),
            Event::Playback(PlaybackEvent::PlaybackStateChanged(
                crate::playback::PlaybackState::Playing,
            )),
            Event::Playback(PlaybackEvent::TracksChanged {
                position: 0,
                tracks: vec![],
                shuffled_indices: vec![],
            }),
            Event::Playback(PlaybackEvent::ShuffledTrackIndicesChanged(vec![0, 2, 1])),
            Event::Playback(PlaybackEvent::QueueSourceChanged(QueueSource::Library)),
            Event::Playback(PlaybackEvent::ShuffleStateChanged(
                crate::playback::ShuffleState::On,
            )),
            Event::Playback(PlaybackEvent::LoopStateChanged(
                crate::playback::LoopState::Track,
            )),
            Event::LoadProgressChanged(crate::music_lib::Progress::RestoringState),
            Event::LibraryLoadFailed("test".to_string()),
            Event::LibraryChanged(empty_library()),
        ]
    }

    #[test]
    fn every_event_kind_survives_a_singleton_batch() {
        // No data loss part 1: a lone occurrence of any kind is forwarded unchanged.
        for event in sample_events() {
            assert_eq!(
                coalesce(vec![event.clone()]),
                vec![event.clone()],
                "a lone {} must never be dropped",
                event_dbg_name(&event)
            );
        }
    }

    #[test]
    fn merging_only_drops_same_kind_superseded_occurrences() {
        // No data loss part 2: the mergeable-kinds count never goes below one, structural kinds
        // are forwarded once per occurrence, and everything that survives is of the original
        // kind.
        for event in sample_events() {
            let duplicates = vec![event.clone(), event.clone(), event.clone()];
            let out = coalesce(duplicates);
            let expected = if mergeable(&event) { 1 } else { 3 };
            assert_eq!(
                out.len(),
                expected,
                "kind of {} merged wrong",
                event_dbg_name(&event)
            );
            for forwarded in out {
                assert_eq!(forwarded, event, "surviving event changed kind/content");
            }
        }
    }

    #[test]
    fn structural_occurrences_are_preserved_verbatim_in_order() {
        // No data loss part 3: in a mixed burst, mergeable kinds collapse to their latest, but
        // every structural occurrence is still there, in order.
        let raises = Event::Raise;
        let batch = vec![
            Event::Playback(PlaybackEvent::PositionChanged(1)),
            raises.clone(),
            Event::Playback(PlaybackEvent::PositionChanged(2)),
            raises.clone(),
            Event::Playback(PlaybackEvent::PositionChanged(3)),
            raises,
        ];

        let out = coalesce(batch);
        assert_eq!(
            out,
            vec![
                Event::Playback(PlaybackEvent::PositionChanged(3)),
                Event::Raise,
                Event::Raise,
                Event::Raise,
            ]
        );
    }

    /// Debug name without printing potentially huge payloads (e.g. a `LibraryChanged` snapshot).
    fn event_dbg_name(event: &Event) -> &'static str {
        match event {
            Event::Raise => "Raise",
            Event::Quit => "Quit",
            Event::SetFullscreen(_) => "SetFullscreen",
            Event::Playback(PlaybackEvent::Initialized(_)) => "Initialized",
            Event::Playback(PlaybackEvent::PositionChanged(_)) => "PositionChanged",
            Event::Playback(PlaybackEvent::PlayerPositionChanged(_)) => "PlayerPositionChanged",
            Event::Playback(PlaybackEvent::PlayerVolumeChanged(_)) => "PlayerVolumeChanged",
            Event::Playback(PlaybackEvent::PlaybackStateChanged(_)) => "PlaybackStateChanged",
            Event::Playback(PlaybackEvent::TracksChanged { .. }) => "TracksChanged",
            Event::Playback(PlaybackEvent::ShuffledTrackIndicesChanged(_)) => {
                "ShuffledTrackIndicesChanged"
            }
            Event::Playback(PlaybackEvent::QueueSourceChanged(_)) => "QueueSourceChanged",
            Event::Playback(PlaybackEvent::ShuffleStateChanged(_)) => "ShuffleStateChanged",
            Event::Playback(PlaybackEvent::LoopStateChanged(_)) => "LoopStateChanged",
            Event::LoadProgressChanged(_) => "LoadProgressChanged",
            Event::LibraryLoadFailed(_) => "LibraryLoadFailed",
            Event::LibraryChanged(_) => "LibraryChanged",
            Event::Covers(covers::Event::CoverExtracted) => "CoverExtracted",
            Event::Covers(covers::Event::CoverCachePurged) => "CoverCachePurged",
        }
    }
}
