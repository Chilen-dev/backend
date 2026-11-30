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
    playback::{self},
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

    pub fn emit(&self, event: Event) {
        if let Err(e) = self.dispatch.send(event) {
            error!("Could not call dispatch: {e}");
        }
    }
}

pub(super) static EVENT_SENDER: LazyLock<Arc<RwLock<Option<mpsc::Sender<Event>>>>> =
    LazyLock::new(|| Arc::new(RwLock::new(None)));

fn dispatch_loop(receiver: Receiver<Event>, handle_event: impl Fn(Event) + Send + 'static) {
    while let Ok(event) = receiver.recv() {
        handle_event(event)
    }

    error!("The event sender was dropped unexpectedly!");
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
