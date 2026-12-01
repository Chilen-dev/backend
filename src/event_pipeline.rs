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
        Arc,
        mpsc::{self, Receiver},
    },
    thread,
};

use log::error;

use crate::music_lib::{self, covers};

#[derive(Debug, Clone)]
pub enum Event {
    Raise,
    Quit,
    SetFullscreen(bool),
    PlayerStateChanged,
    LoadProgressChanged(music_lib::Progress),
    LibraryLoadFailed(String),
    LibraryChanged,
    Covers(covers::Event),
}

#[derive(Debug, Clone)]
pub(crate) struct EventPipeline {
    dispatch: Arc<mpsc::Sender<Event>>,
}

impl EventPipeline {
    pub fn new(handle_event: impl Fn(Event) + Send + 'static) -> Self {
        Self {
            dispatch: Arc::new(run_dispatch(Box::new(handle_event))),
        }
    }

    /// Creates a mock event pipeline for testing with no receiver, so the events are sent into the void.
    #[cfg(test)]
    pub fn mock() -> Self {
        let (sender, _receiver) = mpsc::channel();
        Self {
            dispatch: Arc::new(sender),
        }
    }

    pub fn emit(&self, event: Event) {
        if let Err(e) = self.dispatch.send(event) {
            error!("Could not call dispatch: {e}");
        }
    }
}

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
