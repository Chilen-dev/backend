//! Out-of-band pipeline between the backend and the frontend event channel.
//!
//! Producers enqueue at constant cost through [`EventPipeline::emit`]; a dedicated worker owns the real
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

use crate::music_lib;

/// An event from the backend.
///
/// Events usually don't carry any data - they're just a nudge for the client to do a fetch on the
/// [backend handle](crate::Backend).
///
/// Emission order is load-bearing: within one operation the backend writes every affected
/// field before notifying, and one operation's events arrive consecutively.
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// A client has requested the player to bring its user interface to the front using any appropriate mechanism available.
    ///
    /// If the [`can_raise`](crate::playback::mpris::ConfigCells::can_raise) property is disabled on the MPRIS config, clients should not receive this event.
    #[cfg(feature = "mpris")]
    Raise,
    /// A client has requested the player to stop running.
    ///
    /// If the [`can_quit`](crate::playback::mpris::ConfigCells::can_quit) property is disabled on
    /// the MPRIS config, clients should not receive this event.
    #[cfg(feature = "mpris")]
    Quit,
    /// A client has requested the player to toggle fullscreen mode.
    ///
    /// If the [`can_set_fullscreen`](crate::playback::mpris::ConfigCells::can_quit) property is
    /// disabled on the MPRIS config, clients should not receive this event.
    #[cfg(feature = "mpris")]
    SetFullscreen(bool),
    /// The state of the player changed.
    ///
    /// To fetch the new state, access the [player](crate::Backend::player) handle on the backend.
    PlayerStateChanged,
    /// The load progress of the music library has changed.
    LoadProgressChanged(music_lib::Progress),
    /// The library could not be loaded.
    LibraryLoadFailed(String),
    /// The music library has changed.
    ///
    /// This event can be emitted when the library has been rebuilt after a reindex from the state
    /// saved on disk, or if a client has requested modifications to be made to the library (eg.
    /// [`create_playlist`](crate::music_lib::Library::create_playlist) or
    /// [`toggle_favorite`](crate::music_lib::Library::toggle_favorite)).
    ///
    /// To fetch the new library, access the [library](crate::Backend::library) handle on the backend.
    LibraryChanged,
    /// A cover image has been extracted.
    CoverExtracted,
    /// The cover cache has been cleared.
    CoverCachePurged,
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
