use std::{
    collections::HashMap,
    time::{Duration, SystemTime},
};

use log::warn;
use serde::{Deserialize, Serialize};

use crate::{music_lib::TrackId, playback::QueueSource};

/// Used to track the current state of the player. Not saved on disk.
#[derive(Debug, Clone)]
struct TransientState {
    // FIX: This may incorretly attribute pauses where the device is sleeping, for example.
    last_event: Option<SystemTime>,
    /// The currently playing track with its queue source, if any.
    currently_playing: Option<(TrackId, QueueSource)>,
}

impl TransientState {
    fn empty() -> Self {
        Self {
            currently_playing: None,
            last_event: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
struct ListeningInfo {
    total_duration: Duration,
    last_played: SystemTime,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LibraryContents {
    tracks: Vec<TrackId>,
}

/// Contains the transient state + the data to be saved on disk.
#[derive(Debug, Clone)]
pub(super) struct State {
    transient: TransientState,
    /// The contents of the music library. Can be `None` if the library isn't initialized yet.
    library_contents: Option<LibraryContents>,
    listening_duration: HashMap<TrackId, ListeningInfo>,
}

impl State {
    /// Creates a fresh state with no data.
    pub fn empty() -> Self {
        Self {
            transient: TransientState::empty(),
            library_contents: None,
            listening_duration: HashMap::new(),
        }
    }

    pub fn from_loaded(stored: StateStored) -> Self {
        Self {
            transient: TransientState::empty(),
            library_contents: stored.library_contents,
            listening_duration: stored.listening_duration,
        }
    }

    pub fn played(&mut self, track: TrackId, queue: QueueSource, now: SystemTime) {
        let delta = self
            .transient
            .last_event
            .and_then(|t| now.duration_since(t).ok())
            .unwrap_or_default();
        if let Some(entry) = self.listening_duration.get_mut(&track) {
            entry.last_played = now;
            if let Some(dur) = entry.total_duration.checked_add(delta) {
                entry.total_duration = dur;
            } else {
                warn!("Overflow while incrementing duration");
            }
        } else {
            self.listening_duration.insert(
                track,
                ListeningInfo {
                    total_duration: delta,
                    last_played: now,
                },
            );
        }

        self.transient.currently_playing = Some((track, queue));
        self.transient.last_event = Some(now);

        todo!()
    }

    pub fn paused(&mut self, now: SystemTime) {
        if let Some(current) = &mut self.transient.currently_playing {
            let delta = self
                .transient
                .last_event
                .and_then(|t| now.duration_since(t).ok())
                .unwrap_or_default();
            if let Some(entry) = self.listening_duration.get_mut(&current.0) {
                entry.last_played = now;
                if let Some(dur) = entry.total_duration.checked_add(delta) {
                    entry.total_duration = dur;
                } else {
                    warn!("Overflow while incrementing duration");
                }
            } else {
                self.listening_duration.insert(
                    current.0,
                    ListeningInfo {
                        total_duration: delta,
                        last_played: now,
                    },
                );
            }
        }

        self.transient.currently_playing = None;
        self.transient.last_event = Some(now);

        todo!()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct StateStored {
    library_contents: Option<LibraryContents>,
    listening_duration: HashMap<TrackId, ListeningInfo>,
}

impl From<State> for StateStored {
    fn from(value: State) -> Self {
        Self {
            library_contents: value.library_contents,
            listening_duration: value.listening_duration,
        }
    }
}
