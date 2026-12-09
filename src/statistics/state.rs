use std::{
    collections::HashMap,
    time::{Duration, SystemTime},
};

use log::{debug, warn};
use serde::{Deserialize, Serialize};

use crate::{music_lib::TrackId, playback::QueueSource};

/// The largest gap that still counts as listening when a span is credited.
///
/// The playback loop heartbeats every 30 seconds while playing, so legitimate spans
/// are always short: a gap beyond this means the device slept or playback silently
/// stopped with the clock still ticking, and crediting it could inflate a track with
/// hours of dead air.
const MAX_EVENT_GAP: Duration = Duration::from_secs(120);

/// Used to track the current state of the player. Not saved on disk.
#[derive(Debug, Clone)]
struct TransientState {
    /// The currently playing track with its queue source, if any.
    currently_playing: Option<(TrackId, QueueSource)>,
    /// When the open listening span of the current track started.
    span_start: Option<SystemTime>,
}

impl TransientState {
    fn empty() -> Self {
        Self {
            currently_playing: None,
            span_start: None,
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

    /// Credits the open listening span up to `now` against the track that owns it.
    ///
    /// Spans close on every event, so time always goes to the track that was actually
    /// playing, never to the track that follows it.
    fn credit_span(&mut self, now: SystemTime) {
        let Some(start) = self.transient.span_start else {
            return;
        };
        let Some(track) = self
            .transient
            .currently_playing
            .as_ref()
            .map(|(track, _)| *track)
        else {
            return;
        };
        let delta = match now.duration_since(start) {
            Ok(delta) => delta,
            Err(e) => {
                warn!("Ignoring a backwards listening span: {e}");
                return;
            }
        };
        if delta > MAX_EVENT_GAP {
            debug!(
                "Ignoring a {} second gap in the listening span as not-listening time",
                delta.as_secs()
            );
            return;
        }
        match self.listening_duration.get_mut(&track) {
            Some(entry) => {
                entry.last_played = now;
                if let Some(total) = entry.total_duration.checked_add(delta) {
                    entry.total_duration = total;
                } else {
                    warn!("Overflow while incrementing duration");
                }
            }
            None => {
                self.listening_duration.insert(
                    track,
                    ListeningInfo {
                        total_duration: delta,
                        last_played: now,
                    },
                );
            }
        }
    }

    pub fn played(&mut self, track: TrackId, queue: QueueSource, now: SystemTime) {
        self.credit_span(now);
        self.transient.currently_playing = Some((track, queue));
        self.transient.span_start = Some(now);
    }

    pub fn paused(&mut self, now: SystemTime) {
        self.credit_span(now);
        self.transient.currently_playing = None;
        self.transient.span_start = None;
    }

    /// Refreshes the open span while playback continues, so sleep or a silent stop
    /// cannot grow one span into hours of dead air.
    pub fn heartbeat(&mut self, now: SystemTime) {
        if self.transient.currently_playing.is_some() {
            self.credit_span(now);
            self.transient.span_start = Some(now);
        }
    }

    /// Replaces the stored library snapshot with the current contents.
    ///
    /// Callers skip this while the library is still loading; the next change retries.
    pub fn set_library_contents(&mut self, tracks: Vec<TrackId>) {
        self.library_contents = Some(LibraryContents { tracks });
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct StateStored {
    library_contents: Option<LibraryContents>,
    listening_duration: HashMap<TrackId, ListeningInfo>,
}

impl From<&State> for StateStored {
    fn from(value: &State) -> Self {
        Self {
            library_contents: value.library_contents.clone(),
            listening_duration: value.listening_duration.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(secs: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
    }

    fn total(state: &State, track: TrackId) -> Duration {
        state
            .listening_duration
            .get(&track)
            .map(|info| info.total_duration)
            .unwrap_or_default()
    }

    #[test]
    fn sleep_gaps_are_not_credited() {
        let mut state = State::empty();
        let track = TrackId(1);

        state.played(track, QueueSource::None, at(0));
        state.heartbeat(at(30));
        state.heartbeat(at(60));
        // The device slept for eight hours and playback paused on wakeup.
        state.paused(at(60 + 8 * 3600));

        assert_eq!(total(&state, track), Duration::from_secs(60));
    }

    #[test]
    fn paused_time_is_not_credited_on_resume() {
        let mut state = State::empty();
        let track = TrackId(1);

        state.played(track, QueueSource::None, at(0));
        state.paused(at(100));
        state.played(track, QueueSource::None, at(1_000));

        assert_eq!(total(&state, track), Duration::from_secs(100));
    }

    #[test]
    fn library_contents_snapshot_roundtrips() {
        let mut state = State::empty();
        assert!(state.library_contents.is_none());

        state.set_library_contents(vec![TrackId(3), TrackId(4)]);

        let stored = StateStored::from(&state);
        assert_eq!(
            stored.library_contents.map(|contents| contents.tracks),
            Some(vec![TrackId(3), TrackId(4)])
        );
    }
}
