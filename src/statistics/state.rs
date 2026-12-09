use std::{
    collections::HashMap,
    time::{Duration, SystemTime},
};

use log::{debug, warn};
use serde::{Deserialize, Serialize};

use crate::{
    music_lib::{LibraryItem, LibraryState, PlaylistId, TrackId},
    playback::QueueSource,
};

/// The largest gap that still counts as listening when a span is credited.
///
/// The playback loop heartbeats every 30 seconds while playing, so legitimate spans
/// are always short: a gap beyond this means the device slept or playback silently
/// stopped with the clock still ticking, and crediting it could inflate a track with
/// hours of dead air.
const MAX_EVENT_GAP: Duration = Duration::from_secs(120);

/// How many queue-start events stay in the list. Queue starts are rare compared to
/// track plays (tens per day), so this covers months; it also bounds the serialized
/// state the 30 s saver rewrites during playback.
const QUEUE_EVENT_CAP: usize = 2_000;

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

/// One recorded start of a queue: "this library item was played", with
/// its exact start.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct QueueEvent {
    queue: QueueSource,
    at: SystemTime,
}

/// One playlist as recorded in a snapshot: the durable id for identity, the name for
/// display (and rename history across snapshots).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PlaylistRef {
    id: PlaylistId,
    name: String,
}

/// The favorites recorded in a snapshot, split per kind so a count is one `len()`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct FavoritesRef {
    tracks: Vec<TrackId>,
    playlists: Vec<PlaylistRef>,
    albums: Vec<String>,
    artists: Vec<String>,
    genres: Vec<String>,
}

/// A point-in-time copy of the library's shape: every list a frontend might count or
/// chart over time. Counts derive from these lists at query time, and day deltas
/// between sealed snapshot files give per-day counts.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LibrarySnapshot {
    tracks: Vec<TrackId>,
    albums: Vec<String>,
    artists: Vec<String>,
    genres: Vec<String>,
    playlists: Vec<PlaylistRef>,
    favorites: FavoritesRef,
}

impl LibrarySnapshot {
    /// Copies the library's shape out of the live state while its read lock is held:
    /// lists only, never the index maps, so an event costs kilobytes instead of a
    /// full-state clone.
    pub(super) fn capture(live: &LibraryState) -> Self {
        let mut favorites = FavoritesRef::default();
        for item in &live.favorites {
            match item {
                LibraryItem::Track(track) => favorites.tracks.push(track.track_id()),
                LibraryItem::Playlist(playlist) => favorites.playlists.push(PlaylistRef {
                    id: playlist.playlist_id(),
                    name: playlist.name.to_string(),
                }),
                LibraryItem::Album(album) => favorites.albums.push(album.title.to_string()),
                LibraryItem::Artist(artist) => favorites.artists.push(artist.name.to_string()),
                LibraryItem::Genre(genre) => favorites.genres.push(genre.name.to_string()),
            }
        }
        // The favorites set is unordered: sort so identical contents serialize to
        // identical bytes and the saver's unchanged-write gate actually skips.
        favorites.tracks.sort_unstable();
        favorites.playlists.sort_by(|a, b| a.name.cmp(&b.name));
        favorites.albums.sort_unstable();
        favorites.artists.sort_unstable();
        favorites.genres.sort_unstable();

        Self {
            tracks: live.tracks.iter().map(|track| track.track_id()).collect(),
            albums: live
                .albums
                .iter()
                .map(|album| album.title.to_string())
                .collect(),
            artists: live
                .artists
                .iter()
                .map(|artist| artist.name.to_string())
                .collect(),
            genres: live
                .genres
                .iter()
                .map(|genre| genre.name.to_string())
                .collect(),
            playlists: live
                .playlists
                .iter()
                .map(|playlist| PlaylistRef {
                    id: playlist.playlist_id(),
                    name: playlist.name.to_string(),
                })
                .collect(),
            favorites,
        }
    }
}

/// Contains the transient state + the data to be saved on disk.
#[derive(Debug, Clone)]
pub(super) struct State {
    transient: TransientState,
    /// The contents of the music library. Can be `None` if the library isn't initialized yet.
    library_contents: Option<LibrarySnapshot>,
    listening_duration: HashMap<TrackId, ListeningInfo>,
    /// Recorded queue starts, oldest first, capped at [`QUEUE_EVENT_CAP`].
    queue_events: Vec<QueueEvent>,
}

impl State {
    /// Creates a fresh state with no data.
    pub fn empty() -> Self {
        Self {
            transient: TransientState::empty(),
            library_contents: None,
            listening_duration: HashMap::new(),
            queue_events: Vec::new(),
        }
    }

    pub fn from_loaded(stored: StateStored) -> Self {
        Self {
            transient: TransientState::empty(),
            library_contents: stored.library_contents,
            listening_duration: stored.listening_duration,
            queue_events: stored.queue_events,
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

    /// Replaces the stored library snapshot, captured from the live state under a
    /// borrow (lists only, no full-state clone).
    ///
    /// Callers skip this while the library is still loading; the next change retries.
    pub fn set_library_contents(&mut self, live: &LibraryState) {
        self.library_contents = Some(LibrarySnapshot::capture(live));
    }

    /// Records that a queue started: one event per queue start, not per track.
    pub fn queue_started(&mut self, queue: QueueSource, now: SystemTime) {
        self.queue_events.push(QueueEvent { queue, at: now });
        if self.queue_events.len() > QUEUE_EVENT_CAP {
            let excess = self.queue_events.len() - QUEUE_EVENT_CAP;
            self.queue_events.drain(0..excess);
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct StateStored {
    library_contents: Option<LibrarySnapshot>,
    listening_duration: HashMap<TrackId, ListeningInfo>,
    /// Defaults, so files written before queue events existed still load.
    #[serde(default)]
    queue_events: Vec<QueueEvent>,
}

impl From<&State> for StateStored {
    fn from(value: &State) -> Self {
        Self {
            library_contents: value.library_contents.clone(),
            listening_duration: value.listening_duration.clone(),
            queue_events: value.queue_events.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::music_lib::{LibraryState, PlaylistId};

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
    fn queue_starts_are_recorded_with_timestamps_and_roundtrip() {
        let mut state = State::empty();
        state.queue_started(
            QueueSource::Playlist {
                id: PlaylistId(7),
                name: "mix".into(),
            },
            at(12_345),
        );
        state.queue_started(QueueSource::Library, at(12_400));

        assert_eq!(state.queue_events.len(), 2);

        let stored = StateStored::from(&state);
        let bytes = serde_json::to_vec(&stored).expect("serialize");
        let restored: StateStored = serde_json::from_slice(&bytes).expect("deserialize");

        assert_eq!(restored.queue_events.len(), 2);
        assert_eq!(restored.queue_events[0].at, at(12_345));
        assert_eq!(
            restored.queue_events[0].queue,
            QueueSource::Playlist {
                id: PlaylistId(7),
                name: "mix".into()
            },
            "the durable playlist id survives the roundtrip"
        );
    }

    #[test]
    fn queue_events_are_capped_oldest_first() {
        let mut state = State::empty();
        for i in 0..(QUEUE_EVENT_CAP as u64 + 1) {
            state.queue_started(QueueSource::Library, at(i));
        }

        assert_eq!(state.queue_events.len(), QUEUE_EVENT_CAP);
        assert_eq!(
            state.queue_events[0].at,
            at(1),
            "the oldest event is dropped first"
        );
    }

    #[test]
    fn library_snapshot_survives_the_state_roundtrip() {
        let mut state = State::empty();
        let mut lib = LibraryState::new_testing(Vec::new());
        lib.create_playlist("keeper", None)
            .expect("Couldn't create");
        let id = lib
            .find_playlist_by_name("keeper")
            .expect("missing")
            .playlist_id();
        state.set_library_contents(&lib);

        let stored = StateStored::from(&state);
        let bytes = serde_json::to_vec(&stored).expect("serialize");
        let restored: StateStored = serde_json::from_slice(&bytes).expect("deserialize");

        let snapshot = restored.library_contents.expect("snapshot kept");
        assert_eq!(snapshot.playlists.len(), 1);
        assert_eq!(snapshot.playlists[0].name, "keeper");
        assert_eq!(snapshot.playlists[0].id, id, "the durable id rides along");
        assert!(snapshot.tracks.is_empty());
        assert!(snapshot.favorites.tracks.is_empty());
    }
}
