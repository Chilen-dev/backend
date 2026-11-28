//! [`CoverAccessor`] - the consumer-facing seam for cover lookup and lazy extraction.
//!
//! A fetch returns a [`CoverHandle`] immediately when the cover is already cached; otherwise it
//! enqueues extraction and returns `None`, and a `CoverExtracted` event lets the frontend
//! re-request and re-render later. Derived views (albums, artists, genres) don't own covers -
//! their cover is the most common cover among their members' extracted covers, chosen once on
//! the first eligible fetch and memoized in [`DERIVED_COVER_CHOICES`]. A fetch that finds no
//! extracted member seeds a bounded batch of member-track extractions first.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, RwLock};

use super::{CoverHandle, FetchSource, Task, track_cover_handle};
use crate::music_lib::covers::playlist::select_distinct_candidates;
use crate::music_lib::covers::{CoverId, lookup_track_cover, schedule_task};
use crate::music_lib::{Album, Artist, Genre, LibraryItem, Playlist, Track};

/// Accessor trait for library items that can display cover images.
///
/// A fetch resolves through the backend's coverage tables. When the cover isn't cached yet,
/// the backend enqueues extraction and this method returns `None`; once it lands, a
/// [`Event::CoverExtracted`](super::Event::CoverExtracted) event lets the frontend re-render.
pub trait CoverAccessor {
    fn fetch_cover(&self) -> Option<CoverHandle>;
}

impl CoverAccessor for Track {
    fn fetch_cover(&self) -> Option<CoverHandle> {
        super::fetch_cover(FetchSource::Track(self.track_id()))
    }
}

impl CoverAccessor for Playlist {
    fn fetch_cover(&self) -> Option<CoverHandle> {
        super::fetch_cover(FetchSource::Playlist(self.name.to_string()))
    }
}

impl CoverAccessor for Album {
    fn fetch_cover(&self) -> Option<CoverHandle> {
        fetch_derived_cover(DerivedCoverKey::Album(self.title.to_string()), &self.tracks)
    }
}

impl CoverAccessor for Artist {
    fn fetch_cover(&self) -> Option<CoverHandle> {
        fetch_derived_cover(DerivedCoverKey::Artist(self.name.to_string()), &self.tracks)
    }
}

impl CoverAccessor for Genre {
    fn fetch_cover(&self) -> Option<CoverHandle> {
        fetch_derived_cover(DerivedCoverKey::Genre(self.name.to_string()), &self.tracks)
    }
}

impl CoverAccessor for LibraryItem {
    fn fetch_cover(&self) -> Option<CoverHandle> {
        match self {
            LibraryItem::Track(track) => track.fetch_cover(),
            LibraryItem::Playlist(playlist) => playlist.fetch_cover(),
            LibraryItem::Album(album) => album.fetch_cover(),
            LibraryItem::Artist(artist) => artist.fetch_cover(),
            LibraryItem::Genre(genre) => genre.fetch_cover(),
        }
    }
}

/// Memoizes the chosen cover for derived views (albums, artists, genres): the most common cover
/// among the members' extracted covers, computed once on first eligible fetch and then served
/// from this table. Keyed by the view's identity (title/name) since those merge by title/name.
static DERIVED_COVER_CHOICES: LazyLock<RwLock<HashMap<DerivedCoverKey, CoverId>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// The identity of a derived view's memoized cover choice.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum DerivedCoverKey {
    Album(String),
    Artist(String),
    Genre(String),
}

/// How many unextracted member tracks one derived fetch seeds for extraction. Small on
/// purpose: every landing member cover emits a `CoverExtracted` burst that re-runs pending
/// fetches and seeds the next batch, and the dispatcher's dedupe collapses overlaps. Must stay
/// bounded until the pending-extraction queue cap limits total queue growth.
const DERIVED_SEED_BATCH: usize = 4;

/// Resolves the memoized (or, on first eligible fetch, freshly computed) cover for a derived
/// view: the most common cover among the members' extracted ones. Member tracks sharing the
/// same image count separately, matching the old `commonest_cover` behavior; ties resolve to
/// the lowest cover id so the choice is deterministic across runs. While no member cover has
/// been extracted yet, each fetch seeds a bounded batch of member-track extraction tasks, and
/// a later `CoverExtracted` burst re-runs the fetch.
fn fetch_derived_cover(key: DerivedCoverKey, member_tracks: &[Arc<Track>]) -> Option<CoverHandle> {
    if let Some(cover_id) = DERIVED_COVER_CHOICES.read().unwrap().get(&key) {
        return Some(track_cover_handle(*cover_id));
    }

    let mut counts: HashMap<CoverId, usize> = HashMap::with_capacity(member_tracks.len());
    let mut unextracted: Vec<&Arc<Track>> = Vec::new();
    for track in member_tracks {
        match lookup_track_cover(&track.track_id()) {
            Some(cover_id) => *counts.entry(cover_id).or_default() += 1,
            None => unextracted.push(track),
        }
    }

    let Some((cover_id, _)) = counts
        .into_iter()
        .max_by_key(|(cover_id, count)| (*count, Reverse(*cover_id)))
    else {
        for track in select_distinct_candidates(&unextracted, DERIVED_SEED_BATCH) {
            schedule_task(Task::Track(track.clone()));
        }
        return None;
    };

    DERIVED_COVER_CHOICES.write().unwrap().insert(key, cover_id);
    Some(track_cover_handle(cover_id))
}

/// Clears the memoized choices for derived views; called by [`super::purge_cache`].
pub(crate) fn clear_derived_cover_choices() {
    *DERIVED_COVER_CHOICES.write().unwrap() = HashMap::new();
}
