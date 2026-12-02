//! Maps a library item to its cover for [`CoverCache::fetch`](super::CoverCache::fetch).
//!
//! A cached cover comes back immediately as a [`Cover`](super::Cover); otherwise the fetch
//! returns `None` while extraction is queued, and a `CoverExtracted` event tells the frontend
//! to re-request. Derived views (albums, artists, genres) use the most common cover among
//! their extracted members, chosen once on the first eligible fetch and remembered until the
//! cache is purged. A fetch with no extracted member seeds a bounded batch of member-track
//! extractions first.

use std::sync::Arc;

use crate::music_lib::covers::{CoverState, DispatchHandle};
use crate::music_lib::{Album, Artist, Genre, LibraryItem, Playlist, Track, TrackId};

/// The identity of a derived view's memoized cover choice.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum DerivedCoverKey {
    Album(String),
    Artist(String),
    Genre(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum CoverKey {
    Track(TrackId),
    Playlist(String),
}

/// Accessor trait for library items that can display cover images.
///
/// A fetch resolves through the backend's coverage tables. When the cover isn't cached yet,
/// the backend enqueues extraction and this method returns `None`; once it lands, a
/// [`Event::CoverExtracted`](super::Event::CoverExtracted) event lets the frontend re-render.
pub(super) trait CoverAccessor {
    fn fetch_cover(&self, cache: &CoverState, dispatch: DispatchHandle) -> Option<CoverKey>;
}

impl CoverAccessor for Track {
    fn fetch_cover(&self, _cache: &CoverState, _dispatch: DispatchHandle) -> Option<CoverKey> {
        Some(CoverKey::Track(self.track_id()))
    }
}

impl CoverAccessor for Playlist {
    fn fetch_cover(&self, _cache: &CoverState, _dispatch: DispatchHandle) -> Option<CoverKey> {
        Some(CoverKey::Playlist(self.name.clone().into_string()))
    }
}

impl CoverAccessor for Album {
    fn fetch_cover(&self, cache: &CoverState, dispatch: DispatchHandle) -> Option<CoverKey> {
        cache.fetch_derived_cover(
            dispatch,
            DerivedCoverKey::Album(self.title.clone().into_string()),
            &self.tracks,
        )
    }
}

impl CoverAccessor for Artist {
    fn fetch_cover(&self, cache: &CoverState, dispatch: DispatchHandle) -> Option<CoverKey> {
        cache.fetch_derived_cover(
            dispatch,
            DerivedCoverKey::Artist(self.name.clone().into_string()),
            &self.tracks,
        )
    }
}

impl CoverAccessor for Genre {
    fn fetch_cover(&self, cache: &CoverState, dispatch: DispatchHandle) -> Option<CoverKey> {
        cache.fetch_derived_cover(
            dispatch,
            DerivedCoverKey::Genre(self.name.clone().into_string()),
            &self.tracks,
        )
    }
}

impl CoverAccessor for LibraryItem {
    fn fetch_cover(&self, cache: &CoverState, dispatch: DispatchHandle) -> Option<CoverKey> {
        match self {
            LibraryItem::Track(track) => track.fetch_cover(cache, dispatch),
            LibraryItem::Playlist(playlist) => playlist.fetch_cover(cache, dispatch),
            LibraryItem::Album(album) => album.fetch_cover(cache, dispatch),
            LibraryItem::Artist(artist) => artist.fetch_cover(cache, dispatch),
            LibraryItem::Genre(genre) => genre.fetch_cover(cache, dispatch),
        }
    }
}

impl<T: CoverAccessor + ?Sized> CoverAccessor for &T {
    fn fetch_cover(&self, cache: &CoverState, dispatch: DispatchHandle) -> Option<CoverKey> {
        (**self).fetch_cover(cache, dispatch)
    }
}

impl<T: CoverAccessor + ?Sized> CoverAccessor for Arc<T> {
    fn fetch_cover(&self, cache: &CoverState, dispatch: DispatchHandle) -> Option<CoverKey> {
        (**self).fetch_cover(cache, dispatch)
    }
}
