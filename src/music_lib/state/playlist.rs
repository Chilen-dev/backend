use std::{hash::Hash, sync::Arc, time::Duration};

use log::warn;
use serde::{Deserialize, Serialize};

use crate::music_lib::{
    Error,
    state::{LibraryState, Track, TrackId},
};

/// Unique ID for identifying the playlist in the library.
///
/// **Durable**: minted randomly once and persisted with the playlist, so it stays the
/// same across sessions, reindexes, and renames.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PlaylistId(pub(crate) u64);

impl PlaylistId {
    /// Mints a fresh random id.
    ///
    /// Random rather than name-derived: a rename frees a name while the old playlist
    /// keeps its id, so a derived mint would collide the new playlist with the renamed
    /// one. The value is persisted at the first save, so the randomness only has to
    /// hold until then: nothing can reference an id that was never saved.
    pub(crate) fn mint() -> Self {
        Self(rand::random())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Playlist {
    pub name: Box<str>,
    pub tracks: Box<[Arc<Track>]>,
    pub duration: Duration,
    pub(crate) id: PlaylistId,
    pub(crate) unmatched: Box<[TrackId]>,
}

impl Playlist {
    pub(super) fn load(lib: &mut LibraryState, loaded: PlaylistStored) -> Self {
        let result = lib.find_tracks_by_ids(&loaded.track_ids);
        if !result.unmatched.is_empty() {
            warn!(
                "{} missing tracks in playlist {}",
                result.unmatched.len(),
                loaded.name
            );
        }
        let duration = result.matched.iter().map(|t| t.duration).sum();

        let id = loaded.id.unwrap_or_else(PlaylistId::mint);
        Self {
            name: loaded.name.into(),
            tracks: result.matched.into(),
            duration,
            unmatched: result.unmatched.into(),
            id,
        }
    }

    /// Unique ID for identifying the playlist in the library; durable, minted once and
    /// persisted with the playlist (see [`PlaylistId`]).
    pub fn playlist_id(&self) -> PlaylistId {
        self.id
    }

    /// Track ids stored in this playlist that no longer resolve in the current library.
    ///
    /// They persist across saves and are retried on every load, remapping back into
    /// [`Playlist::tracks`] automatically once their sources return; until then they are
    /// kept as a group after the resolved tracks.
    pub fn unavailable_tracks(&self) -> &[TrackId] {
        &self.unmatched
    }

    /// Recomputes the summed duration after the track list changes.
    pub(crate) fn recompute_duration(&mut self) {
        self.duration = self.tracks.iter().map(|t| t.duration).sum();
    }

    pub(crate) fn remove_tracks(&mut self, mut ids: Vec<usize>) -> Result<(), Error> {
        ids.sort_unstable();
        ids.dedup();

        if let Some(index) = ids.iter().find(|&i| *i >= self.tracks.len()) {
            return Err(Error::IndexOutOutBounds {
                index: *index,
                len: self.tracks.len(),
            });
        }

        let mut ids = ids.into_iter().peekable();
        let mut tracks = std::mem::take(&mut self.tracks).into_vec();
        let mut index = 0;

        tracks.retain(|_| {
            let remove = ids.peek() == Some(&index);
            if remove {
                ids.next();
            }
            index += 1;
            !remove
        });

        self.tracks = tracks.into_boxed_slice();
        self.recompute_duration();

        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct PlaylistStored {
    name: String,
    track_ids: Vec<TrackId>,
    /// The durable id. `None` only in files written before ids were persisted: such
    /// playlists get a fresh random mint at load and the id is written back on the
    /// next save.
    #[serde(default)]
    id: Option<PlaylistId>,
}

impl From<Playlist> for PlaylistStored {
    fn from(value: Playlist) -> Self {
        let mut track_ids: Vec<_> = value.tracks.iter().map(|t| t.track_id()).collect();
        track_ids.extend(value.unmatched);
        Self {
            name: value.name.to_string(),
            track_ids,
            id: Some(value.id),
        }
    }
}
