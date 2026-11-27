use std::{hash::Hash, sync::Arc, time::Duration};

use log::warn;
use serde::{Deserialize, Serialize};

#[cfg(not(test))]
use crate::music_lib::indexer;
use crate::{
    Error,
    music_lib::{
        indexer::covers::Cover,
        state::{MusicLibrary, Track, TrackId},
    },
};

/// Unique ID for identifying the playlist in the library.
///
/// This ID is **valid within the current session only**. It's not dependent on the content of the
/// playlist or its name, and once a playlist with a specific ID has been created, no new playlist
/// in the same session can reclaim it.
///
/// It's most useful for tracking playlist renames, as the ID remains the same after a playlist
/// rename. Names should otherwise be treated as the only stable identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PlaylistId(pub(crate) u64);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Playlist {
    pub name: Box<str>,
    pub tracks: Box<[Arc<Track>]>,
    pub duration: Duration,
    pub cover: Cover,
    /// Unique ID for identifying the playlist in the library, **valid within the current session
    /// only**.
    pub id: PlaylistId,
    pub(crate) unmatched: Box<[TrackId]>,
}

impl Playlist {
    pub(super) fn load(
        lib: &mut MusicLibrary,
        loaded: PlaylistStored,
        #[cfg(not(test))] config: indexer::Config,
        #[cfg(not(test))] cache_mode: indexer::CacheMode,
    ) -> Self {
        let result = lib.find_tracks_by_ids(&loaded.track_ids);
        if !result.unmatched.is_empty() {
            warn!(
                "{} missing tracks in playlist {}",
                result.unmatched.len(),
                loaded.name
            );
        }
        let duration = result.matched.iter().map(|t| t.duration).sum();

        let cover = {
            #[cfg(not(test))]
            {
                use crate::music_lib::indexer::covers::get_playlist_cover;

                get_playlist_cover(&loaded.name, config, cache_mode, &result.matched)
                    .unwrap_or(Cover::none())
            }
            #[cfg(test)]
            Cover::none()
        };

        Self {
            name: loaded.name.into(),
            tracks: result.matched.into(),
            duration,
            unmatched: result.unmatched.into(),
            id: lib.get_playlist_id(),
            cover,
        }
    }

    pub(crate) fn remove_tracks(&mut self, mut ids: Vec<usize>) -> Result<(), Error> {
        ids.sort_unstable();

        if ids.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Error::DuplicateItems);
        }
        if ids.iter().any(|&i| i >= self.tracks.len()) {
            return Err(Error::IndexOutOfBounds);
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

        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct PlaylistStored {
    name: String,
    track_ids: Vec<TrackId>,
}

impl From<Playlist> for PlaylistStored {
    fn from(value: Playlist) -> Self {
        let mut track_ids: Vec<_> = value.tracks.iter().map(|t| t.track_id()).collect();
        track_ids.extend(value.unmatched);
        Self {
            name: value.name.to_string(),
            track_ids,
        }
    }
}
