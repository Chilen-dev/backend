use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::music_lib::{Album, Artist, Genre, Playlist, PlaylistId, Track, TrackId};

/// A queue to play.
///
/// Queue commands take `impl Into<Queue>`, so a playlist, album, artist, or genre can
/// be passed directly; a bare track list becomes an unlabeled custom queue.
#[derive(Debug, Clone, PartialEq)]
pub enum Queue {
    Playlist(Arc<Playlist>),
    Album(Arc<Album>),
    Artist(Arc<Artist>),
    Genre(Arc<Genre>),
    /// The whole library, in the order given.
    Library(Vec<Arc<Track>>),
    /// A custom queue with a label for display.
    Custom {
        label: String,
        tracks: Vec<Arc<Track>>,
    },
}

impl From<Arc<Playlist>> for Queue {
    fn from(value: Arc<Playlist>) -> Self {
        Self::Playlist(value)
    }
}

impl From<Arc<Album>> for Queue {
    fn from(value: Arc<Album>) -> Self {
        Self::Album(value)
    }
}

impl From<Arc<Artist>> for Queue {
    fn from(value: Arc<Artist>) -> Self {
        Self::Artist(value)
    }
}

impl From<Arc<Genre>> for Queue {
    fn from(value: Arc<Genre>) -> Self {
        Self::Genre(value)
    }
}

impl From<Vec<Arc<Track>>> for Queue {
    fn from(value: Vec<Arc<Track>>) -> Self {
        Self::Custom {
            label: String::new(),
            tracks: value,
        }
    }
}

impl Queue {
    /// The provenance and track ids a queue command records: one id per track, in order.
    pub(crate) fn into_parts(self) -> (QueueSourceKey, Vec<TrackId>) {
        fn ids(tracks: &[Arc<Track>]) -> Vec<TrackId> {
            tracks.iter().map(|track| track.track_id()).collect()
        }

        match self {
            Self::Playlist(playlist) => (
                QueueSourceKey::Playlist(playlist.playlist_id()),
                ids(&playlist.tracks),
            ),
            Self::Album(album) => (
                QueueSourceKey::Album {
                    title: album.title.to_string(),
                },
                ids(&album.tracks),
            ),
            Self::Artist(artist) => (
                QueueSourceKey::Artist {
                    name: artist.name.to_string(),
                },
                ids(&artist.tracks),
            ),
            Self::Genre(genre) => (
                QueueSourceKey::Genre {
                    name: genre.name.to_string(),
                },
                ids(&genre.tracks),
            ),
            Self::Library(tracks) => (QueueSourceKey::Library, ids(&tracks)),
            Self::Custom { label, tracks } => (QueueSourceKey::Custom { label }, ids(&tracks)),
        }
    }
}

/// Where a queue or one of its entries came from: display context like "playing from playlist X".
///
/// Playlists are keyed by their durable [`PlaylistId`]; albums, artists, and genres are name-keyed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueueSourceKey {
    /// Undetermined queue source.
    #[default]
    None,
    /// All tracks in the library were played.
    Library,
    /// A custom queue with a label that describes it.
    Custom { label: String },
    /// A specific playlist was played, keyed by its durable ID.
    Playlist(PlaylistId),
    /// A specific album was played.
    Album { title: String },
    /// The tracks of a specific artist were played.
    Artist { name: String },
    /// The tracks of a specific genre were played.
    Genre { name: String },
}

/// One queue entry: a track's identity plus where it came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueEntry {
    /// The track's identity.
    pub id: TrackId,
    /// Where this entry came from; may differ per entry when a queue was appended to from a second source.
    pub source: QueueSourceKey,
    /// The index the track held in `source` when it was queued.
    pub source_index: usize,
}

impl QueueEntry {
    /// Entries for ids queued from one source: entry `i` records `ids[i]` at index `i`.
    pub(crate) fn batch(source: &QueueSourceKey, ids: &[TrackId]) -> Vec<Self> {
        ids.iter()
            .enumerate()
            .map(|(i, &id)| Self {
                id,
                source: source.clone(),
                source_index: i,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn playlist_source_keys_roundtrip_with_their_id() {
        let source = QueueSourceKey::Playlist(PlaylistId(1_234));

        let bytes = serde_json::to_vec(&source).expect("serialize");
        let parsed: QueueSourceKey = serde_json::from_slice(&bytes).expect("deserialize");

        assert_eq!(parsed, source, "the durable id rides the player-state wire");
    }

    #[test]
    fn entries_roundtrip_with_their_provenance() {
        let entry = QueueEntry {
            id: TrackId(7),
            source: QueueSourceKey::Album {
                title: "Discovery".into(),
            },
            source_index: 3,
        };

        let bytes = serde_json::to_vec(&entry).expect("serialize");
        let parsed: QueueEntry = serde_json::from_slice(&bytes).expect("deserialize");

        assert_eq!(parsed, entry, "identity and provenance survive the wire");
    }
}
