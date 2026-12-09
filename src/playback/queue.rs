use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::music_lib::{Album, Artist, Genre, Playlist, PlaylistId, Track};

#[derive(Debug, Clone, PartialEq)]
pub enum Queue {
    Playlist(Arc<Playlist>),
    Album(Arc<Album>),
    Artist(Arc<Artist>),
    Genre(Arc<Genre>),
    Library(Vec<Arc<Track>>),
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

impl Queue {
    pub fn source(&self) -> QueueSource {
        match self {
            Self::Playlist(playlist) => QueueSource::Playlist {
                id: playlist.playlist_id(),
                name: playlist.name.clone().into_string(),
            },
            Self::Album(album) => QueueSource::Album {
                title: album.title.clone().into_string(),
            },
            Self::Artist(artist) => QueueSource::Artist {
                name: artist.name.clone().into_string(),
            },
            Self::Genre(genre) => QueueSource::Genre {
                name: genre.name.clone().into_string(),
            },
            Self::Library(_) => QueueSource::Library,
            Self::Custom { label, tracks: _ } => QueueSource::Custom {
                label: label.clone(),
            },
        }
    }

    pub fn tracks(self) -> Vec<Arc<Track>> {
        match self {
            Self::Playlist(playlist) => playlist.tracks.to_vec(),
            Self::Album(album) => album.tracks.to_vec(),
            Self::Artist(artist) => artist.tracks.to_vec(),
            Self::Genre(genre) => genre.tracks.to_vec(),
            Self::Library(tracks) => tracks,
            Self::Custom { label: _, tracks } => tracks,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_playlist_sources_parse_without_an_id() {
        // player-state files written before queue sources carried an id.
        let legacy = br#"{"Playlist":{"name":"old"}}"#;
        let source: QueueSource = serde_json::from_slice(legacy).expect("legacy parses");

        assert_eq!(
            source,
            QueueSource::Playlist {
                id: PlaylistId::default(),
                name: "old".into()
            }
        );
    }
}

/// Describes the source of a queue.
///
/// This can be used by the frontend to display additional info about the queue.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub enum QueueSource {
    /// Undetermined queue source.
    #[default]
    None,
    /// All tracks in the library were played.
    Library,
    /// A custom queue with a label thad describes it.
    Custom { label: String },
    /// A specific playlist was played.
    Playlist {
        /// The playlist's durable id, so rename-sensitive records (statistics' queue-set
        /// events) survive renames. `None`-defaulted on the wire: files written before
        /// this field existed parse, and the backend re-resolves the id by name at
        /// restore time.
        #[serde(default)]
        id: PlaylistId,
        name: String,
    },
    /// A specific album was played.
    Album { title: String },
    /// The tracks of a specific artists were played.
    Artist { name: String },
    /// The tracks of a specific genre were played.
    Genre { name: String },
}

impl QueueSource {
    pub fn identity(&self) -> Option<&str> {
        match self {
            Self::None => None,
            Self::Library => Some("Full library"),
            Self::Custom { label } => Some(label),
            Self::Playlist { name, .. } => Some(name),
            Self::Album { title } => Some(title),
            Self::Artist { name } => Some(name),
            Self::Genre { name } => Some(name),
        }
    }
}
