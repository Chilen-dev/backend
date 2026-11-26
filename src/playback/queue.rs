use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::music_lib::{Album, Artist, Genre, Playlist, Track};

#[derive(Debug, Clone, PartialEq)]
pub enum Queue {
    Playlist(Arc<Playlist>),
    Album(Arc<Album>),
    Artist(Arc<Artist>),
    Genre(Arc<Genre>),
    AllTracks(Vec<Arc<Track>>),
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
            Self::AllTracks(_) => QueueSource::AllTracks,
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
            Self::AllTracks(tracks) => tracks,
            Self::Custom { label: _, tracks } => tracks,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub enum QueueSource {
    #[default]
    None,
    AllTracks,
    Custom {
        label: String,
    },
    Playlist {
        name: String,
    },
    Album {
        title: String,
    },
    Artist {
        name: String,
    },
    Genre {
        name: String,
    },
}

impl QueueSource {
    pub fn identity(&self) -> Option<&str> {
        match self {
            Self::None => None,
            Self::AllTracks => Some("All tracks"),
            Self::Custom { label } => Some(label),
            Self::Playlist { name } => Some(name),
            Self::Album { title } => Some(title),
            Self::Artist { name } => Some(name),
            Self::Genre { name } => Some(name),
        }
    }
}
