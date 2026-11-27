use std::{
    fs::File,
    hash::{Hash, Hasher},
    io::BufReader,
    ops::Deref,
    path::PathBuf,
    time::Duration,
};

use lofty::{
    file::{AudioFile, TaggedFile, TaggedFileExt},
    tag::{Accessor, ItemValue, items::Timestamp},
};
pub use lrc_rs::Error as LyricsError;
pub use lrc_rs::{LRCTool, LineTag, LyricsAccess, SyncedLyrics};
use rodio::Decoder;
use serde::{Deserialize, Serialize};
use siphasher::sip::SipHasher13;

#[cfg(not(test))]
use crate::music_lib::indexer::CacheMode;
use crate::music_lib::{self, indexer::covers::Cover};

/// Lyrics data, can be either synced or unsynced.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Lyrics {
    /// Synced lyrics parsed from the LRC format.
    Synced(Box<SyncedLyrics>),
    /// Unsynced lyrics as a string.
    Unsynced { reason: LyricsError, lyrics: String },
}

impl Lyrics {
    /// Hashes the lyrics content + whether it's synced or unsynced.
    ///
    /// This is different from the [`Hash`] implmentation for [`Lyrics`] so that equal [`Lyrics`]
    /// values always produce equal hashes.
    pub(crate) fn hash_content<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Synced(synced) => {
                0u8.hash(state);
                synced.hash(state);
            }
            Self::Unsynced { lyrics, .. } => {
                1u8.hash(state);
                lyrics.hash(state);
            }
        }
    }
}

// impl Hash for Lyrics {
//     /// Excludes the parse `reason`: it is a parse artifact, not a file property, and hashing it
//     /// would re-identify tracks when the parser or the lyrics cache warms up (T1.7).
//     fn hash<H: Hasher>(&self, state: &mut H) {
//         match self {
//             Self::Synced(synced) => {
//                 0u8.hash(state);
//                 synced.hash(state);
//             }
//             Self::Unsynced { lyrics, .. } => {
//                 1u8.hash(state);
//                 lyrics.hash(state);
//             }
//         }
//     }
// }

/// The identity of a track.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TrackId(pub(crate) u64);

/// Hashes [`Track`]-identity inputs with explicit keys, stable across toolchain releases.
fn track_hasher() -> SipHasher13 {
    SipHasher13::new_with_keys(0x0b2e_b8c3_46fd_3946, 0x9b3f_9dc0_9c30_5517)
}

#[cfg_attr(test, derive(Default))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Track {
    /// Path to the audio file.
    pub path: PathBuf,
    /// Cover art for the track.
    pub cover: Cover,
    pub duration: Duration,
    pub title: Option<Box<str>>,
    pub artists: Option<Box<[Box<str>]>>,
    pub genres: Option<Box<[Box<str>]>>,
    /// Name of the album the track belongs to.
    pub album: Option<Box<str>>,
    pub lyrics: Option<Lyrics>,
    pub comment: Option<Box<str>>,
    /// Index of the track in the album.
    pub track: Option<u32>,
    /// Total number of tracks in the album.
    pub track_total: Option<u32>,
    pub disc: Option<u32>,
    pub disc_total: Option<u32>,
    pub date: Option<Timestamp>,
}

#[cfg(not(test))]
use std::{collections::HashSet, sync::RwLock};
impl Track {
    pub(crate) fn new(
        path: PathBuf,
        tagged_file: &TaggedFile,
        config: &music_lib::Config,
        #[cfg(not(test))] cache_mode: CacheMode,
        #[cfg(not(test))] covers_lookup_set: &RwLock<HashSet<PathBuf>>,
    ) -> Result<Self, String> {
        let tag = match tagged_file.primary_tag() {
            Some(tag) => tag,
            None => {
                return Err(String::from("The provided tagged file had no tags"));
            }
        };

        let lyrics = match tag.get(lofty::tag::ItemKey::Lyrics) {
            Some(tag_item) => match tag_item.value() {
                ItemValue::Text(lyrics) => Some(lyrics),
                _ => None,
            },
            None => None,
        };

        let lyrics = if let Some(lyrics) = lyrics {
            match SyncedLyrics::parse(lyrics) {
                Ok(synced_lyrics) => Some(Lyrics::Synced(Box::new(synced_lyrics))),
                Err(e) => {
                    let lyrics = if let Ok(sanitized) = lrc_rs::strip_tags(lyrics) {
                        Lyrics::Unsynced {
                            reason: e,
                            lyrics: sanitized.to_string(),
                        }
                    } else {
                        Lyrics::Unsynced {
                            reason: e,
                            lyrics: lyrics.to_string(),
                        }
                    };
                    Some(lyrics)
                }
            }
        } else {
            None
        };

        let artists = {
            let artists: Vec<_> = tag.get_strings(lofty::tag::ItemKey::TrackArtists).collect();
            if artists.len() <= 1 {
                tag.artist().map(|a| {
                    a.split(|c| {
                        config
                            .value_separators
                            .artist
                            .iter()
                            .any(|s| s.chars().any(|sc| sc == c))
                    })
                    .map(|s| s.trim().to_string().into_boxed_str())
                    .filter(|s| !s.is_empty())
                    .collect()
                })
            } else {
                Some(
                    artists
                        .into_iter()
                        .map(|s| s.trim().to_string().into_boxed_str())
                        .collect(),
                )
            }
        };

        let genres: Option<Vec<_>> = tag.genre().map(|genre| {
            genre
                .split(|c| {
                    config
                        .value_separators
                        .genre
                        .iter()
                        .any(|s| s.chars().any(|sc| sc == c))
                })
                .map(|s| s.trim().to_string().into_boxed_str())
                .filter(|s| !s.is_empty())
                .collect()
        });

        let cover = {
            #[cfg(not(test))]
            {
                use log::warn;

                use crate::music_lib::indexer::covers::get_track_cover;

                match get_track_cover(tag, config.indexer, cache_mode, covers_lookup_set) {
                    Ok(cover) => cover,
                    Err(e) => {
                        warn!("Could not get the cover image: {e}");
                        Cover::none()
                    }
                }
            }
            #[cfg(test)]
            Cover::none()
        };

        let track = Track {
            path,
            cover,
            duration: tagged_file.properties().duration(),
            artists,
            title: tag.title().map(|title| title.into()),
            album: tag.album().map(|album| album.into()),
            genres: genres.map(|g| g.into_boxed_slice()),
            lyrics,
            comment: tag.comment().map(|comment| comment.into()),
            track: tag.track(),
            track_total: tag.track_total(),
            disc: tag.disk(),
            disc_total: tag.disk_total(),
            date: tag.date(),
        };

        Ok(track)
    }

    pub fn track_id(&self) -> TrackId {
        let mut hasher = track_hasher();
        self.duration.hash(&mut hasher);
        self.title.hash(&mut hasher);
        self.artists.hash(&mut hasher);
        self.genres.hash(&mut hasher);
        self.album.hash(&mut hasher);
        if let Some(l) = self.lyrics.as_ref() {
            l.hash_content(&mut hasher)
        }
        self.comment.hash(&mut hasher);
        self.track.hash(&mut hasher);
        self.track_total.hash(&mut hasher);
        self.disc.hash(&mut hasher);
        self.disc_total.hash(&mut hasher);
        self.date.hash(&mut hasher);
        TrackId(hasher.finish())
    }

    pub fn get_track_ids<I, T>(tracks: I) -> Vec<TrackId>
    where
        I: IntoIterator<Item = T>,
        T: Deref<Target = Track>,
    {
        tracks
            .into_iter()
            .map(|track| track.deref().track_id())
            .collect()
    }

    // TODO: Am I doing this right???
    #[cfg(feature = "mpris")]
    pub fn dbus_track_id(&self, position: usize) -> mpris_server::TrackId {
        use std::hash::DefaultHasher;

        let mut hasher = DefaultHasher::new();
        self.track_id().hash(&mut hasher);
        position.hash(&mut hasher);
        let hash = hasher.finish();
        mpris_server::TrackId::try_from(format!("/org/mpris/MediaPlayer2/TrackList/queue/{hash}"))
            .unwrap()
    }

    pub fn open_file(&self) -> std::io::Result<File> {
        match File::open(&self.path) {
            Ok(file) => Ok(file),
            Err(e) => Err(e),
        }
    }

    pub fn open_source(&self) -> Result<Decoder<BufReader<File>>, String> {
        let file = match self.open_file() {
            Ok(file) => file,
            Err(e) => return Err(e.to_string()),
        };
        match Decoder::try_from(file) {
            Ok(source) => Ok(source),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Returns a [Vec] of unique [Track] structs for testing.
    #[cfg(test)]
    pub fn unique_tracks(size: usize) -> Vec<Track> {
        let mut tracks = Vec::new();
        for i in 0..size {
            let track = Track {
                duration: Duration::from_secs(i.try_into().unwrap()),
                path: format!("/test/path/{i}").into(),
                ..Default::default()
            };
            tracks.push(track);
        }
        tracks
    }
}
