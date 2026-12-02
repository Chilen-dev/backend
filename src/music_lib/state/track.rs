use std::{
    fs::File,
    hash::{Hash, Hasher},
    io::BufReader,
    ops::Deref,
    path::PathBuf,
    sync::Arc,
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
use xxhash_rust::xxh3::Xxh3;

use crate::music_lib;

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

/// Splits a tag value on each configured separator, matched as an exact substring.
///
/// Separators are tokens, not character sets: `" ft. "` splits on that sequence only, and
/// each resulting piece is trimmed. Empty separators are ignored.
fn split_tag_value(value: impl AsRef<str>, separators: &[String]) -> Box<[Box<str>]> {
    let value = value.as_ref();
    let mut pieces = vec![value.to_string()];
    for separator in separators {
        if separator.is_empty() {
            continue;
        }
        let mut split = Vec::with_capacity(pieces.len());
        for piece in pieces {
            let mut rest = piece.as_str();
            while let Some(at) = rest.find(separator.as_str()) {
                split.push(rest[..at].to_string());
                rest = &rest[at + separator.len()..];
            }
            split.push(rest.to_string());
        }
        pieces = split;
    }

    pieces
        .into_iter()
        .map(|piece| piece.trim().to_string().into_boxed_str())
        .filter(|piece| !piece.is_empty())
        .collect()
}

/// The identity of a track.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TrackId(pub(crate) u64);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Track {
    /// Path to the audio file.
    pub path: PathBuf,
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
    /// The track's stable identity, computed once when the track is built.
    track_id: TrackId,
}

#[cfg(test)]
impl Default for Track {
    fn default() -> Self {
        Self {
            path: PathBuf::new(),
            duration: Duration::ZERO,
            artists: None,
            title: None,
            album: None,
            genres: None,
            lyrics: None,
            comment: None,
            track: None,
            track_total: None,
            disc: None,
            disc_total: None,
            date: None,
            track_id: TrackId(0),
        }
    }
}

impl Track {
    /// Hashes [`Track`]-identity inputs. Changing this invalidates every persisted track reference.
    fn hasher() -> Xxh3 {
        Xxh3::with_seed(0)
    }

    pub(crate) fn new(
        path: PathBuf,
        tagged_file: &TaggedFile,
        config: Arc<music_lib::ConfigCells>,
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
            let track_artists: Vec<_> =
                tag.get_strings(lofty::tag::ItemKey::TrackArtists).collect();
            if track_artists.len() <= 1 {
                tag.artist()
                    .map(|a| split_tag_value(a, &config.value_separators().artist))
                    .or_else(|| {
                        // A sole TrackArtists value must survive when the artist tag is absent.
                        (!track_artists.is_empty()).then(|| {
                            let trimmed: Vec<_> = track_artists
                                .iter()
                                .map(|s| s.trim().to_string().into_boxed_str())
                                .collect();
                            trimmed.into_boxed_slice()
                        })
                    })
            } else {
                let trimmed: Vec<_> = track_artists
                    .into_iter()
                    .map(|s| s.trim().to_string().into_boxed_str())
                    .collect();
                Some(trimmed.into_boxed_slice())
            }
        };

        let genres = tag
            .genre()
            .map(|genre| split_tag_value(genre, &config.value_separators().genre));

        let mut track = Track {
            path,
            duration: tagged_file.properties().duration(),
            artists,
            title: tag.title().map(|title| title.into()),
            album: tag.album().map(|album| album.into()),
            genres,
            lyrics,
            comment: tag.comment().map(|comment| comment.into()),
            track: tag.track(),
            track_total: tag.track_total(),
            disc: tag.disk(),
            disc_total: tag.disk_total(),
            date: tag.date(),
            track_id: TrackId(0),
        };
        track.track_id = track.compute_id();

        Ok(track)
    }

    /// The track's stable identity, computed once when the track is built.
    pub fn track_id(&self) -> TrackId {
        self.track_id
    }

    /// Hashes the identity inputs into a [`TrackId`].
    ///
    /// Changing this invalidates every persisted track reference.
    fn compute_id(&self) -> TrackId {
        let mut hasher = Track::hasher();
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

    #[cfg(feature = "mpris")]
    pub fn dbus_track_id(&self, position: usize) -> mpris_server::TrackId {
        use xxhash_rust::xxh3::Xxh3;

        let mut hasher = Xxh3::new();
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
            let mut track = Track {
                duration: Duration::from_secs(i.try_into().unwrap()),
                path: format!("/test/path/{i}").into(),
                ..Default::default()
            };
            track.track_id = track.compute_id();
            tracks.push(track);
        }
        tracks
    }
}

#[cfg(test)]
mod tests {
    use super::split_tag_value;

    fn boxed(items: &[&str]) -> Box<[Box<str>]> {
        items
            .iter()
            .map(|s| (*s).to_string().into_boxed_str())
            .collect()
    }

    fn separators(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn separators_split_on_exact_tokens() {
        // A multi-character separator is one token, not a set of characters.
        assert_eq!(
            split_tag_value("A ft. B", &separators(&[" ft. "])),
            boxed(&["A", "B"])
        );
        // Sequences that merely contain the separator's characters stay intact.
        assert_eq!(
            split_tag_value("A festive B", &separators(&[" ft. "])),
            boxed(&["A festive B"])
        );
        // Separators apply cumulatively, and each piece is trimmed.
        assert_eq!(
            split_tag_value("A, B & C", &separators(&[", ", " & "])),
            boxed(&["A", "B", "C"])
        );
        // The empty separator would split on every character; it is ignored.
        assert_eq!(split_tag_value("abc", &separators(&[""])), boxed(&["abc"]));
    }
}
