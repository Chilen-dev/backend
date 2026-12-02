use std::{
    cmp::Ordering,
    sync::{Arc, RwLock},
};

use icu::{
    collator::{Collator, CollatorBorrowed, options::CollatorOptions},
    locale::Locale,
};

use crate::music_lib::{AsAlbum, AsArtist, AsGenre, AsPlaylist, AsTrack};

#[derive(Debug, Clone)]
pub struct Sorter {
    collator: Arc<RwLock<Option<Arc<CollatorBorrowed<'static>>>>>,
}

pub fn compare(collator: Option<&CollatorBorrowed<'static>>, a: &str, b: &str) -> Ordering {
    match collator {
        Some(c) => c.compare(a, b),
        None => a.cmp(b),
    }
}

impl Sorter {
    pub fn new(locale: Locale) -> Self {
        let collator = Collator::try_new(locale.into(), CollatorOptions::default()).ok();

        Self {
            collator: Arc::new(RwLock::new(collator.map(Arc::new))),
        }
    }

    #[cfg(test)]
    pub fn none() -> Self {
        Self {
            collator: Arc::new(RwLock::new(None)),
        }
    }

    pub fn set_collator(&self, collator: Option<Arc<CollatorBorrowed<'static>>>) {
        *self.collator.write().unwrap() = collator;
    }

    pub fn collator(&self) -> Option<Arc<CollatorBorrowed<'static>>> {
        self.collator.read().unwrap().clone()
    }

    /// Sorts tracks alphabetically by titles.
    pub fn sort_tracks<T: AsTrack>(&self, tracks: &mut [T]) {
        let collator = self.collator();
        let collator = collator.as_deref();

        tracks.sort_by(|t1, t2| {
            let t1 = t1.as_track().title.as_deref().unwrap_or_default();
            let t2 = t2.as_track().title.as_deref().unwrap_or_default();
            compare(collator, t1, t2)
        });
    }

    /// Sorts tracks by dates, falls back to alphabetic title sorting.
    pub fn sort_tracks_chronologically<T: AsTrack>(&self, tracks: &mut [T]) {
        let collator = self.collator();
        let collator = collator.as_deref();

        tracks.sort_by(|a, b| match (a.as_track().date, b.as_track().date) {
            (Some(ad), Some(bd)) => bd.cmp(&ad),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => {
                let t1 = a.as_track().title.as_deref().unwrap_or_default();
                let t2 = b.as_track().title.as_deref().unwrap_or_default();

                compare(collator, t1, t2)
            }
        });
    }

    /// Sorts tracks by disc numbers, then track numbers, falls back to sorting by titles.
    pub fn sort_tracks_in_album<T: AsTrack>(&self, tracks: &mut [T]) {
        let collator = self.collator();
        let collator = collator.as_deref();

        tracks.sort_by(|a, b| {
            let a = a.as_track();
            let b = b.as_track();

            let disc_cmp = match (a.disc, b.disc) {
                (Some(ad), Some(bd)) => ad.cmp(&bd),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            };

            let track_cmp = match (a.track, b.track) {
                (Some(at), Some(bt)) => at.cmp(&bt),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            };

            disc_cmp.then(track_cmp).then_with(|| {
                let s1 = a.title.as_deref().unwrap_or_default();
                let s2 = b.title.as_deref().unwrap_or_default();
                compare(collator, s1, s2)
            })
        });
    }

    /// Sorts tracks by artist names alphabetically.
    pub fn sort_tracks_by_artist<T: AsTrack>(&self, tracks: &mut [T]) {
        let collator = self.collator();
        let collator = collator.as_deref();

        tracks.sort_by(|t1, t2| {
            match (
                t1.as_track().artists.as_ref(),
                t2.as_track().artists.as_ref(),
            ) {
                (Some(l1), Some(l2)) => {
                    for (s1, s2) in l1.iter().zip(l2.iter()) {
                        let res = compare(collator, s1, s2);
                        if res != std::cmp::Ordering::Equal {
                            return res;
                        }
                    }
                    l1.len().cmp(&l2.len())
                }
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            }
        });
    }

    /// Sorts tracks by album titles alphabetically.
    pub fn sort_tracks_by_album<T: AsTrack>(&self, tracks: &mut [T]) {
        let collator = self.collator();
        let collator = collator.as_deref();

        tracks.sort_by(|t1, t2| {
            let s1 = t1.as_track().album.as_deref().unwrap_or_default();
            let s2 = t2.as_track().album.as_deref().unwrap_or_default();

            compare(collator, s1, s2)
        });
    }

    /// Sorts albums by their titles alphabetically.
    pub fn sort_albums<T: AsAlbum>(&self, albums: &mut [T]) {
        let collator = self.collator();
        let collator = collator.as_deref();

        albums.sort_by(|a1, a2| compare(collator, &a1.as_album().title, &a2.as_album().title));
    }

    /// Sorts albums by dates, falls back to sorting by titles alphabetically.
    pub fn sort_albums_chronologically<T: AsAlbum>(&self, albums: &mut [T]) {
        let collator = self.collator();
        let collator = collator.as_deref();

        albums.sort_by(|a, b| match (a.as_album().date, b.as_album().date) {
            (Some(ad), Some(bd)) => bd.cmp(&ad),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => compare(collator, &a.as_album().title, &b.as_album().title),
        });
    }

    /// Sorts albums by artist names alphabetically.
    pub fn sort_albums_by_artist<T: AsAlbum>(&self, albums: &mut [T]) {
        let collator = self.collator();
        let collator = collator.as_deref();

        albums.sort_by(|a1, a2| {
            let a1 = a1.as_album();
            let a2 = a2.as_album();
            for (s1, s2) in a1.artists.iter().zip(a2.artists.iter()) {
                let res = compare(collator, s1, s2);
                if res != std::cmp::Ordering::Equal {
                    return res;
                }
            }
            a1.artists.len().cmp(&a2.artists.len())
        });
    }

    /// Sorts artists by names alphabetically.
    pub fn sort_artists<T: AsArtist>(&self, artists: &mut [T]) {
        let collator = self.collator();
        let collator = collator.as_deref();

        artists.sort_by(|a1, a2| compare(collator, &a1.as_artist().name, &a2.as_artist().name));
    }

    /// Sorts playlists by titles alphabetically.
    pub fn sort_playlists<T: AsPlaylist>(&self, playlists: &mut [T]) {
        let collator = self.collator();
        let collator = collator.as_deref();

        playlists
            .sort_by(|p1, p2| compare(collator, &p1.as_playlist().name, &p2.as_playlist().name));
    }

    /// Sorts genres by names alphabetically.
    pub fn sort_genres<T: AsGenre>(&self, genres: &mut [T]) {
        let collator = self.collator();
        let collator = collator.as_deref();

        genres.sort_by(|g1, g2| compare(collator, &g1.as_genre().name, &g2.as_genre().name));
    }
}
