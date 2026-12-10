#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    hash::Hash,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

pub use lofty::tag::items::Timestamp;
use log::{error, trace, warn};
use serde::{Deserialize, Serialize};

use crate::{
    Event,
    event_pipeline::EventPipeline,
    music_lib::{
        Error, PathMatchingResult, PlaylistId,
        sorting::{Sorter, compare},
        state::{Playlist, PlaylistStored, Progress, Track, TrackId},
        tracks_from_m3u8,
    },
};

const DEFAULT_PLAYLIST_NAME: &str = "New Playlist";

#[derive(Clone, Debug, PartialEq)]
pub struct IdMatchingResult {
    pub matched: Vec<Arc<Track>>,
    pub unmatched: Vec<TrackId>,
}

/// The result of looking up playlists by id: matches in input order, plus the ids that
/// did not resolve (expected for ids whose playlist has been deleted).
#[derive(Clone, Debug, PartialEq)]
pub struct PlaylistIdMatchingResult {
    pub matched: Vec<Arc<Playlist>>,
    pub unmatched: Vec<PlaylistId>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Album {
    pub title: Box<str>,
    pub artists: Box<[Box<str>]>,
    pub tracks: Box<[Arc<Track>]>,
    pub date: Option<Timestamp>,
    pub duration: Duration,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Artist {
    pub name: Box<str>,
    pub tracks: Box<[Arc<Track>]>,
    pub albums: Box<[Arc<Album>]>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Genre {
    pub name: Box<str>,
    pub artists: Box<[Arc<Artist>]>,
    pub albums: Box<[Arc<Album>]>,
    pub tracks: Box<[Arc<Track>]>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum LibraryItem {
    Track(Arc<Track>),
    Playlist(Arc<Playlist>),
    Album(Arc<Album>),
    Artist(Arc<Artist>),
    Genre(Arc<Genre>),
}

impl From<Arc<Track>> for LibraryItem {
    fn from(value: Arc<Track>) -> Self {
        Self::Track(value)
    }
}

impl From<Arc<Playlist>> for LibraryItem {
    fn from(value: Arc<Playlist>) -> Self {
        Self::Playlist(value)
    }
}

impl From<Arc<Album>> for LibraryItem {
    fn from(value: Arc<Album>) -> Self {
        Self::Album(value)
    }
}

impl From<Arc<Artist>> for LibraryItem {
    fn from(value: Arc<Artist>) -> Self {
        Self::Artist(value)
    }
}

impl From<Arc<Genre>> for LibraryItem {
    fn from(value: Arc<Genre>) -> Self {
        Self::Genre(value)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct LibraryState {
    events: EventPipeline,
    sorter: Sorter,

    pub playlists: Vec<Arc<Playlist>>,
    pub favorites: HashSet<LibraryItem>,
    pub tracks: Vec<Arc<Track>>,
    pub albums: Vec<Arc<Album>>,
    pub artists: Vec<Arc<Artist>>,
    pub genres: Vec<Arc<Genre>>,
    pub total_duration: Duration,
    tracks_by_path: HashMap<Box<Path>, Arc<Track>>,
    tracks_by_id: HashMap<TrackId, Arc<Track>>,
    /// Favorited items whose backing files/items are unavailable in the current source scope.
    ///
    /// Persisted whenever the library saves, so narrowing a source set never loses favorites;
    /// every `load()` retries them, and items that match again are remapped back into
    /// [`LibraryState::favorites`].
    unavailable_favorites: HashSet<LibraryItemStored>,
    playlists_by_name: HashMap<Box<str>, Arc<Playlist>>,
    playlists_by_id: HashMap<PlaylistId, Arc<Playlist>>,
    artists_by_name: HashMap<Box<str>, Arc<Artist>>,
    albums_by_title: HashMap<Box<str>, Arc<Album>>,
    genres_by_name: HashMap<Box<str>, Arc<Genre>>,
}

impl LibraryState {
    pub(super) fn new(tracks: Vec<Track>, events: EventPipeline, sorter: Sorter) -> Self {
        events.emit(Event::LoadProgressChanged(Progress::RebuildingLibrary));

        let mut tracks: Vec<_> = tracks.into_iter().map(Arc::new).collect();

        let collator = sorter.collator();
        let collator = collator.as_deref();

        sorter.sort_tracks(&mut tracks);

        let album_titles: HashSet<_> = tracks.iter().flat_map(|t| &t.album).collect();
        let artist_names: HashSet<_> = tracks
            .iter()
            .flat_map(|t| t.artists.as_ref().into_iter().flatten())
            .collect();
        let genre_names: HashSet<_> = tracks
            .iter()
            .flat_map(|t| t.genres.as_ref().into_iter().flatten())
            .collect();

        let mut tracks_by_artist: HashMap<&Box<str>, HashSet<Arc<Track>>> =
            HashMap::with_capacity(artist_names.len());
        let mut tracks_by_album: HashMap<&Box<str>, HashSet<Arc<Track>>> =
            HashMap::with_capacity(album_titles.len());
        let mut tracks_by_genre: HashMap<&Box<str>, HashSet<Arc<Track>>> =
            HashMap::with_capacity(genre_names.len());

        for track in &tracks {
            if let Some(artists) = &track.artists {
                for artist in artists {
                    if let Some(val) = tracks_by_artist.get_mut(artist) {
                        val.insert(track.clone());
                    } else {
                        tracks_by_artist.insert(artist, [track.clone()].into_iter().collect());
                    }
                }
            }
            if let Some(album) = &track.album {
                if let Some(val) = tracks_by_album.get_mut(album) {
                    val.insert(track.clone());
                } else {
                    tracks_by_album.insert(album, [track.clone()].into_iter().collect());
                }
            }
            if let Some(genres) = &track.genres {
                for genre in genres {
                    if let Some(val) = tracks_by_genre.get_mut(genre) {
                        val.insert(track.clone());
                    } else {
                        tracks_by_genre.insert(genre, [track.clone()].into_iter().collect());
                    }
                }
            }
        }

        let mut albums: Vec<_> = album_titles
            .into_iter()
            .map(|title| {
                let mut tracks: Vec<_> = tracks_by_album[title].clone().into_iter().collect();
                sorter.sort_tracks_in_album(&mut tracks);

                let mut artists: Vec<_> = tracks
                    .iter()
                    .flat_map(|t| t.artists.clone().into_iter().flatten())
                    .collect::<HashSet<Box<str>>>()
                    .into_iter()
                    .collect();
                artists.sort_by(|a1, a2| compare(collator, a1, a2));

                let date = tracks.iter().filter_map(|t| t.date).max();
                let duration = tracks.iter().map(|t| t.duration).sum();

                Arc::new(Album {
                    title: title.to_string().into(),
                    tracks: tracks.into(),
                    artists: artists.into(),
                    date,
                    duration,
                })
            })
            .collect();
        sorter.sort_albums(&mut albums);

        let albums_by_title: HashMap<Box<str>, Arc<Album>> = albums
            .iter()
            .map(|a| (a.title.clone(), a.clone()))
            .collect();

        let mut albums_by_artist: HashMap<&Box<str>, HashSet<Arc<Album>>> =
            HashMap::with_capacity(artist_names.len());
        for album in &albums {
            for artist in &album.artists {
                if let Some(val) = albums_by_artist.get_mut(&artist) {
                    val.insert(album.clone());
                } else {
                    albums_by_artist.insert(artist, [album.clone()].into_iter().collect());
                }
            }
        }

        let mut artists: Vec<_> = artist_names
            .into_iter()
            .map(|name| {
                let mut tracks: Vec<_> = tracks_by_artist[name].clone().into_iter().collect();
                sorter.sort_tracks_chronologically(&mut tracks);

                let mut albums = if let Some(albums) = albums_by_artist.get(name) {
                    albums.iter().cloned().collect()
                } else {
                    Vec::new()
                };
                sorter.sort_albums_chronologically(&mut albums);

                Arc::new(Artist {
                    name: name.to_string().into(),
                    tracks: tracks.into(),
                    albums: albums.into(),
                })
            })
            .collect();
        sorter.sort_artists(&mut artists);

        let mut artists_by_album: HashMap<&Box<str>, HashSet<Arc<Artist>>> =
            HashMap::with_capacity(albums.len());
        for artist in &artists {
            for album in &artist.albums {
                if let Some(val) = artists_by_album.get_mut(&album.title) {
                    val.insert(artist.clone());
                } else {
                    artists_by_album.insert(&album.title, [artist.clone()].into_iter().collect());
                }
            }
        }

        let mut albums_by_genre: HashMap<&Box<str>, HashSet<Arc<Album>>> =
            HashMap::with_capacity(albums.len());
        for album in &albums {
            for track in &album.tracks {
                if let Some(genres) = &track.genres {
                    for genre in genres {
                        if let Some(val) = albums_by_genre.get_mut(genre) {
                            val.insert(album.clone());
                        } else {
                            albums_by_genre.insert(genre, [album.clone()].into_iter().collect());
                        }
                    }
                }
            }
        }

        let mut artists_by_genre: HashMap<&Box<str>, HashSet<Arc<Artist>>> =
            HashMap::with_capacity(artists.len());
        for artist in &artists {
            for track in &artist.tracks {
                if let Some(genres) = &track.genres {
                    for genre in genres {
                        if let Some(val) = artists_by_genre.get_mut(genre) {
                            val.insert(artist.clone());
                        } else {
                            artists_by_genre.insert(genre, [artist.clone()].into_iter().collect());
                        }
                    }
                }
            }
        }

        let mut genres: Vec<_> = genre_names
            .into_iter()
            .map(|name| {
                let mut tracks: Vec<_> = tracks_by_genre[name].clone().into_iter().collect();
                sorter.sort_tracks(&mut tracks);

                let mut artists: Vec<_> = artists_by_genre
                    .get(name)
                    .cloned()
                    .into_iter()
                    .flatten()
                    .collect();
                sorter.sort_artists(&mut artists);

                let mut albums: Vec<_> = albums_by_genre
                    .get(name)
                    .cloned()
                    .into_iter()
                    .flatten()
                    .collect();
                sorter.sort_albums(&mut albums);

                Arc::new(Genre {
                    name: name.to_string().into(),
                    tracks: tracks.into(),
                    albums: albums.into(),
                    artists: artists.into(),
                })
            })
            .collect();

        let genres_by_name: HashMap<Box<str>, Arc<Genre>> =
            genres.iter().map(|g| (g.name.clone(), g.clone())).collect();

        sorter.sort_genres(&mut genres);

        let mut track_path_map: HashMap<Box<Path>, _> = HashMap::with_capacity(tracks.len());
        for t in tracks.iter() {
            track_path_map.insert(t.path.clone().into(), t.clone());
        }

        let mut track_id_map: HashMap<_, _> = HashMap::with_capacity(tracks.len());
        for t in tracks.iter() {
            track_id_map.insert(t.track_id(), t.clone());
        }

        let artists_by_name: HashMap<Box<str>, Arc<Artist>> = artists
            .iter()
            .map(|a| (a.name.clone(), a.clone()))
            .collect();

        let total_duration = tracks.iter().map(|t| t.duration).sum();

        Self {
            events,
            sorter,
            playlists: Vec::new(),
            favorites: HashSet::new(),
            tracks,
            albums,
            artists,
            genres,
            tracks_by_path: track_path_map,
            tracks_by_id: track_id_map,
            unavailable_favorites: HashSet::new(),
            playlists_by_name: HashMap::new(),
            playlists_by_id: HashMap::new(),
            artists_by_name,
            albums_by_title,
            genres_by_name,
            total_duration,
        }
    }

    pub(super) fn load(
        loaded: LibraryStateStored,
        tracks: Vec<Track>,
        events: EventPipeline,
        sorter: Sorter,
    ) -> Self {
        events.emit(Event::LoadProgressChanged(Progress::RestoringState));

        let mut lib = Self::new(tracks, events, sorter.clone());

        let mut playlists = Vec::with_capacity(loaded.playlists.len());
        lib.playlists_by_name = HashMap::with_capacity(loaded.playlists.len());
        lib.playlists_by_id = HashMap::with_capacity(loaded.playlists.len());
        for p in loaded.playlists {
            let playlist = Arc::new(Playlist::load(&mut lib, p));
            playlists.push(playlist.clone());
            lib.playlists_by_name
                .insert(playlist.name.clone(), playlist.clone());
            lib.playlists_by_id.insert(playlist.playlist_id(), playlist);
        }

        let mut favorites = HashSet::with_capacity(loaded.favorites.len());
        let mut unavailable_favorites = HashSet::new();
        for favorite in &loaded.favorites {
            match favorite {
                LibraryItemStored::Playlist(id) => match lib.find_playlist_by_id(*id) {
                    Some(playlist) => {
                        favorites.insert(playlist.clone().into());
                    }
                    None => {
                        unavailable_favorites.insert(LibraryItemStored::Playlist(*id));
                    }
                },
                LibraryItemStored::Album(title) => match lib.find_album(title) {
                    Some(album) => {
                        favorites.insert(album.clone().into());
                    }
                    None => {
                        unavailable_favorites.insert(LibraryItemStored::Album(title.to_string()));
                    }
                },
                LibraryItemStored::Artist(name) => match lib.find_artist(name) {
                    Some(artist) => {
                        favorites.insert(artist.clone().into());
                    }
                    None => {
                        unavailable_favorites.insert(LibraryItemStored::Artist(name.to_string()));
                    }
                },
                LibraryItemStored::Genre(name) => match lib.find_genre(name) {
                    Some(genre) => {
                        favorites.insert(genre.clone().into());
                    }
                    None => {
                        unavailable_favorites.insert(LibraryItemStored::Genre(name.to_string()));
                    }
                },
                LibraryItemStored::Track(id) => {
                    match lib.find_track_by_id(*id) {
                        Some(track) => favorites.insert(track.clone().into()),
                        None => unavailable_favorites.insert(LibraryItemStored::Track(*id)),
                    };
                }
            }
        }

        if !unavailable_favorites.is_empty() {
            warn!(
                "{} favorited items are unavailable in the current source scope and are parked until the next load",
                unavailable_favorites.len()
            );
        }

        lib.favorites = favorites;
        lib.unavailable_favorites = unavailable_favorites;
        lib.playlists = playlists;

        sorter.sort_playlists(&mut lib.playlists);

        lib
    }

    #[cfg(test)]
    pub(crate) fn new_testing(tracks: Vec<Track>) -> Self {
        Self::new(tracks, EventPipeline::mock(), Sorter::none())
    }

    fn check_name(&self, name: &str) -> Result<(), Error> {
        let name = name.trim();
        if name.is_empty() {
            let msg = "The playlist name cannot be empty".to_string();
            error!("{msg}");
            return Err(Error::InvalidPlaylistName(msg));
        }
        if self.find_playlist_by_name(name).is_some() {
            let msg = format!("A playlist with name \"{name}\" already exists");
            error!("{msg}");
            return Err(Error::InvalidPlaylistName(msg));
        }
        Ok(())
    }

    /// Replaces the playlist at `index` with a new version of it across all three collections:
    /// the vec slot, the name table and the id table.
    ///
    /// The old name key is dropped first, so renaming goes through this same path; the vec is
    /// re-sorted afterwards, which only matters when the name changed (it is the sort key).
    fn replace_playlist(&mut self, index: usize, playlist: Playlist) {
        let old_name = self.playlists[index].name.clone();
        let new_name = playlist.name.clone();
        let playlist = Arc::new(playlist);
        self.playlists[index] = playlist.clone();
        self.playlists_by_name.remove(old_name.as_ref());
        self.playlists_by_name
            .insert(playlist.name.clone(), playlist.clone());
        self.playlists_by_id
            .insert(playlist.playlist_id(), playlist.clone());
        self.refresh_favorited_playlist(&playlist);
        if old_name != new_name {
            self.sorter.sort_playlists(&mut self.playlists);
        }
    }

    /// Re-points a favorited playlist at the value [`replace_playlist`] just installed.
    ///
    /// Favorites hold their own `Arc<Playlist>` clone, and `Playlist`'s derived equality
    /// covers the name and track list - so without this the set keeps describing the old
    /// value: after a rename `contains` misses the live playlist (toggling then adds a
    /// duplicate favorite) and favorite reads show the stale name until the next reload
    /// re-resolves favorites by id. No-op when the playlist isn't favorited.
    fn refresh_favorited_playlist(&mut self, playlist: &Arc<Playlist>) {
        let id = playlist.playlist_id();
        let was_favorited = self
            .favorites
            .iter()
            .any(|item| matches!(item, LibraryItem::Playlist(fav) if fav.playlist_id() == id));
        if !was_favorited {
            return;
        }
        // Retain drops every stale same-id copy (including duplicates left by the old
        // behavior), the insert restores the single current one.
        self.favorites
            .retain(|item| !matches!(item, LibraryItem::Playlist(fav) if fav.playlist_id() == id));
        self.favorites
            .insert(LibraryItem::Playlist(playlist.clone()));
    }

    pub fn find_track_by_path(&self, path: &Path) -> Option<Arc<Track>> {
        self.tracks_by_path.get(path).cloned()
    }

    /// Retrieves tracks corresponding to a list of provided IDs.
    pub fn find_tracks_by_paths(&self, paths: &[&Path]) -> PathMatchingResult {
        // In most cases all tracks will match
        let mut matched = Vec::with_capacity(paths.len());
        let mut unmatched = Vec::new();
        for path in paths {
            if let Some(track) = self.find_track_by_path(path) {
                matched.push(track.clone());
            } else {
                unmatched.push(path.to_path_buf());
            }
        }
        matched.shrink_to_fit();
        PathMatchingResult { matched, unmatched }
    }

    pub fn find_artist(&self, name: &str) -> Option<&Arc<Artist>> {
        self.artists_by_name.get(name)
    }

    pub fn find_playlist_by_name(&self, name: &str) -> Option<&Arc<Playlist>> {
        self.playlists_by_name.get(name)
    }

    /// Looks up a playlist by its [`Playlist::id`].
    ///
    /// Ids survive sessions, reindexes, and renames (they are persisted with the
    /// playlist), so an id recorded elsewhere resolves as long as the playlist still
    /// exists; a deleted playlist's id stops resolving.
    pub fn find_playlist_by_id(&self, id: PlaylistId) -> Option<&Arc<Playlist>> {
        self.playlists_by_id.get(&id)
    }

    /// Looks up playlists by id, preserving input order.
    pub fn find_playlists_by_ids(&self, ids: &[PlaylistId]) -> PlaylistIdMatchingResult {
        let mut matched = Vec::new();
        let mut unmatched = Vec::new();
        for &id in ids {
            match self.playlists_by_id.get(&id) {
                Some(playlist) => matched.push(playlist.clone()),
                None => unmatched.push(id),
            }
        }
        PlaylistIdMatchingResult { matched, unmatched }
    }

    /// Finds the index of the playlist with the given name, or fails with
    /// [`Error::UnknownPlaylist`].
    fn playlist_index(&self, name: &str) -> Result<usize, Error> {
        self.playlists
            .iter()
            .position(|p| p.name.as_ref() == name)
            .ok_or_else(|| Error::UnknownPlaylist(name.to_string()))
    }

    pub fn find_album(&self, title: &str) -> Option<&Arc<Album>> {
        self.albums_by_title.get(title)
    }

    pub fn find_genre(&self, name: &str) -> Option<&Arc<Genre>> {
        self.genres_by_name.get(name)
    }

    /// Returns the default playlist name ("New Playlist").
    ///
    /// If a playlist with the default name exists, then a number will be added to the end of the
    /// playlist name so it's unique, eg. "New Playlist 1", "New Playlist 2", etc.
    pub fn default_playlist_name(&self) -> String {
        let mut i = 0;
        let mut playlist_name = DEFAULT_PLAYLIST_NAME.to_string();
        while self.find_playlist_by_name(&playlist_name).is_some() {
            i += 1;
            playlist_name = format!("{DEFAULT_PLAYLIST_NAME} {i}");
        }
        playlist_name
    }

    /// Retrieves a track corresponding to the provided ID.
    pub fn find_track_by_id(&self, id: TrackId) -> Option<&Arc<Track>> {
        self.tracks_by_id.get(&id)
    }

    /// Retrieves tracks corresponding to a list of provided IDs.
    pub fn find_tracks_by_ids(&self, tracks: &[TrackId]) -> IdMatchingResult {
        // In most cases all tracks will match
        let mut matched = Vec::with_capacity(tracks.len());
        let mut unmatched = Vec::new();
        for id in tracks {
            if let Some(track) = self.tracks_by_id.get(id) {
                matched.push(track.clone());
            } else {
                unmatched.push(*id);
            }
        }
        matched.shrink_to_fit();
        IdMatchingResult { matched, unmatched }
    }

    pub fn remove_playlists(&mut self, mut playlists: Vec<&str>) -> Result<(), Error> {
        playlists.sort();
        let mut unique = playlists.clone();
        unique.sort_unstable();
        unique.dedup();

        for name in &playlists {
            let index = self.playlist_index(name)?;
            let id = self.playlists[index].playlist_id();
            self.playlists.remove(index);
            self.playlists_by_name.remove(*name);
            self.playlists_by_id.remove(&id);
        }

        self.events.emit(Event::LibraryChanged);
        Ok(())
    }

    pub fn create_playlist(
        &mut self,
        name: &str,
        track_ids: Option<Vec<TrackId>>,
    ) -> Result<(), Error> {
        trace!("Creating a new playlist \"{name}\" from a list of tracks");

        let name = name.trim();
        self.check_name(name)?;

        let tracks = if let Some(track_ids) = track_ids {
            let mut out = Vec::with_capacity(track_ids.len());
            for id in track_ids {
                if let Some(track) = self.find_track_by_id(id) {
                    out.push(track.clone());
                } else {
                    return Err(Error::UnknownTrack(id));
                }
            }
            out
        } else {
            Vec::new()
        };

        let duration = tracks.iter().map(|t| t.duration).sum();

        let playlist = Arc::new(Playlist {
            name: name.to_string().into_boxed_str(),
            tracks: tracks.into(),
            duration,
            unmatched: Box::new([]),
            id: PlaylistId::mint(),
        });
        self.playlists.push(playlist.clone());
        self.playlists_by_name.insert(name.into(), playlist.clone());
        self.playlists_by_id
            .insert(playlist.playlist_id(), playlist);
        self.sorter.sort_playlists(&mut self.playlists);
        self.events.emit(Event::LibraryChanged);
        Ok(())
    }

    pub fn rename_playlist(&mut self, source: &str, target: &str) -> Result<(), Error> {
        let source = source.trim();
        let target = target.trim();
        trace!("Renaming playlist \"{source}\" to \"{target}\"");
        if source == target {
            trace!("Source and target are the same; nothing to rename");
            return Ok(());
        }
        self.check_name(target)?;

        let src_playlist_index = self.playlist_index(source)?;
        let mut playlist = self.playlists[src_playlist_index].as_ref().clone();
        playlist.name = target.to_string().into();
        self.replace_playlist(src_playlist_index, playlist);

        self.events.emit(Event::LibraryChanged);
        Ok(())
    }

    pub fn add_tracks(&mut self, name: &str, tracks: &[TrackId]) -> Result<(), Error> {
        let name = name.trim();
        trace!("Adding tracks to playlist \"{name}\"");

        let playlist_index = self.playlist_index(name)?;

        let mut result = self.find_tracks_by_ids(tracks);
        if let Some(unmatched) = result.unmatched.first() {
            return Err(Error::UnknownTrack(*unmatched));
        }

        let mut playlist = self.playlists[playlist_index].as_ref().clone();

        let mut tracks = std::mem::take(&mut playlist.tracks).into_vec();
        tracks.append(&mut result.matched);
        playlist.tracks = tracks.into_boxed_slice();
        playlist.recompute_duration();

        self.replace_playlist(playlist_index, playlist);

        self.events.emit(Event::LibraryChanged);
        Ok(())
    }

    pub fn remove_tracks(&mut self, name: &str, tracks: Vec<usize>) -> Result<(), Error> {
        let name = name.trim();
        trace!("Removing tracks from playlist \"{name}\"");

        let playlist_index = self.playlist_index(name)?;

        let mut playlist = self.playlists[playlist_index].as_ref().clone();

        playlist.remove_tracks(tracks)?;
        self.replace_playlist(playlist_index, playlist);

        self.events.emit(Event::LibraryChanged);
        Ok(())
    }

    // TODO: Partial importing when there are missing tracks (also should be reflected in the error
    // type) and complete failure when the playlist is unreadable
    // TEST: Check if importing M3U8 files works correctly
    pub fn import_m3u8_playlist(&mut self, path: &Path, name: Option<String>) -> Result<(), Error> {
        trace!("Importing a playlist from an M3U8 file at {path:?}");
        let track_paths = tracks_from_m3u8(path)?.ok_or_else(|| {
            Error::PlaylistParseFailed(format!("{path:?} is not an M3U8 media playlist"))
        })?;
        let result = self
            .find_tracks_by_paths(&track_paths.iter().map(PathBuf::as_path).collect::<Vec<_>>());
        let matched = result.matched.into_iter().map(|t| t.track_id()).collect();

        let name = match name {
            Some(n) => n,
            None => {
                if let Some(path) = path.file_name() {
                    let path = path.to_string_lossy().to_string();
                    path.strip_suffix(".m3u8")
                        .unwrap_or(path.strip_suffix(".m3u").unwrap_or(&path))
                        .to_string()
                } else {
                    self.default_playlist_name()
                }
            }
        };
        self.create_playlist(&name, Some(matched))
    }

    /// Adds a new favorite item to the library.
    ///
    /// Returns whether the item was already marked as a favorite.
    pub fn add_favorite(&mut self, favorite: LibraryItem) -> Result<(), Error> {
        self.favorites.insert(favorite);
        self.events.emit(Event::LibraryChanged);
        Ok(())
    }

    /// Removes an item from the favorites list.
    ///
    /// Returns whether the item was marked as a favorite.
    pub fn remove_favorite(&mut self, favorite: &LibraryItem) -> Result<(), Error> {
        self.favorites.remove(favorite);
        self.events.emit(Event::LibraryChanged);
        Ok(())
    }

    /// Number of favorited items that are currently unavailable in the source scope.
    ///
    /// These favorites are retained internally and retried on every `load()`/`reindex()`, but
    /// they are not accessible through the normal favorites API while parked.
    pub fn unavailable_favorite_count(&self) -> usize {
        self.unavailable_favorites.len()
    }

    /// Drops every favorited item whose backing files/items are unavailable in the current
    /// source scope, returning how many were dropped.
    pub fn purge_unavailable_favorites(&mut self) -> usize {
        let purged = std::mem::take(&mut self.unavailable_favorites).len();
        if purged > 0 {
            self.events.emit(Event::LibraryChanged);
        }
        purged
    }

    /// Drops every unavailable track id from the named playlist, returning how many were
    /// dropped. Fails if the playlist does not exist.
    pub fn purge_unavailable_tracks(&mut self, name: &str) -> Result<usize, Error> {
        let name = name.trim();
        let playlist_index = self.playlist_index(name)?;
        let mut playlist = self.playlists[playlist_index].as_ref().clone();
        let purged = std::mem::take(&mut playlist.unmatched).len();
        if purged > 0 {
            self.replace_playlist(playlist_index, playlist);
            self.events.emit(Event::LibraryChanged);
        }
        Ok(purged)
    }

    /// Favorited tracks, in library sort order.
    pub fn favorite_tracks(&self) -> Vec<Arc<Track>> {
        let mut tracks = self.favorite_items(|item| match item {
            LibraryItem::Track(track) => Some(track.clone()),
            _ => None,
        });
        self.sorter.sort_tracks(&mut tracks);
        tracks
    }

    /// Favorited playlists, in library sort order.
    pub fn favorite_playlists(&self) -> Vec<Arc<Playlist>> {
        let mut playlists = self.favorite_items(|item| match item {
            LibraryItem::Playlist(playlist) => Some(playlist.clone()),
            _ => None,
        });
        self.sorter.sort_playlists(&mut playlists);
        playlists
    }

    /// Favorited albums, in library sort order.
    pub fn favorite_albums(&self) -> Vec<Arc<Album>> {
        let mut albums = self.favorite_items(|item| match item {
            LibraryItem::Album(album) => Some(album.clone()),
            _ => None,
        });
        self.sorter.sort_albums(&mut albums);
        albums
    }

    /// Favorited artists, in library sort order.
    pub fn favorite_artists(&self) -> Vec<Arc<Artist>> {
        let mut artists = self.favorite_items(|item| match item {
            LibraryItem::Artist(artist) => Some(artist.clone()),
            _ => None,
        });
        self.sorter.sort_artists(&mut artists);
        artists
    }

    /// Favorited genres, in library sort order.
    pub fn favorite_genres(&self) -> Vec<Arc<Genre>> {
        let mut genres = self.favorite_items(|item| match item {
            LibraryItem::Genre(genre) => Some(genre.clone()),
            _ => None,
        });
        self.sorter.sort_genres(&mut genres);
        genres
    }

    /// Favorites matching one [`LibraryItem`] variant, as owned clones, unsorted.
    fn favorite_items<T>(&self, pick: impl Fn(&LibraryItem) -> Option<T>) -> Vec<T> {
        self.favorites.iter().filter_map(pick).collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(super) enum LibraryItemStored {
    Track(TrackId),
    Playlist(PlaylistId),
    Album(String),
    Artist(String),
    Genre(String),
}

impl From<LibraryItem> for LibraryItemStored {
    fn from(value: LibraryItem) -> Self {
        match value {
            LibraryItem::Track(track) => Self::Track(track.track_id()),
            LibraryItem::Playlist(playlist) => Self::Playlist(playlist.playlist_id()),
            LibraryItem::Album(album) => Self::Album(album.title.clone().into_string()),
            LibraryItem::Artist(artist) => Self::Artist(artist.name.clone().into_string()),
            LibraryItem::Genre(genre) => Self::Genre(genre.name.clone().into_string()),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct LibraryStateStored {
    playlists: Vec<PlaylistStored>,
    favorites: Vec<LibraryItemStored>,
}

impl From<LibraryState> for LibraryStateStored {
    fn from(value: LibraryState) -> Self {
        Self {
            playlists: value
                .playlists
                .into_iter()
                .map(|t| t.as_ref().clone().into())
                .collect(),
            // Parked favorites serialize alongside resolved ones, so the persisted favorites
            // list is format-compatible and narrowing never drops anything from the file.
            favorites: value
                .favorites
                .into_iter()
                .map(|i| i.into())
                .chain(value.unavailable_favorites)
                .collect(),
        }
    }
}
