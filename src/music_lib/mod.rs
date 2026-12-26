pub mod config;
pub mod covers;
pub mod indexer;
pub mod sorting;

mod state;
#[cfg(test)]
mod tests;

use std::{
    fs::{File, read},
    io::Write,
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard, mpsc},
    time::Duration,
};

use bg_atomic_writer::AtomicWriter;
use log::{error, trace};
use m3u8_rs::{MediaPlaylist, MediaSegment};
use serde::Serialize;
use serde_json::Serializer;

use crate::{
    ResolvedPaths,
    event_pipeline::EventPipeline,
    music_lib::{indexer::Indexer, sorting::Sorter},
};

pub use config::*;
pub use state::*;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PathMatchingResult {
    pub matched: Vec<Arc<Track>>,
    pub unmatched: Vec<PathBuf>,
}

/// Why a music library operation failed.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Error {
    LibraryNotInitialized,
    UnknownPlaylist(String),
    UnknownPlaylistId(PlaylistId),
    PlaylistExportFailed(String),
    PlaylistReadFailed(String),
    PlaylistParseFailed(String),
    UnknownTrack(TrackId),
    UnknownAlbum(String),
    UnknownArtist(String),
    UnknownGenre(String),
    InvalidPlaylistName(String),
    StateWriteFailed(String),
    StateNotReadable(String),
    /// The music directory is missing or unreadable.
    SourceUnreadable(String),
    IndexOutOutBounds {
        index: usize,
        len: usize,
    },
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::LibraryNotInitialized => write!(f, "The music library is not initialized"),
            Error::StateWriteFailed(e) => write!(f, "Could not flush the library state: {e}"),
            Error::UnknownPlaylist(name) => {
                write!(f, "The playlist \"{name}\" does not exist in the library")
            }
            Error::UnknownPlaylistId(id) => {
                write!(f, "No playlist with id {id:?} in the library")
            }
            Error::PlaylistExportFailed(e) => write!(f, "Could not export the playlist: {e}"),
            Error::PlaylistReadFailed(e) => write!(f, "Could not read the playlist file: {e}"),
            Error::PlaylistParseFailed(e) => write!(f, "Could not parse the playlist file: {e}"),
            Error::UnknownTrack(id) => write!(f, "No track with id {id:?} in the library"),
            Error::UnknownAlbum(title) => {
                write!(f, "The album \"{title}\" does not exist in the library")
            }
            Error::UnknownArtist(name) => {
                write!(f, "The artist \"{name}\" does not exist in the library")
            }
            Error::UnknownGenre(name) => {
                write!(f, "The genre \"{name}\" does not exist in the library")
            }
            Error::InvalidPlaylistName(name) => {
                write!(f, "The playlist name \"{name}\" is invalid")
            }
            Error::StateNotReadable(e) => write!(f, "Could not read the library state: {e}"),
            Error::SourceUnreadable(e) => {
                write!(f, "The music library source is unreadable: {e}")
            }
            Error::IndexOutOutBounds { index, len } => {
                write!(f, "Index {index} is out of bounds for {len} items")
            }
        }
    }
}

impl std::error::Error for Error {}

#[derive(Debug)]
pub struct Library {
    pub(crate) state: Arc<RwLock<Option<LibraryState>>>,
    /// One-shot wakeups for consumers waiting on the first install; drained by the
    /// indexer (and [`Library::install_for_tests`]) once the state lands.
    ready: Arc<Mutex<Vec<mpsc::Sender<()>>>>,
    indexer: Indexer,
    pub config: Arc<ConfigCells>,
    paths: ResolvedPaths,
    persistence: AtomicWriter,
}

/// A read-locked view of the [`LibraryState`], guaranteed to be initialized by [`Library::library_ref`].
pub(crate) struct LibraryStateRef<'a>(RwLockReadGuard<'a, Option<LibraryState>>);

impl Deref for LibraryStateRef<'_> {
    type Target = LibraryState;

    fn deref(&self) -> &Self::Target {
        // Guaranteed to be `Some` by the acquiring function.
        self.0
            .as_ref()
            .expect("music library should be initialized")
    }
}

/// A write-locked view of the [`LibraryState`], guaranteed to be initialized by [`Library::library_mut`].
pub(crate) struct LibraryStateMut<'a>(RwLockWriteGuard<'a, Option<LibraryState>>);

impl Deref for LibraryStateMut<'_> {
    type Target = LibraryState;

    fn deref(&self) -> &Self::Target {
        // Guaranteed to be `Some` by the acquiring function.
        self.0
            .as_ref()
            .expect("music library should be initialized")
    }
}

impl DerefMut for LibraryStateMut<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // Guaranteed to be `Some` by the acquiring function.
        self.0
            .as_mut()
            .expect("music library should be initialized")
    }
}

impl Library {
    pub(crate) fn try_new(
        config: Config,
        paths: ResolvedPaths,
        events: EventPipeline,
        sorter: Sorter,
        persistence: AtomicWriter,
    ) -> Result<Self, crate::Error> {
        let state = Arc::new(RwLock::new(None));
        let ready = Arc::new(Mutex::new(Vec::new()));
        let config = Arc::new(ConfigCells::try_new(config)?);

        Ok(Self {
            state: state.clone(),
            indexer: Indexer::try_new(
                config.clone(),
                state,
                ready.clone(),
                events,
                sorter,
                paths.data_dir.clone(),
                persistence.clone(),
            )?,
            ready,
            config,
            paths,
            persistence,
        })
    }

    pub fn request_indexing(&self) {
        self.indexer.request_indexing();
    }

    pub fn is_initialized(&self) -> bool {
        self.library_ref().is_ok()
    }

    /// A one-shot signal for "the library state has landed": fires immediately if it
    /// already has, otherwise when the indexer first installs it. If the library never
    /// loads, the sender drops with this handle and the receiver errors instead of
    /// blocking forever.
    ///
    /// The check and the registration happen under the state lock, so an install can
    /// not slip between them and strand a waiter.
    pub(crate) fn ready_receiver(&self) -> mpsc::Receiver<()> {
        let (tx, rx) = mpsc::channel();
        let state = self.state.read().unwrap();
        if state.is_some() {
            let _ = tx.send(());
        } else {
            self.ready.lock().unwrap().push(tx);
        }
        rx
    }

    /// Test-only: install a synchronously-loaded library, bypassing the indexer worker so
    /// tests never race the async load.
    #[cfg(test)]
    pub(crate) fn install_for_tests(&self, library: LibraryState) {
        *self.state.write().unwrap() = Some(library);
        for tx in std::mem::take(&mut *self.ready.lock().unwrap()) {
            let _ = tx.send(());
        }
    }

    /// Reads the [`LibraryState`], acquiring the lock here so call sites cannot forget it.
    ///
    /// Fails with [`Error::LibraryNotInitialized`] if the library was not initialized yet.
    pub(crate) fn library_ref(&self) -> Result<LibraryStateRef<'_>, Error> {
        let guard = self.state.read().unwrap();
        if guard.is_some() {
            Ok(LibraryStateRef(guard))
        } else {
            Err(Error::LibraryNotInitialized)
        }
    }

    /// The mutable counterpart of [`Library::library_ref`].
    pub(crate) fn library_mut(&self) -> Result<LibraryStateMut<'_>, Error> {
        let guard = self.state.write().unwrap();
        if guard.is_some() {
            Ok(LibraryStateMut(guard))
        } else {
            Err(Error::LibraryNotInitialized)
        }
    }

    pub(crate) fn save(&self) -> Result<(), Error> {
        let lib = self.library_ref()?.clone();
        save_library(&self.persistence, lib, self.paths.data_dir.clone())
    }

    /// Flush the library state to disk synchronously.
    ///
    /// Unlike [`Library::save`], this bypasses the background saver: queued snapshots may
    /// not survive process exit, so `Backend::shutdown` writes the current state directly.
    /// A library that never finished loading has nothing to flush.
    pub(crate) fn save_now(&self) -> Result<(), Error> {
        let lib = match self.library_ref() {
            Ok(lib) => lib.clone(),
            Err(Error::LibraryNotInitialized) => {
                trace!("The library never loaded; nothing to flush");
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        let job = library_save_job(lib, self.paths.data_dir.clone());
        crate::utils::write_atomic(&job.path, &job.bytes).map_err(|e| {
            let e = Error::StateWriteFailed(e.to_string());
            error!("{e}");
            e
        })
    }

    pub fn track_from_path(&self, path: &Path) -> Result<Option<Arc<Track>>, Error> {
        let lib = self.library_ref()?;
        Ok(lib.find_track_by_path(path))
    }

    /// Find indexed tracks in the music library by their paths.
    pub fn tracks_from_paths(&self, paths: &[&Path]) -> Result<PathMatchingResult, Error> {
        let lib = self.library_ref()?;
        Ok(lib.find_tracks_by_paths(paths))
    }

    /// Finds the playlist with the given name, or fails with
    /// [`Error::UnknownPlaylist`] when no playlist has that name.
    pub fn find_playlist_by_name(&self, name: &str) -> Result<Arc<Playlist>, Error> {
        let lib = self.library_ref()?;
        lib.find_playlist_by_name(name)
            .cloned()
            .ok_or_else(|| Error::UnknownPlaylist(name.to_string()))
    }

    /// Finds the playlist with the given id.
    pub fn find_playlist_by_id(&self, id: PlaylistId) -> Result<Arc<Playlist>, Error> {
        let lib = self.library_ref()?;
        lib.find_playlist_by_id(id)
            .cloned()
            .ok_or(Error::UnknownPlaylistId(id))
    }

    /// Looks up playlists by id, preserving input order. Ids that do not resolve are
    /// reported separately; misses are expected for ids whose playlist has been deleted.
    pub fn find_playlists_by_ids(
        &self,
        ids: &[PlaylistId],
    ) -> Result<PlaylistIdMatchingResult, Error> {
        Ok(self.library_ref()?.find_playlists_by_ids(ids))
    }

    /// Finds the track with the given id, or fails with [`Error::UnknownTrack`].
    pub fn find_track_by_id(&self, id: TrackId) -> Result<Arc<Track>, Error> {
        let lib = self.library_ref()?;
        lib.find_track_by_id(id)
            .cloned()
            .ok_or(Error::UnknownTrack(id))
    }

    pub fn find_tracks_by_ids(&self, tracks: &[TrackId]) -> Result<IdMatchingResult, Error> {
        let lib = self.library_ref()?;
        Ok(lib.find_tracks_by_ids(tracks))
    }

    /// Finds the album with the given title, or fails with [`Error::UnknownAlbum`]
    /// when no album has that title.
    pub fn find_album(&self, title: &str) -> Result<Arc<Album>, Error> {
        let lib = self.library_ref()?;
        lib.find_album(title)
            .cloned()
            .ok_or_else(|| Error::UnknownAlbum(title.to_string()))
    }

    /// Finds the artist with the given name, or fails with [`Error::UnknownArtist`]
    /// when no artist has that name.
    pub fn find_artist(&self, name: &str) -> Result<Arc<Artist>, Error> {
        let lib = self.library_ref()?;
        lib.find_artist(name)
            .cloned()
            .ok_or_else(|| Error::UnknownArtist(name.to_string()))
    }

    /// Finds the genre with the given name, or fails with [`Error::UnknownGenre`]
    /// when no genre has that name.
    pub fn find_genre(&self, name: &str) -> Result<Arc<Genre>, Error> {
        let lib = self.library_ref()?;
        lib.find_genre(name)
            .cloned()
            .ok_or_else(|| Error::UnknownGenre(name.to_string()))
    }

    /// A clone of every indexed track.
    pub fn tracks(&self) -> Result<Vec<Arc<Track>>, Error> {
        Ok(self.library_ref()?.tracks.clone())
    }

    /// A clone of every playlist.
    pub fn playlists(&self) -> Result<Vec<Arc<Playlist>>, Error> {
        Ok(self.library_ref()?.playlists.clone())
    }

    /// A clone of the favorited items. Iteration order is the backing set's, not
    /// insertion order; sort for display.
    pub fn favorites(&self) -> Result<Vec<LibraryItem>, Error> {
        Ok(self.library_ref()?.favorites.iter().cloned().collect())
    }

    /// Favorited tracks, in library sort order.
    pub fn favorite_tracks(&self) -> Result<Vec<Arc<Track>>, Error> {
        Ok(self.library_ref()?.favorite_tracks())
    }

    /// Favorited playlists, in library sort order.
    pub fn favorite_playlists(&self) -> Result<Vec<Arc<Playlist>>, Error> {
        Ok(self.library_ref()?.favorite_playlists())
    }

    /// Favorited albums, in library sort order.
    pub fn favorite_albums(&self) -> Result<Vec<Arc<Album>>, Error> {
        Ok(self.library_ref()?.favorite_albums())
    }

    /// Favorited artists, in library sort order.
    pub fn favorite_artists(&self) -> Result<Vec<Arc<Artist>>, Error> {
        Ok(self.library_ref()?.favorite_artists())
    }

    /// Favorited genres, in library sort order.
    pub fn favorite_genres(&self) -> Result<Vec<Arc<Genre>>, Error> {
        Ok(self.library_ref()?.favorite_genres())
    }

    /// A clone of every album.
    pub fn albums(&self) -> Result<Vec<Arc<Album>>, Error> {
        Ok(self.library_ref()?.albums.clone())
    }

    /// A clone of every artist.
    pub fn artists(&self) -> Result<Vec<Arc<Artist>>, Error> {
        Ok(self.library_ref()?.artists.clone())
    }

    /// A clone of every genre.
    pub fn genres(&self) -> Result<Vec<Arc<Genre>>, Error> {
        Ok(self.library_ref()?.genres.clone())
    }

    /// The summed duration of every indexed track.
    pub fn total_duration(&self) -> Result<Duration, Error> {
        Ok(self.library_ref()?.total_duration)
    }

    /// The number of indexed tracks.
    pub fn track_count(&self) -> Result<usize, Error> {
        Ok(self.library_ref()?.tracks.len())
    }

    /// The number of playlists.
    pub fn playlist_count(&self) -> Result<usize, Error> {
        Ok(self.library_ref()?.playlists.len())
    }

    /// The number of favorited items.
    pub fn favorite_count(&self) -> Result<usize, Error> {
        Ok(self.library_ref()?.favorites.len())
    }

    /// The number of albums.
    pub fn album_count(&self) -> Result<usize, Error> {
        Ok(self.library_ref()?.albums.len())
    }

    /// The number of artists.
    pub fn artist_count(&self) -> Result<usize, Error> {
        Ok(self.library_ref()?.artists.len())
    }

    /// The number of genres.
    pub fn genre_count(&self) -> Result<usize, Error> {
        Ok(self.library_ref()?.genres.len())
    }

    /// The number of favorites matching one [`LibraryItem`] variant.
    fn favorite_count_where(&self, pick: impl Fn(&LibraryItem) -> bool) -> Result<usize, Error> {
        Ok(self
            .library_ref()?
            .favorites
            .iter()
            .filter(|item| pick(item))
            .count())
    }

    /// The number of favorited tracks.
    pub fn favorite_track_count(&self) -> Result<usize, Error> {
        self.favorite_count_where(|item| matches!(item, LibraryItem::Track(_)))
    }

    /// The number of favorited playlists.
    pub fn favorite_playlist_count(&self) -> Result<usize, Error> {
        self.favorite_count_where(|item| matches!(item, LibraryItem::Playlist(_)))
    }

    /// The number of favorited albums.
    pub fn favorite_album_count(&self) -> Result<usize, Error> {
        self.favorite_count_where(|item| matches!(item, LibraryItem::Album(_)))
    }

    /// The number of favorited artists.
    pub fn favorite_artist_count(&self) -> Result<usize, Error> {
        self.favorite_count_where(|item| matches!(item, LibraryItem::Artist(_)))
    }

    /// The number of favorited genres.
    pub fn favorite_genre_count(&self) -> Result<usize, Error> {
        self.favorite_count_where(|item| matches!(item, LibraryItem::Genre(_)))
    }

    /// Case-insensitive substring search over album titles, in library sort order. An
    /// empty query matches everything.
    pub fn search_albums(&self, query: &str) -> Result<Vec<Arc<Album>>, Error> {
        let query = query.to_lowercase();
        Ok(self
            .library_ref()?
            .albums
            .iter()
            .filter(|album| album.title.to_lowercase().contains(&query))
            .cloned()
            .collect())
    }

    /// Case-insensitive substring search over playlist names, in library sort order. An
    /// empty query matches everything.
    pub fn search_playlists(&self, query: &str) -> Result<Vec<Arc<Playlist>>, Error> {
        let query = query.to_lowercase();
        Ok(self
            .library_ref()?
            .playlists
            .iter()
            .filter(|playlist| playlist.name.to_lowercase().contains(&query))
            .cloned()
            .collect())
    }

    /// Case-insensitive substring search over artist names, in library sort order. An
    /// empty query matches everything.
    pub fn search_artists(&self, query: &str) -> Result<Vec<Arc<Artist>>, Error> {
        let query = query.to_lowercase();
        Ok(self
            .library_ref()?
            .artists
            .iter()
            .filter(|artist| artist.name.to_lowercase().contains(&query))
            .cloned()
            .collect())
    }

    /// Case-insensitive substring search over genre names, in library sort order. An
    /// empty query matches everything.
    pub fn search_genres(&self, query: &str) -> Result<Vec<Arc<Genre>>, Error> {
        let query = query.to_lowercase();
        Ok(self
            .library_ref()?
            .genres
            .iter()
            .filter(|genre| genre.name.to_lowercase().contains(&query))
            .cloned()
            .collect())
    }

    // TODO: Reject empty playlists
    // TEST: Check if export work correctly
    pub fn export_playlist_to_m3u8(&self, name: &str, path: &Path) -> Result<(), Error> {
        trace!("Exporting a playlist to an M3U8 file in {path:?}");
        let lib = self.library_ref()?;
        let pl = match lib.find_playlist_by_name(name) {
            Some(pl) => pl,
            None => {
                let e = Error::UnknownPlaylist(name.to_string());
                error!("{e}");
                return Err(e);
            }
        };

        let music_dir = self.config.music_dir().clone();
        let segments = pl
            .tracks
            .iter()
            .map(|t| MediaSegment {
                uri: {
                    if path.parent() == Some(&music_dir) {
                        match t.path.strip_prefix(music_dir.clone()) {
                            Ok(path) => path.to_path_buf(),
                            Err(_) => path.to_path_buf(),
                        }
                    } else {
                        t.path.clone()
                    }
                },
                duration: t.duration,
                title: t.title.clone().map(|t| t.into_string()),
            })
            .collect();
        drop(lib);
        let media_playlist = MediaPlaylist { segments };
        let mut file = match File::create(path) {
            Ok(file) => file,
            Err(e) => {
                let msg = format!("Could not open the m3u8 export file for writing: {e}");
                error!("{msg}");
                return Err(Error::PlaylistExportFailed(msg));
            }
        };
        match file.write_all(media_playlist.serialize().as_bytes()) {
            Ok(_) => Ok(()),
            Err(e) => {
                let msg = format!("Could not write the playlist contents to a file: {e}");
                error!("{msg}");
                Err(Error::PlaylistExportFailed(msg))
            }
        }
    }

    /// The suggested name for a new playlist, numbered past existing ones.
    pub fn default_playlist_name(&self) -> Result<String, Error> {
        Ok(self.library_ref()?.default_playlist_name())
    }

    pub fn create_playlist(
        &self,
        name: &str,
        track_ids: Option<Vec<TrackId>>,
    ) -> Result<(), Error> {
        let name = name.trim();
        let name = {
            let lib = self.library_ref()?;
            if name.is_empty() {
                lib.default_playlist_name()
            } else {
                name.to_string()
            }
        };

        {
            let mut lib = self.library_mut()?;
            lib.create_playlist(&name, track_ids)?;
        }

        self.save()
    }

    pub fn rename_playlist(&self, source: &str, target: &str) -> Result<(), Error> {
        {
            let mut lib = self.library_mut()?;
            lib.rename_playlist(source, target)?;
        }

        self.save()
    }

    pub fn import_playlist_from_m3u8(
        &self,
        name: Option<String>,
        file: &Path,
    ) -> Result<(), Error> {
        {
            let mut lib = self.library_mut()?;
            lib.import_m3u8_playlist(file, name)?;
        }

        self.save()
    }

    pub fn delete_playlists(&self, playlists: Vec<&str>) -> Result<(), Error> {
        {
            let mut lib = self.library_mut()?;
            lib.remove_playlists(playlists)?;
        }

        self.save()
    }

    pub fn add_tracks(&self, playlist: &str, tracks: &[TrackId]) -> Result<(), Error> {
        {
            let mut lib = self.library_mut()?;
            lib.add_tracks(playlist, tracks)?;
        }

        self.save()
    }

    /// Remove tracks by indices from a playlist.
    pub fn remove_tracks_by_indices(
        &self,
        playlist: &str,
        tracks: Vec<usize>,
    ) -> Result<(), Error> {
        {
            let mut lib = self.library_mut()?;
            lib.remove_tracks(playlist, tracks)?;
        }

        self.save()
    }

    /// Drops every unavailable track id from the named playlist, returning how many were
    /// dropped.
    pub fn purge_unavailable_tracks(&self, name: &str) -> Result<usize, Error> {
        let purged = {
            let mut lib = self.library_mut()?;
            lib.purge_unavailable_tracks(name)?
        };
        if purged > 0 {
            self.save()?;
        }
        Ok(purged)
    }

    /// How many favorited items are unavailable in the current source scope.
    pub fn unavailable_favorite_count(&self) -> Result<usize, Error> {
        Ok(self.library_ref()?.unavailable_favorite_count())
    }

    /// Drops every unavailable favorited item, returning how many were dropped.
    pub fn purge_unavailable_favorites(&self) -> Result<usize, Error> {
        let purged = {
            let mut lib = self.library_mut()?;
            lib.purge_unavailable_favorites()
        };
        if purged > 0 {
            self.save()?;
        }
        Ok(purged)
    }

    /// Adds a new favorite item to the library.
    ///
    /// Fails if the library is not initialized.
    pub fn add_favorite(&self, item: impl Into<LibraryItem>) -> Result<(), Error> {
        trace!("Adding an item to favorites");

        {
            let mut lib = self.library_mut()?;
            lib.add_favorite(item.into())?;
        }

        self.save()
    }

    /// Removes an item from the favorites list.
    ///
    /// Fails if the library is not initialized.
    pub fn remove_favorite(&self, item: &LibraryItem) -> Result<(), Error> {
        trace!("Removing an item from favorites");

        {
            let mut lib = self.library_mut()?;
            lib.remove_favorite(item)?;
        }

        self.save()
    }

    /// Adds an item to the favorites list if it's not present there, or removes it if it is.
    ///
    /// Fails if the library is not initialized.
    pub fn toggle_favorite(&self, item: impl Into<LibraryItem>) -> Result<(), Error> {
        let item = item.into();

        {
            let mut lib = self.library_mut()?;
            if lib.favorites.contains(&item) {
                lib.remove_favorite(&item)?;
            } else {
                lib.add_favorite(item)?;
            }
        }

        self.save()
    }

    /// Checks whether the given item is in the favorites list.
    ///
    /// Fails if the library is not initialized.
    pub fn is_favorite(&self, item: &LibraryItem) -> Result<bool, Error> {
        let lib = self.library_ref()?;
        Ok(lib.favorites.contains(item))
    }
}

pub trait AsTrack {
    fn as_track(&self) -> &Track;
}
impl AsTrack for Arc<Track> {
    fn as_track(&self) -> &Track {
        self
    }
}
impl AsTrack for &Arc<Track> {
    fn as_track(&self) -> &Track {
        self
    }
}
impl AsTrack for &Track {
    fn as_track(&self) -> &Track {
        self
    }
}

pub trait AsAlbum {
    fn as_album(&self) -> &Album;
}
impl AsAlbum for Arc<Album> {
    fn as_album(&self) -> &Album {
        self
    }
}
impl AsAlbum for &Arc<Album> {
    fn as_album(&self) -> &Album {
        self
    }
}
impl AsAlbum for &Album {
    fn as_album(&self) -> &Album {
        self
    }
}

pub trait AsArtist {
    fn as_artist(&self) -> &Artist;
}
impl AsArtist for Arc<Artist> {
    fn as_artist(&self) -> &Artist {
        self
    }
}
impl AsArtist for &Arc<Artist> {
    fn as_artist(&self) -> &Artist {
        self
    }
}
impl AsArtist for &Artist {
    fn as_artist(&self) -> &Artist {
        self
    }
}

pub trait AsPlaylist {
    fn as_playlist(&self) -> &Playlist;
}
impl AsPlaylist for Arc<Playlist> {
    fn as_playlist(&self) -> &Playlist {
        self
    }
}
impl AsPlaylist for &Arc<Playlist> {
    fn as_playlist(&self) -> &Playlist {
        self
    }
}
impl AsPlaylist for &Playlist {
    fn as_playlist(&self) -> &Playlist {
        self
    }
}

pub trait AsGenre {
    fn as_genre(&self) -> &Genre;
}

impl AsGenre for Arc<Genre> {
    fn as_genre(&self) -> &Genre {
        self
    }
}

impl AsGenre for &Arc<Genre> {
    fn as_genre(&self) -> &Genre {
        self
    }
}

impl AsGenre for &Genre {
    fn as_genre(&self) -> &Genre {
        self
    }
}

// TEST: Check if import works correctly
/// Loads an M3U8 playlist, returning `Ok(None)` for files that are not media playlists.
///
/// The `#EXTM3U` sniff keeps a genuinely broken playlist (a real parse failure)
/// distinguishable from an arbitrary non-playlist file, which callers fall back to their
/// single-track path for.
pub(crate) fn tracks_from_m3u8(path: &Path) -> Result<Option<Vec<PathBuf>>, Error> {
    trace!("Loading an M3U8 playlist from {path:?}");
    let data = match read(path) {
        Ok(data) => data,
        Err(e) => {
            let e = Error::PlaylistReadFailed(e.to_string());
            error!("{e}");
            return Err(e);
        }
    };
    let content = String::from_utf8_lossy(&data);
    if !content.trim_start().starts_with("#EXTM3U") {
        return Ok(None);
    }
    match m3u8_rs::parser::parse_media_playlist(&content) {
        Ok((_, pl)) => {
            let base_path = path.parent().unwrap_or(Path::new("./"));
            let track_paths: Vec<_> = pl
                .segments
                .into_iter()
                .map(|s| {
                    let mut path = PathBuf::from(base_path);
                    path.push(s.uri.components());
                    path
                })
                .collect();
            Ok(Some(track_paths))
        }
        Err(e) => {
            let e = Error::PlaylistParseFailed(e.to_string());
            error!("{e}");
            Err(e)
        }
    }
}

pub(crate) fn library_file(mut data_dir: PathBuf) -> PathBuf {
    data_dir.push("library");
    data_dir
}

/// Serializes the library state into a save job for either save path.
fn library_save_job(lib: LibraryState, data_dir: PathBuf) -> bg_atomic_writer::SaveJob {
    let stored = LibraryStateStored::from(lib);

    let mut bytes = Vec::new();
    stored.serialize(&mut Serializer::new(&mut bytes)).unwrap();

    bg_atomic_writer::SaveJob {
        path: library_file(data_dir),
        bytes,
    }
}

/// Queue the library state for the background saver.
pub(crate) fn save_library(
    persistence: &AtomicWriter,
    lib: LibraryState,
    data_dir: PathBuf,
) -> Result<(), Error> {
    trace!("Saving the library state");
    persistence.schedule_write(library_save_job(lib, data_dir));
    Ok(())
}
