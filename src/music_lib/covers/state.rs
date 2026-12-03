use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    fs::{File, create_dir_all},
    io::{Cursor, Read},
    path::PathBuf,
    sync::{Arc, RwLock},
    time::Instant,
};

use image::{DynamicImage, ImageBuffer, ImageReader, Rgb, imageops::resize};
use log::{error, info, trace, warn};

use crate::{
    event_pipeline::EventPipeline,
    music_lib::{
        Library, Playlist, Track, TrackId,
        covers::{
            CacheStem, Config, ConfigCells, Cover, CoverCache, CoverId, DispatchHandle, Error,
            Event, Task, TaskKey, access_day,
            accessor::{CoverKey, DerivedCoverKey},
            encode_cover_to_path, get_cache_dir, load_recency, needs_resize,
            pick_front_cover_or_replacement,
        },
        indexer::{get_primary_tag, read_track_tag},
    },
    persistence,
};

pub(crate) struct CoverState {
    pub config: ConfigCells,
    library: Arc<Library>,
    events: EventPipeline,
    track_cover_cache_dir: PathBuf,
    track_thumbnail_cache_dir: PathBuf,
    playlist_cover_cache_dir: PathBuf,
    playlist_thumbnail_cache_dir: PathBuf,
    /// This isn't like the [`PLAYLIST_COVER_AVAILABILITY`] value, where we just store playlist names
    /// that have available covers, because tracks can have the same cover images. Those are saved based
    /// on the **image hash**, not the [`TrackId`] to avoid duplication.
    track_cover_lookup_table: RwLock<HashMap<TrackId, CoverId>>,
    /// Errors that have a chance at resolving when re-running the task at a later time.
    ///
    /// Stored with an [`Instant`] of when the task was last retried. When the queue thread receives a
    /// task that has resulted in a transient error before, it first checks whether it was last ran
    /// before the [`TRANSIENT_ERROR_COOLDOWN`]. Tasks that have a more recent timestamp are filtered
    /// out.
    pub(crate) transient_errors: RwLock<HashMap<TaskKey, Instant>>,
    /// List of tasks that error out with permanent errors, that are extremely unlikely resolved by
    /// retrying the task. Those are to be filtered out from the task queue until the cache is purged.
    pub(crate) permanent_errors: RwLock<HashSet<TaskKey>>,
    playlist_cover_availablility: RwLock<HashSet<String>>,
    playlist_cover_mirror: RwLock<HashMap<String, CoverId>>,
    cached_cover_paths: RwLock<HashMap<CoverKey, Cover>>,
    /// Memoizes the chosen cover for derived views (albums, artists, genres): the most common cover
    /// among the members' extracted covers, computed once on first eligible fetch and then served
    /// from this table. Keyed by the view's identity (title/name) since those merge by title/name.
    derived_cover_choices: RwLock<HashMap<DerivedCoverKey, CoverKey>>,
    /// Where the served-cover recency table is persisted (path -> access day).
    pub(crate) recency_path: PathBuf,
}

impl CoverState {
    /// How many unextracted member tracks one derived fetch seeds for extraction. Small on
    /// purpose: every landing member cover emits a `CoverExtracted` burst that re-runs pending
    /// fetches and seeds the next batch, and the dispatcher's dedupe collapses overlaps. Must stay
    /// bounded until the pending-extraction queue cap limits total queue growth.
    const DERIVED_SEED_BATCH: usize = 4;

    pub fn try_new(
        config: Config,
        cache_dir: PathBuf,
        library: Arc<Library>,
        events: EventPipeline,
    ) -> Result<Self, Error> {
        let recency_path = cache_dir.join("cover_recency.json");
        let track_cover_cache_dir =
            get_cache_dir(cache_dir.clone(), &["covers", "tracks", "hires"])?;
        let track_thumbnail_cache_dir =
            get_cache_dir(cache_dir.clone(), &["thumbnails", "tracks", "hires"])?;
        let playlist_cover_cache_dir =
            get_cache_dir(cache_dir.clone(), &["covers", "playlists", "hires"])?;
        let playlist_thumbnail_cache_dir =
            get_cache_dir(cache_dir, &["thumbnails", "playlists", "hires"])?;

        Ok(Self {
            config: ConfigCells::new(config),
            library,
            events,
            track_cover_cache_dir,
            track_thumbnail_cache_dir,
            playlist_cover_cache_dir,
            playlist_thumbnail_cache_dir,
            recency_path,
            track_cover_lookup_table: RwLock::new(HashMap::new()),
            transient_errors: RwLock::new(HashMap::new()),
            permanent_errors: RwLock::new(HashSet::new()),
            playlist_cover_availablility: RwLock::new(HashSet::new()),
            playlist_cover_mirror: RwLock::new(HashMap::new()),
            cached_cover_paths: RwLock::new(HashMap::new()),
            derived_cover_choices: RwLock::new(HashMap::new()),
        })
    }

    /// Clears every cached cover file and resets all cover state: the availability/lookup tables, the
    /// playlist mirror, the derived-view choices, and the error/cooldown tables. Notifies the frontend
    /// through [`Event::CoverCachePurged`].
    pub fn purge(&self) {
        *self.track_cover_lookup_table.write().unwrap() = HashMap::new();
        *self.cached_cover_paths.write().unwrap() = HashMap::new();
        *self.playlist_cover_availablility.write().unwrap() = HashSet::new();
        *self.playlist_cover_mirror.write().unwrap() = HashMap::new();
        *self.transient_errors.write().unwrap() = HashMap::new();
        *self.permanent_errors.write().unwrap() = HashSet::new();
        *self.derived_cover_choices.write().unwrap() = HashMap::new();

        // The directories hold the extracted files and the `.tmp` residue from interrupted writes;
        // removing them whole and recreating is simpler than walking their contents.
        for (dir, label) in [
            (&self.track_cover_cache_dir, "track covers"),
            (&self.track_thumbnail_cache_dir, "track thumbnails"),
            (&self.playlist_cover_cache_dir, "playlist covers"),
            (&self.playlist_thumbnail_cache_dir, "playlist thumbnails"),
        ] {
            if let Err(e) = std::fs::remove_dir_all(dir)
                && e.kind() != std::io::ErrorKind::NotFound
            {
                error!("Couldn't remove the {label} cache dir at {dir:?}: {e}");
                continue;
            }

            if let Err(e) = create_dir_all(dir) {
                error!("Couldn't recreate the {label} cache dir at {dir:?}: {e}");
            }
        }

        self.events.emit(Event::CoverCachePurged);
    }

    pub fn task_finished(&self, key: TaskKey) {
        if self.transient_errors.read().unwrap().contains_key(&key) {
            trace!("Removing task {key:?} from the transient error table - the task has succeeded");
            self.transient_errors.write().unwrap().remove(&key);
        }
    }

    pub fn transient_error(&self, key: TaskKey, timestamp: Instant) {
        trace!(
            "Task {key:?} resulted in a transient error, can be retried in {:?}",
            CoverCache::TRANSIENT_ERROR_COOLDOWN
        );
        self.transient_errors
            .write()
            .unwrap()
            .insert(key, timestamp);
    }

    pub fn permanent_error(&self, key: TaskKey) {
        trace!(
            "Task {key:?} resulted in a permanent error, will not be retried until the cache is purged"
        );
        self.permanent_errors.write().unwrap().insert(key);
    }

    pub fn run_playlist_cover_extraction_thread(
        &self,
        dispatch: DispatchHandle,
        playlist: Arc<Playlist>,
    ) {
        trace!("Caching cover image for playlist \"{}\"", playlist.name);
        let task_key = TaskKey::Playlist(playlist.name.clone().into_string());

        let cover_path = self.playlist_cover_path(&playlist.name);
        let thumbnail_path = self.playlist_thumbnail_path(&playlist.name);

        let (unique_covers, unextracted) = self.classify_playlist_tracks(&playlist.tracks);

        // The files from a previous tile are only "already present" if the playlist still warrants one:
        // a since-modified playlist must not re-validate its old cover state.
        if unique_covers.len() >= 4 && cover_path.is_file() && thumbnail_path.is_file() {
            trace!(
                "The cover images for playlist \"{}\" are already present in the cache",
                playlist.name
            );
            self.playlist_cover_availablility
                .write()
                .unwrap()
                .insert(playlist.name.clone().into_string());
            dispatch.task_completed(task_key, self.events.clone());
            return;
        }

        // We need 4 distinct covers to tile. Otherwise:
        // - still-unextracted members are seeded (however few remain) and the task yields its slot
        //   silently; the next frontend refetch re-runs it with a fresh playlist snapshot;
        // - with every member processed (extracted or permanently failed) but fewer than 4 distinct
        //   covers, the playlist mirrors the deterministic lowest extracted cover;
        // - with nothing to serve at all the task yields as well - the playlist is mutable, so a
        //   refetch of its modified form converges later. Going permanent would pin today's member
        //   set until a purge.
        if unique_covers.len() < 4 {
            // A tile entry left over from a larger previous member set is stale now.
            self.playlist_cover_availablility
                .write()
                .unwrap()
                .remove(&*playlist.name);

            let remaining = 4usize - unique_covers.len();
            let candidates = select_distinct_candidates(&unextracted, remaining);

            if candidates.is_empty() {
                match unique_covers.iter().min() {
                    Some(lowest_cover) => {
                        trace!(
                            "Playlist \"{}\" has < 4 distinct covers - mirroring cover {lowest_cover:?}",
                            playlist.name
                        );
                        self.playlist_cover_availablility
                            .write()
                            .unwrap()
                            .remove(&*playlist.name);
                        self.playlist_cover_mirror
                            .write()
                            .unwrap()
                            .insert(playlist.name.clone().into_string(), *lowest_cover);
                        dispatch.task_completed(task_key, self.events.clone());
                    }
                    None => {
                        trace!(
                            "Playlist \"{}\" has no cover to serve yet - re-checking on new extractions",
                            playlist.name
                        );
                        dispatch.task_yield(Task::Playlist(playlist.clone()));
                    }
                }
                return;
            }

            for track in candidates {
                dispatch.schedule_task(Task::Track(track.clone()));
            }
            dispatch.task_yield(Task::Playlist(playlist.clone()));
            return;
        }

        let mut image_buffers = Vec::with_capacity(4);
        for cover_id in unique_covers {
            let path = self.track_cover_path(cover_id);

            let mut read_handle = match File::open(path) {
                Ok(handle) => handle,
                Err(e) => {
                    warn!("Couldn't open the cached cover image for read: {e}");
                    continue;
                }
            };

            let mut data = Vec::new();
            if let Err(e) = read_handle.read_to_end(&mut data) {
                warn!("Couldn't read the cached cover image: {e}");
                continue;
            }

            match ImageReader::new(Cursor::new(data)).with_guessed_format() {
                Ok(image) => match image.decode() {
                    Ok(i) => image_buffers.push(i),
                    Err(e) => {
                        warn!("Couldn't decode image data: {e}");
                        continue;
                    }
                },
                Err(e) => {
                    warn!("Couldn't guess the image format: {e}");
                    continue;
                }
            };

            if image_buffers.len() == 4 {
                break;
            }
        }

        // Source covers vary in resolution and aspect ratio, so normalize every tile to the same square
        // before compositing.
        let tile_side = image_buffers
            .iter()
            .map(|image| image.width().max(image.height()))
            .max()
            .unwrap_or(1);

        let normalized: Vec<ImageBuffer<Rgb<u8>, Vec<u8>>> = image_buffers
            .iter()
            .map(|image| {
                let (width, height) = (image.width(), image.height());
                let square = if width >= height {
                    image.crop_imm((width - height) / 2, 0, height, height)
                } else {
                    image.crop_imm(0, (height - width) / 2, width, width)
                };
                square
                    .resize_exact(tile_side, tile_side, self.config.filter())
                    .to_rgb8()
            })
            .collect();

        if normalized.len() != 4 {
            info!("Couldn't load 4 unique cover images, aborting");
            dispatch.task_failed_transient(task_key.clone());
            return;
        }

        let tile = tile_2x2([
            &normalized[0],
            &normalized[1],
            &normalized[2],
            &normalized[3],
        ]);
        let tile = DynamicImage::from(tile);

        let image_filter = self.config.filter();
        let cover = if let Some(res) = self.config.cover_resolution().maximum_resolution()
            && needs_resize(&tile, res)
        {
            resize(&tile, res, res, image_filter).into()
        } else {
            tile.clone()
        };

        let thumbnail_resolution = self.config.thumbnail_resolution().get();
        let thumbnail: DynamicImage = resize(
            &tile,
            thumbnail_resolution,
            thumbnail_resolution,
            image_filter,
        )
        .into();

        let image_format = self.config.format();
        let cover_written = match encode_cover_to_path(&cover, &cover_path, image_format) {
            Ok(()) => true,
            Err(e) => {
                warn!("Couldn't write the cover to {cover_path:?}: {e}");
                false
            }
        };

        let thumbnail_written =
            match encode_cover_to_path(&thumbnail, &thumbnail_path, image_format) {
                Ok(()) => true,
                Err(e) => {
                    warn!("Couldn't write the thumbnail to {thumbnail_path:?}: {e}");
                    false
                }
            };

        if cover_written && thumbnail_written {
            self.playlist_cover_availablility
                .write()
                .unwrap()
                .insert(playlist.name.clone().into_string());
            dispatch.task_completed(task_key, self.events.clone());
        } else {
            dispatch.task_failed_transient(task_key);
        }
    }

    pub fn run_track_cover_extraction_thread(&self, dispatch: DispatchHandle, track: Arc<Track>) {
        let track_id = track.track_id();
        let task_key = TaskKey::Track(track_id);

        if let Some(cover_id) = self
            .track_cover_lookup_table
            .read()
            .unwrap()
            .get(&track_id)
            .copied()
        {
            if self.track_cover_cached(cover_id) {
                trace!("Cover already cached for {track_id:?} - skipping");
                dispatch.task_completed(task_key, self.events.clone());
                return;
            }
            trace!("Cover files for {track_id:?} are missing - re-extracting");
        }

        trace!("Caching cover image for {:?}", track_id);

        let tagged_file = match read_track_tag(&track.path) {
            Ok(file) => file,
            Err(e) => {
                error!("Couldn't cache the track cover: {e}");
                dispatch.task_failed_transient(task_key);
                return;
            }
        };

        let tag = match get_primary_tag(tagged_file) {
            Ok(tag) => tag,
            Err(e) => {
                error!("Couldn't cache the track cover: {e}");
                dispatch.task_failed_permanent(task_key);
                return;
            }
        };

        let image = match pick_front_cover_or_replacement(tag.pictures()) {
            Some(pic) => pic,
            None => {
                info!("The track {track_id:?} doesn't contain any images");
                dispatch.task_failed_permanent(task_key);
                return;
            }
        };

        let image_data = image.data();
        let cover_id = CoverId(xxhash_rust::xxh3::xxh3_64(image_data));

        let cover_path = self.track_cover_path(cover_id);
        let thumbnail_path = self.track_thumbnail_path(cover_id);

        if cover_path.is_file() && thumbnail_path.is_file() {
            trace!(
                "Both thumbnail and cover images cached for {track_id:?}, adding them to the lookup table"
            );
            self.track_cover_lookup_table
                .write()
                .unwrap()
                .insert(track_id, cover_id);
            dispatch.task_completed(task_key, self.events.clone());
            return;
        }

        // Decode eagerly: every run writes both files from this one decode, so the pair is
        // always replaced together and can never go half-updated.
        let image = match ImageReader::new(Cursor::new(image_data)).with_guessed_format() {
            Ok(image) => match image.decode() {
                Ok(i) => Some(i),
                Err(e) => {
                    warn!("Couldn't decode image data: {e}");
                    None
                }
            },
            Err(e) => {
                warn!("Couldn't guess the image format: {e}");
                None
            }
        };

        let thumbnail_resolution = self.config.thumbnail_resolution().get();
        let image_filter = self.config.filter();
        let image_format = self.config.format();

        let thumbnail_available = match image.as_ref() {
            Some(image) => {
                let thumbnail: DynamicImage = resize(
                    image,
                    thumbnail_resolution,
                    thumbnail_resolution,
                    image_filter,
                )
                .into();

                match encode_cover_to_path(&thumbnail, &thumbnail_path, image_format) {
                    Ok(()) => true,
                    Err(e) => {
                        warn!("Couldn't write thumbnail to {thumbnail_path:?}: {e}");
                        false
                    }
                }
            }
            None => false,
        };

        let cover_available = match image.as_ref() {
            Some(image) => {
                let cover: DynamicImage = match self.config.cover_resolution().maximum_resolution()
                {
                    Some(maximum) => {
                        if needs_resize(image, maximum) {
                            resize(image, maximum, maximum, image_filter).into()
                        } else {
                            image.clone()
                        }
                    }

                    None => image.clone(),
                };

                match encode_cover_to_path(&cover, &cover_path, image_format) {
                    Ok(()) => true,
                    Err(e) => {
                        warn!("Couldn't write cover to {cover_path:?}: {e}");
                        false
                    }
                }
            }
            None => false,
        };

        if cover_available && thumbnail_available {
            trace!("Cached images for {track_id:?}, adding them to the lookup table");
            self.track_cover_lookup_table
                .write()
                .unwrap()
                .insert(track_id, cover_id);
            dispatch.task_completed(task_key, self.events.clone());
        } else if image.as_ref().is_none() {
            dispatch.task_failed_permanent(task_key);
        } else {
            dispatch.task_failed_transient(task_key);
        }
    }

    /// Reads the availability and error tables once, splitting a playlist's tracks into the distinct
    /// covers among the extracted ones and the tracks still worth seeding. Lookup entries whose files
    /// are missing (e.g. left behind by a purge racing an in-flight extraction) count as unextracted,
    /// so the runner re-seeds and re-extracts them instead of tiling phantom covers. Members with a
    /// permanent error are skipped entirely: re-seeding them would only be dropped at arrival, and
    /// counting them as pending would leave the playlist deferring forever.
    fn classify_playlist_tracks<'a>(
        &self,
        tracks: &'a [Arc<Track>],
    ) -> (HashSet<CoverId>, Vec<&'a Arc<Track>>) {
        let lookup_table = self.track_cover_lookup_table.read().unwrap();
        let permanent_errors = self.permanent_errors.read().unwrap();
        let mut unique_covers: HashSet<CoverId> = HashSet::new();
        let mut unextracted: Vec<&'a Arc<Track>> = Vec::new();
        for track in tracks {
            if permanent_errors.contains(&TaskKey::Track(track.track_id())) {
                continue;
            }
            match lookup_table.get(&track.track_id()) {
                Some(cover_id) => {
                    unique_covers.insert(*cover_id);
                }
                _ => unextracted.push(track),
            }
        }
        (unique_covers, unextracted)
    }

    fn cached_cover_paths(&self, value: &CoverKey) -> Option<Cover> {
        if let Some(cover) = self.cached_cover_paths.read().unwrap().get(value) {
            return Some(cover.clone());
        }

        let cover = match value {
            CoverKey::Track(id) => {
                if let Some(cover_id) = self.lookup_track_cover(id)
                    && self.track_cover_cached(cover_id)
                {
                    Cover::new(
                        self.track_cover_path(cover_id),
                        self.track_thumbnail_path(cover_id),
                    )
                } else {
                    return None;
                }
            }
            CoverKey::Playlist(_) => {
                return None;
            }
        };

        self.cached_cover_paths
            .write()
            .unwrap()
            .insert(value.clone(), cover.clone());
        Some(cover)
    }

    pub fn lookup_track_cover(&self, track_id: &TrackId) -> Option<CoverId> {
        self.track_cover_lookup_table
            .read()
            .unwrap()
            .get(track_id)
            .copied()
    }

    pub(crate) fn fetch_cover(&self, dispatch: DispatchHandle, key: CoverKey) -> Option<Cover> {
        if let Some(cover) = self.cached_cover_paths(&key) {
            return Some(cover.clone());
        }

        match key {
            CoverKey::Track(id) => {
                if let Some(cover_id) = self.lookup_track_cover(&id)
                    && self.track_cover_cached(cover_id)
                {
                    Some(self.track_cover(cover_id))
                } else {
                    let track = match self.library.find_track_by_id(id) {
                        Ok(result) => {
                            if let Some(track) = result {
                                track
                            } else {
                                error!(
                                    "The requested track {id:?} is not registered in the music library"
                                );
                                return None;
                            }
                        }
                        Err(e) => {
                            error!("Could not get the requested track {id:?}: {e}");
                            return None;
                        }
                    };

                    dispatch.schedule_task(Task::Track(track));

                    None
                }
            }
            CoverKey::Playlist(name) => {
                let playlist = match self.library.find_playlist_by_name(&name) {
                    Ok(result) => {
                        if let Some(playlist) = result {
                            playlist
                        } else {
                            error!(
                                "The requested playlist \"{name}\" is not registered in the music library"
                            );
                            return None;
                        }
                    }
                    Err(e) => {
                        error!("Could not get the requested playlist \"{name}\": {e}");
                        return None;
                    }
                };

                let (distinct_covers, pending) = self.classify_playlist_tracks(&playlist.tracks);
                let has_pending_members = !pending.is_empty();

                if distinct_covers.len() >= 4 {
                    // A tile is the correct state; a mirrored entry is superseded by it.
                    self.playlist_cover_mirror.write().unwrap().remove(&name);

                    if self
                        .playlist_cover_availablility
                        .read()
                        .unwrap()
                        .contains(&name)
                        && self.playlist_cover_cached(&name)
                    {
                        return Some(self.playlist_cover(&name));
                    }

                    dispatch.schedule_task(Task::Playlist(playlist));
                    return None;
                }

                match distinct_covers.iter().min() {
                    Some(lowest_cover) => {
                        // Retire a tile left over from a larger previous member set in any case.
                        self.playlist_cover_availablility
                            .write()
                            .unwrap()
                            .remove(&name);

                        if has_pending_members {
                            // Keep the item pending until every member is processed: serving the
                            // mirror now would resolve it on the frontend side, and its refetches
                            // would stop - no tile would ever form once the remaining covers land.
                            // The scheduled task seeds the pending members and yields silently.
                            dispatch.schedule_task(Task::Playlist(playlist));
                            return None;
                        }

                        // All members are processed but fewer than 4 distinct covers exist: mirror
                        // the deterministic lowest cover. This is the terminal mirror state - it
                        // upgrades only through the revalidation when members change.
                        self.playlist_cover_mirror
                            .write()
                            .unwrap()
                            .insert(name.clone(), *lowest_cover);
                        Some(self.track_cover(*lowest_cover))
                    }
                    None => {
                        // The playlist cannot produce a cover right now: clear the stale state.
                        self.playlist_cover_availablility
                            .write()
                            .unwrap()
                            .remove(&name);
                        self.playlist_cover_mirror.write().unwrap().remove(&name);
                        if has_pending_members {
                            dispatch.schedule_task(Task::Playlist(playlist));
                        }
                        None
                    }
                }
            }
        }
    }

    /// Resolves the memoized (or, on first eligible fetch, freshly computed) cover for a derived
    /// view: the most common cover among the members' extracted ones. Member tracks sharing the
    /// same image count separately, matching the old `commonest_cover` behavior; ties resolve to
    /// the lowest cover id so the choice is deterministic across runs. While no member cover has
    /// been extracted yet, each fetch seeds a bounded batch of member-track extraction tasks, and
    /// a later `CoverExtracted` burst re-runs the fetch.
    pub fn fetch_derived_cover(
        &self,
        dispatch: DispatchHandle,
        key: DerivedCoverKey,
        member_tracks: &[Arc<Track>],
    ) -> Option<CoverKey> {
        if let Some(key) = self.derived_cover_choices.read().unwrap().get(&key) {
            return Some(key.clone());
        }

        let mut counts: HashMap<CoverId, (usize, TrackId)> =
            HashMap::with_capacity(member_tracks.len());
        let mut unextracted: Vec<&Arc<Track>> = Vec::new();
        for track in member_tracks {
            let track_id = track.track_id();
            if let Some(cover_id) = self.lookup_track_cover(&track_id)
                && self.track_cover_cached(cover_id)
            {
                counts
                    .entry(cover_id)
                    .and_modify(|(votes, best)| {
                        *votes += 1;
                        if track_id < *best {
                            *best = track_id;
                        }
                    })
                    .or_insert((1, track_id));
            } else {
                unextracted.push(track)
            }
        }

        let Some((_, (_, track_id))) = counts
            .into_iter()
            .max_by_key(|(cover_id, (votes, _))| (*votes, Reverse(*cover_id)))
        else {
            for track in select_distinct_candidates(&unextracted, Self::DERIVED_SEED_BATCH) {
                dispatch.schedule_task(Task::Track(track.clone()));
            }
            return None;
        };

        self.derived_cover_choices
            .write()
            .unwrap()
            .insert(key, CoverKey::Track(track_id));
        Some(CoverKey::Track(track_id))
    }

    /// Whether both files for `cover_id` are present on disk.
    fn track_cover_cached(&self, cover_id: CoverId) -> bool {
        self.track_cover_path(cover_id).is_file() && self.track_thumbnail_path(cover_id).is_file()
    }

    /// Whether the playlist's tile files are present on disk.
    fn playlist_cover_cached(&self, name: &str) -> bool {
        self.playlist_cover_path(name).is_file() && self.playlist_thumbnail_path(name).is_file()
    }

    // The resolution is embedded in the cover path so that frontends don't show old covers from
    // cache. Most UI toolkits do cache images not loaded from memory.
    fn track_cover_path(&self, cover_id: CoverId) -> PathBuf {
        let resolution = self
            .config
            .cover_resolution()
            .maximum_resolution()
            .map(|r| r.to_string())
            .unwrap_or("original".to_string());
        let format = self.config.format();
        let extension = format.extension();
        let mut path = self.track_cover_cache_dir.clone();
        path.push(format!("{}-{resolution}.{extension}", cover_id.0));
        path
    }

    fn track_thumbnail_path(&self, cover_id: CoverId) -> PathBuf {
        let format = self.config.format();
        let extension = format.extension();
        let resolution = self.config.thumbnail_resolution();
        let mut path = self.track_thumbnail_cache_dir.clone();
        path.push(format!("{}-{resolution}.{extension}", cover_id.0));
        path
    }

    // The resolution is embedded in the cover path so that frontends don't show old covers from
    // cache. Most UI toolkits do cache images not loaded from memory.
    fn playlist_cover_path(&self, name: &str) -> PathBuf {
        let hash = xxhash_rust::xxh3::xxh3_64(name.as_bytes());

        let resolution = self
            .config
            .cover_resolution()
            .maximum_resolution()
            .map(|r| r.to_string())
            .unwrap_or("original".to_string());
        let format = self.config.format();
        let extension = format.extension();
        let mut path = self.playlist_cover_cache_dir.clone();
        path.push(format!("{hash}-{resolution}.{extension}"));
        path
    }

    fn playlist_thumbnail_path(&self, name: &str) -> PathBuf {
        let hash = xxhash_rust::xxh3::xxh3_64(name.as_bytes());

        let format = self.config.format();
        let extension = format.extension();
        let resolution = self.config.thumbnail_resolution();
        let mut path = self.playlist_thumbnail_cache_dir.clone();
        path.push(format!("{hash}-{resolution}.{extension}"));
        path
    }

    fn track_cover(&self, cover_id: CoverId) -> Cover {
        Cover {
            cover: self.track_cover_path(cover_id),
            thumbnail: self.track_thumbnail_path(cover_id),
        }
    }

    fn playlist_cover(&self, name: &str) -> Cover {
        Cover {
            cover: self.playlist_cover_path(name),
            thumbnail: self.playlist_thumbnail_path(name),
        }
    }

    /// The maximum amount of time a cover is kept in cache, in days.
    ///
    /// Covers that were accessed before this period are removed from cache on backend shutdown.
    const COVER_RETENTION_DAYS: u32 = 30;

    /// Removes cover files that are stale for the current output config.
    ///
    /// Two kinds of staleness: names no output config could derive, and files whose [`CacheStem`]
    /// entry in the recency table is older than [`COVER_RETENTION_DAYS`]. Files without a recency
    /// entry are kept - absence of history is not evidence of age.
    pub(super) fn sweep_stale_covers(&self) {
        let cover_resolution = self
            .config
            .cover_resolution()
            .maximum_resolution()
            .map(|r| r.to_string())
            .unwrap_or_else(|| "original".to_string());
        let thumbnail_resolution = self.config.thumbnail_resolution().to_string();
        let format = self.config.format();
        let extension = format.extension();

        let table = load_recency(&self.recency_path);
        let today = access_day();

        fn remove_logged(path: PathBuf, removed: &mut usize) {
            match std::fs::remove_file(&path) {
                Ok(()) => *removed += 1,
                Err(e) => warn!("Couldn't remove the stale cover {}: {e}", path.display()),
            }
        }

        let mut removed = 0usize;
        for (dir, expected_resolution) in [
            (&self.track_cover_cache_dir, cover_resolution.as_str()),
            (&self.playlist_cover_cache_dir, cover_resolution.as_str()),
            (
                &self.track_thumbnail_cache_dir,
                thumbnail_resolution.as_str(),
            ),
            (
                &self.playlist_thumbnail_cache_dir,
                thumbnail_resolution.as_str(),
            ),
        ] {
            let entries = match std::fs::read_dir(dir) {
                Ok(entries) => entries,
                Err(e) => {
                    warn!("Couldn't read the cover cache dir {dir:?} while sweeping: {e}");
                    continue;
                }
            };
            for entry in entries.flatten() {
                if !entry.file_type().map(|t| t.is_file()).unwrap_or(false) {
                    continue;
                }
                let file_name = entry.file_name();
                let Some(stem) = cover_name_stem(&file_name, expected_resolution, extension) else {
                    // The current config could never derive this name: remove it.
                    remove_logged(entry.path(), &mut removed);
                    continue;
                };

                let aged = CacheStem::parse(stem)
                    .and_then(|key| table.get(&key))
                    .is_some_and(|&day| today.saturating_sub(day) > Self::COVER_RETENTION_DAYS);
                if aged {
                    remove_logged(entry.path(), &mut removed);
                }
            }
        }

        let table_len = table.len();
        let mut pruned = table;
        pruned.retain(|stem, _| {
            let cover_name = format!("{}-{cover_resolution}.{extension}", stem.0);
            let thumb_name = format!("{}-{thumbnail_resolution}.{extension}", stem.0);
            [
                (&self.track_cover_cache_dir, &cover_name),
                (&self.playlist_cover_cache_dir, &cover_name),
                (&self.track_thumbnail_cache_dir, &thumb_name),
                (&self.playlist_thumbnail_cache_dir, &thumb_name),
            ]
            .iter()
            .any(|(dir, name)| dir.join(name).is_file())
        });
        if pruned.len() != table_len {
            match serde_json::to_vec(&pruned) {
                Ok(bytes) => {
                    if let Err(e) = persistence::write_atomic(&self.recency_path, &bytes) {
                        warn!("Couldn't rewrite the cover recency table: {e}");
                    }
                }
                Err(e) => warn!("Couldn't serialize the pruned cover recency table: {e}"),
            }
        }
        if removed > 0 {
            trace!("Removed {removed} stale cover files at startup");
        }
    }
}

/// The stem of a cover-cache filename that matches the current output config, in the
/// `<digits>-<resolution>.<extension>` shape the path helpers write.
fn cover_name_stem<'a>(
    name: &'a std::ffi::OsStr,
    expected_resolution: &str,
    expected_extension: &str,
) -> Option<&'a str> {
    let name = name.to_str()?;
    let (stem, rest) = name.rsplit_once('-')?;
    let (resolution, extension) = rest.rsplit_once('.')?;
    (!stem.is_empty()
        && stem.bytes().all(|byte| byte.is_ascii_digit())
        && resolution == expected_resolution
        && extension == expected_extension)
        .then_some(stem)
}

fn tile_2x2(tiles: [&ImageBuffer<Rgb<u8>, Vec<u8>>; 4]) -> ImageBuffer<Rgb<u8>, Vec<u8>> {
    let side = tiles[0].width();
    let mut canvas = ImageBuffer::new(side * 2, side * 2);

    for (index, tile) in tiles.iter().enumerate() {
        let x0 = (index as u32 % 2) * side;
        let y0 = (index as u32 / 2) * side;

        for (x, y, pixel) in tile.enumerate_pixels() {
            canvas.put_pixel(x0 + x, y0 + y, *pixel);
        }
    }

    canvas
}

/// Picks at most `count` tracks from the unextracted candidates most likely to yield distinct
/// covers: one per unseen album first (cover repeats are most likely within one album), then
/// unseen titles, then anything left in playlist order. Pure in-memory ranking - no tag I/O.
pub fn select_distinct_candidates<'a>(
    candidates: &[&'a Arc<Track>],
    count: usize,
) -> Vec<&'a Arc<Track>> {
    let mut selected: Vec<&'a Arc<Track>> = Vec::with_capacity(count);
    let mut picked_albums: HashSet<Option<Box<str>>> = HashSet::new();
    for track in candidates {
        if selected.len() == count {
            break;
        }
        if picked_albums.insert(track.album.clone()) {
            selected.push(track);
        }
    }
    let mut picked_titles: HashSet<Option<Box<str>>> = HashSet::new();
    for track in candidates {
        if selected.len() == count {
            break;
        }
        if is_unselected(&selected, track) && picked_titles.insert(track.title.clone()) {
            selected.push(track);
        }
    }
    for track in candidates {
        if selected.len() == count {
            break;
        }
        if is_unselected(&selected, track) {
            selected.push(track);
        }
    }
    selected
}

fn is_unselected(selected: &[&Arc<Track>], candidate: &Arc<Track>) -> bool {
    !selected
        .iter()
        .any(|picked| picked.track_id() == candidate.track_id())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cover_names_are_live_only_under_the_current_config() {
        use std::ffi::OsStr;

        // Matches the current config: stays (and yields its stem for pairing).
        assert_eq!(
            cover_name_stem(OsStr::new("12345-510.png"), "510", "png"),
            Some("12345")
        );
        assert!(cover_name_stem(OsStr::new("999-original.webp"), "original", "webp").is_some());
        // Another resolution or format: orphaned by a settings change.
        assert!(cover_name_stem(OsStr::new("12345-256.png"), "510", "png").is_none());
        assert!(cover_name_stem(OsStr::new("12345-510.jpg"), "510", "png").is_none());
        // Legacy un-baked names and junk: never reachable under this config.
        assert!(cover_name_stem(OsStr::new("12345.png"), "510", "png").is_none());
        assert!(cover_name_stem(OsStr::new("cover.jpg"), "510", "png").is_none());
        assert!(cover_name_stem(OsStr::new(""), "510", "png").is_none());
        // Interrupted-write residue.
        assert!(
            cover_name_stem(OsStr::new("12345-510.png.ThreadId(3).tmp"), "510", "png").is_none()
        );
    }
}
