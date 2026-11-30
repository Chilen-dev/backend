//! Lazy cover caching: extraction is driven by consumer requests, never done ahead of time.
//!
//! A fetch through [`CoverAccessor`] resolves immediately when the cover is already cached, and
//! otherwise enqueues a background extraction and returns `None`. When an extraction lands, a
//! [`Event::CoverExtracted`] reaches the frontend through the event pipeline.
//!
//! # Consumer contract
//!
//! The event carries no payload - it's a coarse nudge, and the frontend is the driver of all
//! re-runs. In exchange for the lazy model, the frontend must:
//!
//! - **refetch all pending covers on every [`Event::CoverExtracted`]**, including items whose
//!   earlier fetch returned `None` - the re-request is what schedules their (re-)extraction.
//!   Some tasks end without any frontend-visible event at all: playlist passes whose member tracks
//!   were just seeded, or playlists that currently have nothing to serve (mutable objects
//!   re-checked on the next refetch of their modified form). Their only re-run path is the next
//!   refetch, which arrives through the public fetch API with a fresh playlist snapshot.
//! - never derive cache paths itself - cover files are content-addressed and resolve through
//!   [`CoverHandle`] only.
//!
//! Without the refetch-on-burst behavior, silently-ended tasks stall with no backend-side recovery;
//! this dependency is load-bearing by design.

mod accessor;
pub(crate) mod config;
mod playlist;

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Debug;
use std::fs::File;
use std::io::Cursor;
use std::sync::mpsc::Receiver;
use std::sync::{Arc, RwLock, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use std::{
    fs::create_dir_all,
    path::{Path, PathBuf},
    sync::LazyLock,
};

use image::imageops::resize;
use image::{DynamicImage, ImageReader};
use lofty::picture::{Picture, PictureType};
use log::{error, info, trace, warn};

pub use accessor::CoverAccessor;
pub use config::*;

use crate::event_pipeline;
use crate::indexer::{get_primary_tag, read_track_tag};
use crate::music_lib::covers::playlist::{
    PLAYLIST_COVER_AVAILABILITY, PLAYLIST_COVER_MIRROR, playlist_cover_path,
    playlist_thumbnail_path, run_playlist_cover_extraction_thread,
};
use crate::music_lib::{
    CACHE_DIR, Playlist, Track, TrackId, find_playlist_by_name, find_track_by_id,
};
use crate::utils::init_dir;

/// Event related to cover image extraction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Event {
    /// A cover image has been extracted.
    ///
    /// This variant doesn't hold any data on purpose - it's supposed to be a nudge for the frontend
    /// to refetch the cover images or whatever it needs to do.
    CoverExtracted,
    /// The cover cache has been cleared.
    ///
    /// Same as with [`Event::CoverExtracted`], it's just a nudge for the frontend to react to.
    CoverCachePurged,
}

/// The item for which the cover has to be extracted.
#[derive(Clone, PartialEq, Eq, Hash)]
enum Task {
    /// Track covers are also used for [albums](Album), [artists](Artist), and [genres](Genre).
    Track(Arc<Track>),
    /// Playlists can have different, tiled covers, so they're separate.
    Playlist(Arc<Playlist>),
}

impl Debug for Task {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Task::Track(track) => {
                write!(f, "Task::Track({:?})", track.track_id())
            }
            Task::Playlist(playlist) => {
                write!(f, "Task::Playlist(\"{}\")", playlist.name)
            }
        }
    }
}

impl Task {
    fn key(&self) -> TaskKey {
        match self {
            Task::Track(track) => TaskKey::Track(track.track_id()),
            Task::Playlist(playlist) => TaskKey::Playlist(playlist.name.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum DispatcherEvent {
    /// Query a new task to perform.
    Task(Task),
    /// An extraction thread has finished.
    Finished(TaskKey),
    /// The task resulted in a transient error that can be retried at a later time.
    TransientError {
        key: TaskKey,
        timestamp: Instant,
    },
    /// The task resulted in a permanent error and should not be retried until the cache has been
    /// purged.
    PermanentError(TaskKey),
    CachePurgeRequested,
}

/// Used to track running tasks by the manager thread.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum TaskKey {
    Track(TrackId),
    Playlist(String),
}

/// Performs common actions after a cover image has been cached.
///
/// Releases the task's key in the extraction dispatcher and notifies the frontend through the
/// event pipeline. Every extraction thread exit path must call this, or the dispatcher's
/// in-flight accounting starves.
fn task_completed(key: TaskKey) {
    let _ = TASK_DISPATCHER.send(DispatcherEvent::Finished(key));
    event_pipeline::emit(crate::Event::Covers(Event::CoverExtracted));
}

/// Marks the task as transiently failed so it can be re-run after a cooldown.
fn task_failed_transient(key: TaskKey) {
    let _ = TASK_DISPATCHER.send(DispatcherEvent::TransientError {
        key,
        timestamp: Instant::now(),
    });
}

/// Marks the task as failed permanently - no further re-runs will be attempted until a cache purge.
fn task_failed_permanent(key: TaskKey) {
    let _ = TASK_DISPATCHER.send(DispatcherEvent::PermanentError(key));
}

/// Releases the task's key without a `CoverExtracted` burst: the pass ended with no observable
/// change (member tracks were seeded, or the playlist currently has nothing to serve).
///
/// No dispatcher-side re-trigger on purpose - the frontend is the driver: it refetches pending
/// covers on the next burst, and the re-run arrives through [`fetch_cover`] with a fresh playlist
/// snapshot. A dispatcher re-run would reuse the stale `Arc` captured at seeding time instead.
fn task_yield(task: Task) {
    let _ = TASK_DISPATCHER.send(DispatcherEvent::Finished(task.key()));
}

fn run_track_cover_extraction_thread(track: Arc<Track>) {
    let track_id = track.track_id();
    let task_key = TaskKey::Track(track_id);

    if let Some(cover_id) = TRACK_COVER_LOOKUP_TABLE
        .read()
        .unwrap()
        .get(&track_id)
        .copied()
    {
        if track_cover_cached(cover_id) {
            trace!("Cover already cached for {track_id:?} - skipping");
            task_completed(task_key);
            return;
        }
        trace!("Cover files for {track_id:?} are missing - re-extracting");
    }

    trace!("Caching cover image for {:?}", track_id);

    let tagged_file = match read_track_tag(&track.path) {
        Ok(file) => file,
        Err(e) => {
            error!("Couldn't cache the track cover: {e}");
            task_failed_transient(task_key);
            return;
        }
    };

    let tag = match get_primary_tag(tagged_file) {
        Ok(tag) => tag,
        Err(e) => {
            error!("Couldn't cache the track cover: {e}");
            task_failed_permanent(task_key);
            return;
        }
    };

    let image = match pick_front_cover_or_replacement(tag.pictures()) {
        Some(pic) => pic,
        None => {
            info!("The track {track_id:?} doesn't contain any images");
            task_failed_permanent(task_key);
            return;
        }
    };

    let image_data = image.data();
    let cover_id = CoverId(xxhash_rust::xxh3::xxh3_64(image_data));

    let thumbnail_path = track_thumbnail_path(cover_id);
    let cover_path = track_cover_path(cover_id);

    let thumbnail_needs_caching = thumbnail_path
        .as_ref()
        .map(|p| !p.is_file())
        .unwrap_or_default();
    let cover_needs_caching = cover_path
        .as_ref()
        .map(|p| !p.is_file())
        .unwrap_or_default();

    if !thumbnail_needs_caching && !cover_needs_caching {
        trace!(
            "Both thumbnail and cover images cached for {track_id:?}, adding them to the lookup table"
        );
        TRACK_COVER_LOOKUP_TABLE
            .write()
            .unwrap()
            .insert(track_id, cover_id);
        task_completed(task_key);
        return;
    }

    let image =
        LazyLock::new(
            || match ImageReader::new(Cursor::new(image_data)).with_guessed_format() {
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
            },
        );

    let (cover_resolution, thumbnail_resolution, image_filter, image_format) =
        *LazyLock::new(|| {
            (
                config::cover_resolution(),
                config::thumbnail_resolution(),
                config::cover_filter(),
                config::cover_format(),
            )
        });

    let thumbnail_available = if thumbnail_needs_caching {
        let thumbnail_path = thumbnail_path.as_ref().unwrap();
        match image.as_ref() {
            Some(image) => {
                let thumbnail: DynamicImage = resize(
                    image,
                    thumbnail_resolution.into(),
                    thumbnail_resolution.into(),
                    image_filter,
                )
                .into();

                match encode_cover_to_path(&thumbnail, thumbnail_path, image_format) {
                    Ok(()) => true,
                    Err(e) => {
                        warn!("Couldn't write thumbnail to {thumbnail_path:?}: {e}");
                        false
                    }
                }
            }
            None => false,
        }
    } else {
        true
    };

    let cover_available = if cover_needs_caching {
        let cover_path = cover_path.as_ref().unwrap();
        match image.as_ref() {
            Some(image) => {
                let cover: DynamicImage = match cover_resolution.maximum_resolution() {
                    Some(maximum) => {
                        if needs_resize(image, maximum) {
                            resize(image, maximum, maximum, image_filter).into()
                        } else {
                            image.clone()
                        }
                    }

                    None => image.clone(),
                };

                match encode_cover_to_path(&cover, cover_path, image_format) {
                    Ok(()) => true,
                    Err(e) => {
                        warn!("Couldn't write cover to {cover_path:?}: {e}");
                        false
                    }
                }
            }
            None => false,
        }
    } else {
        true
    };

    if cover_available && thumbnail_available {
        trace!("Cached images for {track_id:?}, adding them to the lookup table");
        TRACK_COVER_LOOKUP_TABLE
            .write()
            .unwrap()
            .insert(track_id, cover_id);
        task_completed(task_key);
    } else if image.as_ref().is_none() {
        task_failed_permanent(task_key);
    } else {
        task_failed_transient(task_key);
    }
}

fn run_extraction_thread(task: Task) {
    trace!("Starting extraction thread for {task:?}");

    let key = task.key();
    if TRANSIENT_ERRORS.read().unwrap().contains_key(&key) {
        trace!("Updating the timestamp for transient error entry for {key:?}");
        TRANSIENT_ERRORS
            .write()
            .unwrap()
            .insert(key.clone(), Instant::now());
    }

    // A panicking worker would never send its accounting event: its key would ghost in `active`
    // and a pool slot would leak permanently. Convert the panic into a permanent-error event.
    let completed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match task {
        Task::Track(track) => run_track_cover_extraction_thread(track),
        Task::Playlist(playlist) => run_playlist_cover_extraction_thread(playlist),
    }));

    if completed.is_err() {
        error!("The extraction thread for {key:?} panicked");
        task_failed_permanent(key);
    }
}

pub enum InitError {
    DirectoryInitializationFailed(String),
}

pub(crate) struct CoverCache {
    config: ConfigCells,
    track_cover_lookup_table: RwLock<HashMap<TrackId, CoverId>>,
    transient_errors: RwLock<HashMap<TaskKey, Instant>>,
    permanent_errors: RwLock<HashSet<TaskKey>>,
    task_dispatcher: mpsc::Sender<DispatcherEvent>,
    track_cover_cache_dir: PathBuf,
    track_thumbnail_cache_dir: PathBuf,
    playlist_cover_cache_dir: PathBuf,
    playlist_thumbnail_cache_dir: PathBuf,
}

/// Resolves and creates a cover cache dir below the configured cache dir.
fn get_cache_dir(mut dir: PathBuf, segments: &[&str]) -> Result<PathBuf, String> {
    for segment in segments {
        dir.push(segment);
    }
    init_dir(&dir, false)?;
    Ok(dir)
}

impl CoverCache {
    /// The time that has to be waited before a transient error is retried.
    const TRANSIENT_ERROR_COOLDOWN: Duration = Duration::from_secs(30);

    /// The maximum number of queued extraction tasks.
    ///
    /// After this threashold is reached, the task queue thread will drop older tasks, prioritizing the
    /// new ones. Already running tasks are untouched, only the queued ones are affected.
    const QUEUED_TASK_COUNT_CAP: usize = 32;

    pub fn try_new(config: Config, cache_dir: PathBuf) -> Result<Self, InitError> {
        let track_cover_cache_dir =
            get_cache_dir(cache_dir.clone(), &["covers", "tracks", "hires"])
                .map_err(InitError::DirectoryInitializationFailed)?;
        let track_thumbnail_cache_dir =
            get_cache_dir(cache_dir.clone(), &["thumbnails", "tracks", "hires"])
                .map_err(InitError::DirectoryInitializationFailed)?;
        let playlist_cover_cache_dir =
            get_cache_dir(cache_dir.clone(), &["covers", "playlists", "hires"])
                .map_err(InitError::DirectoryInitializationFailed)?;
        let playlist_thumbnail_cache_dir =
            get_cache_dir(cache_dir, &["thumbnails", "playlists", "hires"])
                .map_err(InitError::DirectoryInitializationFailed)?;

        Ok(Self {
            config: config.into(),
            track_cover_lookup_table: RwLock::new(HashMap::new()),
            transient_errors: RwLock::new(HashMap::new()),
            permanent_errors: RwLock::new(HashSet::new()),
            task_dispatcher: run_dispatcher(),
            track_cover_cache_dir,
            track_thumbnail_cache_dir,
            playlist_cover_cache_dir,
            playlist_thumbnail_cache_dir,
        })
    }
}

/// This isn't like the [`PLAYLIST_COVER_AVAILABILITY`] value, where we just store playlist names
/// that have available covers, because tracks can have the same cover images. Those are saved based
/// on the **image hash**, not the [`TrackId`] to avoid duplication.
static TRACK_COVER_LOOKUP_TABLE: LazyLock<RwLock<HashMap<TrackId, CoverId>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Errors that have a chance at resolving when re-running the task at a later time.
///
/// Stored with an [`Instant`] of when the task was last retried. When the queue thread receives a
/// task that has resulted in a transient error before, it first checks whether it was last ran
/// before the [`TRANSIENT_ERROR_COOLDOWN`]. Tasks that have a more recent timestamp are filtered
/// out.
static TRANSIENT_ERRORS: LazyLock<RwLock<HashMap<TaskKey, Instant>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// List of tasks that error out with permanent errors, that are extremely unlikely resolved by
/// retrying the task. Those are to be filtered out from the task queue until the cache is purged.
static PERMANENT_ERRORS: LazyLock<RwLock<HashSet<TaskKey>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

fn dispatcher_loop(receiver: Receiver<DispatcherEvent>) {
    let mut queued_tasks: VecDeque<Task> = VecDeque::new();
    let mut running_tasks: HashMap<TaskKey, JoinHandle<()>> = HashMap::new();

    while let Ok(event) = receiver.recv() {
        match event {
            DispatcherEvent::Task(task) => {
                let key = task.key();
                if PERMANENT_ERRORS.read().unwrap().contains(&key) {
                    trace!("Rejecting task {key:?} - it has resulted in a permanent error before");
                    continue;
                }

                if let Some(instant) = TRANSIENT_ERRORS.read().unwrap().get(&key) {
                    let now = Instant::now();
                    if now.duration_since(*instant) < CoverCache::TRANSIENT_ERROR_COOLDOWN {
                        trace!(
                            "Rejecting task {key:?} - it has resulted in a transient error, can be re-run later"
                        );
                        continue;
                    }
                }

                if running_tasks.contains_key(&key)
                    || queued_tasks.iter().any(|queued| queued.key() == key)
                {
                    trace!("Task {key:?} is already queued or running");
                    continue;
                }

                queued_tasks.push_back(task);
                if queued_tasks.len() > CoverCache::QUEUED_TASK_COUNT_CAP
                    && let Some(evicted) = queued_tasks.pop_front()
                {
                    trace!("Evicting queued task {:?} to make room", evicted.key());
                }
            }
            DispatcherEvent::Finished(key) => {
                running_tasks.remove(&key);

                if TRANSIENT_ERRORS.read().unwrap().contains_key(&key) {
                    trace!(
                        "Removing task {key:?} from the transient error table - the task has succeeded"
                    );
                    TRANSIENT_ERRORS.write().unwrap().remove(&key);
                }
            }
            DispatcherEvent::TransientError { key, timestamp } => {
                trace!(
                    "Task {key:?} resulted in a transient error, can be retried in {:?}",
                    CoverCache::TRANSIENT_ERROR_COOLDOWN
                );
                running_tasks.remove(&key);
                TRANSIENT_ERRORS.write().unwrap().insert(key, timestamp);
            }
            DispatcherEvent::PermanentError(key) => {
                trace!(
                    "Task {key:?} resulted in a permanent error, will not be retried until the cache is purged"
                );
                running_tasks.remove(&key);
                PERMANENT_ERRORS.write().unwrap().insert(key);
            }
            DispatcherEvent::CachePurgeRequested => {
                trace!("Cache purge requested, waiting for all extraction threads to finish...");
                for (_, handle) in running_tasks.drain() {
                    let _ = handle.join();
                }

                // Consume the errors here before the purge
                while let Ok(event) = receiver.try_recv() {
                    match event {
                        DispatcherEvent::Task(task) => queued_tasks.push_back(task),
                        DispatcherEvent::CachePurgeRequested => {}
                        DispatcherEvent::Finished(key)
                        | DispatcherEvent::TransientError { key, .. }
                        | DispatcherEvent::PermanentError(key) => {
                            running_tasks.remove(&key);
                        }
                    }
                }
                trace!("All extraction threads have finished, proceeding with the purge");
                purge_cache();
            }
        }

        let max_tasks = config::max_extraction_threads();
        while running_tasks.len() < max_tasks.get()
            && let Some(task) = queued_tasks.pop_back()
        {
            let key = task.key();
            match thread::Builder::new()
                .name("cover_extraction".to_string())
                .spawn(move || run_extraction_thread(task))
            {
                Ok(handle) => {
                    running_tasks.insert(key, handle);
                }
                Err(e) => {
                    error!("Couldn't spawn an extraction thread: {e}");
                }
            }
        }
    }

    error!("Dispatch event sender dropped, aborting");
}

fn run_dispatcher() -> mpsc::Sender<DispatcherEvent> {
    let (sender, receiver) = mpsc::channel::<DispatcherEvent>();

    let _ = thread::Builder::new()
        .name("cover_extractor".to_string())
        .spawn(move || {
            dispatcher_loop(receiver);
        });

    sender
}

static TASK_DISPATCHER: LazyLock<mpsc::Sender<DispatcherEvent>> = LazyLock::new(run_dispatcher);

/// Reads the availability table once, splitting a playlist's tracks into the distinct covers
/// among the extracted ones and the tracks still awaiting extraction.
fn schedule_task(task: Task) {
    let _ = TASK_DISPATCHER.send(DispatcherEvent::Task(task));
}

/// Requests the cache to be purged by the dispatcher.
///
/// The dispatcher waits for all tasks to finish before proceeding with the purge to avoid all sorts
/// of race condition issues.
pub fn request_cache_purge() {
    let _ = TASK_DISPATCHER.send(DispatcherEvent::CachePurgeRequested);
}

/// Clears every cached cover file and resets all cover state: the availability/lookup tables, the
/// playlist mirror, the derived-view choices, and the error/cooldown tables. Notifies the frontend
/// through [`Event::CoverCachePurged`].
fn purge_cache() {
    *TRACK_COVER_LOOKUP_TABLE.write().unwrap() = HashMap::new();
    *COVER_PATHS.write().unwrap() = HashMap::new();
    *PLAYLIST_COVER_AVAILABILITY.write().unwrap() = HashSet::new();
    *PLAYLIST_COVER_MIRROR.write().unwrap() = HashMap::new();
    *TRANSIENT_ERRORS.write().unwrap() = HashMap::new();
    *PERMANENT_ERRORS.write().unwrap() = HashSet::new();
    accessor::clear_derived_cover_choices();

    // The directories hold the extracted files and the `.tmp` residue from interrupted writes;
    // removing them whole and recreating is simpler than walking their contents.
    for (dir, label) in [
        (&TRACK_COVER_CACHE_DIR, "track covers"),
        (&TRACK_THUMBNAIL_CACHE_DIR, "track thumbnails"),
        (&PLAYLIST_COVER_CACHE_DIR, "playlist covers"),
        (&PLAYLIST_THUMBNAIL_CACHE_DIR, "playlist thumbnails"),
    ] {
        match dir.as_ref() {
            Some(path) => {
                if let Err(e) = std::fs::remove_dir_all(path)
                    && e.kind() != std::io::ErrorKind::NotFound
                {
                    error!("Couldn't remove the {label} cache dir at {path:?}: {e}");
                    continue;
                }

                if let Err(e) = create_dir_all(path) {
                    error!("Couldn't recreate the {label} cache dir at {path:?}: {e}");
                }
            }
            None => error!("The {label} cache dir was never initialized"),
        }
    }

    event_pipeline::emit(crate::Event::Covers(Event::CoverCachePurged));
}

/// The ID of a track cover.
///
/// Tracks may share cover IDs when they have the same cover image.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct CoverId(u64);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum FetchSource {
    Track(TrackId),
    Playlist(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CoverHandleValue {
    Track(CoverId),
    Playlist(String),
    /// A playlist with fewer than 4 distinct member resolves to one member's cached files.
    TrackMirror(CoverId),
}

/// Handle to a cover image.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CoverHandle(CoverHandleValue);

/// Accessing this is slightly faster than constructing cover paths at runtime.
static COVER_PATHS: LazyLock<RwLock<HashMap<CoverHandleValue, (PathBuf, PathBuf)>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

fn cached_cover_paths(value: &CoverHandleValue) -> Option<(PathBuf, PathBuf)> {
    if let Some(paths) = COVER_PATHS.read().unwrap().get(value) {
        return Some(paths.clone());
    }

    let paths = match value {
        CoverHandleValue::Track(id) | CoverHandleValue::TrackMirror(id) => {
            (track_cover_path(*id)?, track_thumbnail_path(*id)?)
        }
        CoverHandleValue::Playlist(name) => {
            (playlist_cover_path(name)?, playlist_thumbnail_path(name)?)
        }
    };

    COVER_PATHS
        .write()
        .unwrap()
        .insert(value.clone(), paths.clone());
    Some(paths)
}

impl CoverHandle {
    /// Returns the path to the high resolution cover image.
    ///
    /// Might return `None` if there has been an issue initializing the cover cache.
    pub fn cover(&self) -> Option<PathBuf> {
        cached_cover_paths(&self.0).map(|paths| paths.0)
    }

    /// Returns the path to the low resolution thumbnail image.
    ///
    /// Might return `None` if there has been an issue initializing the thumbnail cache.
    pub fn thumbnail(&self) -> Option<PathBuf> {
        cached_cover_paths(&self.0).map(|paths| paths.1)
    }
}

/// Whether both files for `cover_id` are present on disk.
fn track_cover_cached(cover_id: CoverId) -> bool {
    matches!(
        (track_cover_path(cover_id), track_thumbnail_path(cover_id)),
        (Some(cover), Some(thumbnail)) if cover.is_file() && thumbnail.is_file()
    )
}

fn lookup_track_cover(track_id: &TrackId) -> Option<CoverId> {
    TRACK_COVER_LOOKUP_TABLE
        .read()
        .unwrap()
        .get(track_id)
        .copied()
}

fn track_cover_handle(cover_id: CoverId) -> CoverHandle {
    CoverHandle(CoverHandleValue::Track(cover_id))
}

// The resolution is embedded in the cover path so that frontends don't show old covers from cache.
// Most UI toolkits do cache images not loaded from memory.
fn track_cover_path(id: CoverId) -> Option<PathBuf> {
    let cover_cache = TRACK_COVER_CACHE_DIR.clone()?;
    let format = config::cover_format();
    let resolution = config::cover_resolution()
        .maximum_resolution()
        .map(|r| r.to_string())
        .unwrap_or("original".to_string());
    let extension = format.extension();
    let mut cover_path = cover_cache.clone();
    cover_path.push(format!("{}-{resolution}.{extension}", id.0));
    Some(cover_path)
}

fn track_thumbnail_path(id: CoverId) -> Option<PathBuf> {
    let thumbnail_cache = TRACK_THUMBNAIL_CACHE_DIR.clone()?;
    let format = config::cover_format();
    let resolution = config::cover_resolution()
        .maximum_resolution()
        .map(|r| r.to_string())
        .unwrap_or("original".to_string());
    let extension = format.extension();
    let mut thumbnail_path = thumbnail_cache.clone();
    thumbnail_path.push(format!("{}-{resolution}.{extension}", id.0));
    Some(thumbnail_path)
}

pub(crate) fn fetch_cover(source: FetchSource) -> Option<CoverHandle> {
    match source {
        FetchSource::Track(id) => {
            let cached = TRACK_COVER_LOOKUP_TABLE
                .read()
                .unwrap()
                .get(&id)
                .copied()
                .filter(|cover_id| track_cover_cached(*cover_id));
            if let Some(cover_id) = cached {
                Some(track_cover_handle(cover_id))
            } else {
                let track = match find_track_by_id(id) {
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

                schedule_task(Task::Track(track));

                None
            }
        }
        FetchSource::Playlist(name) => {
            let playlist = match find_playlist_by_name(&name) {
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

            // Both tables are name-keyed caches over a mutable object: validate them against the
            // live playlist on every fetch, so edits (tracks added, removed, emptied out)
            // re-derive the cover state instead of serving stale entries.
            let (distinct_covers, has_pending_members) = {
                let lookup_table = TRACK_COVER_LOOKUP_TABLE.read().unwrap();

                let mut distinct: HashSet<CoverId> = HashSet::new();
                let mut pending = false;
                for track in &playlist.tracks {
                    match lookup_table.get(&track.track_id()) {
                        Some(cover_id) if track_cover_cached(*cover_id) => {
                            distinct.insert(*cover_id);
                        }
                        _ => pending = true,
                    }
                }
                (distinct, pending)
            };

            if distinct_covers.len() >= 4 {
                // A tile is the correct state; a mirrored entry is superseded by it.
                PLAYLIST_COVER_MIRROR.write().unwrap().remove(&name);

                if PLAYLIST_COVER_AVAILABILITY.read().unwrap().contains(&name)
                    && let Some(path) = playlist_cover_path(&name)
                    && path.is_file()
                    && let Some(path) = playlist_thumbnail_path(&name)
                    && path.is_file()
                {
                    return Some(CoverHandle(CoverHandleValue::Playlist(name)));
                }

                schedule_task(Task::Playlist(playlist));
                return None;
            }

            match distinct_covers.iter().min() {
                Some(lowest_cover) => {
                    // Retire a tile left over from a larger previous member set in any case.
                    PLAYLIST_COVER_AVAILABILITY.write().unwrap().remove(&name);

                    if has_pending_members {
                        // Keep the item pending until every member is processed: serving the
                        // mirror now would resolve it on the frontend side, and its refetches
                        // would stop - no tile would ever form once the remaining covers land.
                        // The scheduled task seeds the pending members and yields silently.
                        schedule_task(Task::Playlist(playlist));
                        return None;
                    }

                    // All members are processed but fewer than 4 distinct covers exist: mirror
                    // the deterministic lowest cover. This is the terminal mirror state - it
                    // upgrades only through the revalidation when members change.
                    PLAYLIST_COVER_MIRROR
                        .write()
                        .unwrap()
                        .insert(name.clone(), *lowest_cover);
                    Some(CoverHandle(CoverHandleValue::TrackMirror(*lowest_cover)))
                }
                None => {
                    // The playlist cannot produce a cover right now: clear the stale state.
                    PLAYLIST_COVER_AVAILABILITY.write().unwrap().remove(&name);
                    PLAYLIST_COVER_MIRROR.write().unwrap().remove(&name);
                    if has_pending_members {
                        schedule_task(Task::Playlist(playlist));
                    }
                    None
                }
            }
        }
    }
}

pub(crate) static TRACK_COVER_CACHE_DIR: LazyLock<Option<PathBuf>> = LazyLock::new(|| {
    get_cache_dir(
        CACHE_DIR.read().unwrap().clone().unwrap(),
        &["covers", "tracks", "hires"],
    )
    .ok()
});

pub(crate) static TRACK_THUMBNAIL_CACHE_DIR: LazyLock<Option<PathBuf>> = LazyLock::new(|| {
    get_cache_dir(
        CACHE_DIR.read().unwrap().clone().unwrap(),
        &["covers", "tracks", "thumbnails"],
    )
    .ok()
});

pub(crate) static PLAYLIST_COVER_CACHE_DIR: LazyLock<Option<PathBuf>> = LazyLock::new(|| {
    get_cache_dir(
        CACHE_DIR.read().unwrap().clone().unwrap(),
        &["covers", "playlists", "hires"],
    )
    .ok()
});

pub(crate) static PLAYLIST_THUMBNAIL_CACHE_DIR: LazyLock<Option<PathBuf>> = LazyLock::new(|| {
    get_cache_dir(
        CACHE_DIR.read().unwrap().clone().unwrap(),
        &["covers", "playlists", "thumbnails"],
    )
    .ok()
});

const FRONT_COVER_PRIORITY: [PictureType; 21] = [
    PictureType::CoverFront,
    PictureType::CoverBack,
    PictureType::Illustration,
    PictureType::Leaflet,
    PictureType::Media,
    PictureType::BandLogo,
    PictureType::Other,
    PictureType::Band,
    PictureType::ScreenCapture,
    PictureType::DuringPerformance,
    PictureType::DuringRecording,
    PictureType::RecordingLocation,
    PictureType::BrightFish,
    PictureType::LeadArtist,
    PictureType::Artist,
    PictureType::Composer,
    PictureType::Lyricist,
    PictureType::Conductor,
    PictureType::PublisherLogo,
    PictureType::Icon,
    PictureType::OtherIcon,
];

fn pick_front_cover_or_replacement(pictures: &[Picture]) -> Option<&Picture> {
    if pictures.is_empty() {
        return None;
    }

    for pic_type in FRONT_COVER_PRIORITY {
        for pic in pictures {
            if pic.pic_type() == pic_type {
                return Some(pic);
            }
        }
    }

    None
}

fn needs_resize<I: image::GenericImageView>(image: &I, max_resolution: u32) -> bool {
    image.width() > max_resolution || image.height() > max_resolution
}

fn encode_cover<W: std::io::Write + std::io::Seek>(
    image: &DynamicImage,
    w: &mut W,
    format: ImageFormat,
) -> Result<(), image::ImageError> {
    match format {
        ImageFormat::Jpeg => image.to_rgb8().write_to(w, image::ImageFormat::Jpeg),
        _ => image.write_to(w, format.into()),
    }
}

/// Encodes the image into a uniquely named sibling temporary file, then renames it over `path`.
fn encode_cover_to_path(
    image: &DynamicImage,
    path: &Path,
    format: ImageFormat,
) -> Result<(), image::ImageError> {
    let mut temporary = path.as_os_str().to_os_string();
    temporary.push(format!(".{:?}.tmp", std::thread::current().id()));
    let temporary = PathBuf::from(temporary);

    let mut file = match File::create(&temporary) {
        Ok(file) => file,
        Err(e) => return Err(image::ImageError::IoError(e)),
    };

    let encode_result = encode_cover(image, &mut file, format);
    // Close the handle before the rename (matters on Windows).
    drop(file);

    match encode_result {
        Ok(()) => {}
        Err(e) => {
            let _ = std::fs::remove_file(&temporary);
            return Err(e);
        }
    }

    match std::fs::rename(&temporary, path) {
        Ok(()) => Ok(()),
        Err(e) => {
            let _ = std::fs::remove_file(&temporary);
            Err(image::ImageError::IoError(e))
        }
    }
}
