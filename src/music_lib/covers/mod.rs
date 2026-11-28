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

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Debug;
use std::fs::File;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{Cursor, Read};
use std::sync::{Arc, RwLock, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use std::{
    fs::create_dir_all,
    path::{Path, PathBuf},
    sync::LazyLock,
};

use image::imageops::resize;
use image::{DynamicImage, ImageBuffer, ImageReader, Rgb};
use lofty::picture::{Picture, PictureType};
use log::{error, info, trace, warn};
use serde::{Deserialize, Serialize};

pub use accessor::CoverAccessor;
pub use config::*;

use crate::event_pipeline;
use crate::music_lib::indexer::{get_primary_tag, read_track_tag};
use crate::music_lib::{
    CACHE_DIR, Playlist, Track, TrackId, find_playlist_by_name, find_track_by_id,
};

/// Event emitted by the [`covers`] module.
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

    if TRACK_COVER_LOOKUP_TABLE
        .read()
        .unwrap()
        .contains_key(&track_id)
    {
        trace!("Cover already cached for {track_id:?} - skipping");
        task_completed(task_key);
        return;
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
    let mut hasher = DefaultHasher::new();
    image_data.hash(&mut hasher);
    let cover_id = CoverId(hasher.finish());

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
                    thumbnail_resolution,
                    thumbnail_resolution,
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

fn run_playlist_cover_extraction_thread(playlist: Arc<Playlist>) {
    trace!("Caching cover image for playlist \"{}\"", playlist.name);
    let task_key = TaskKey::Playlist(playlist.name.clone().into_string());

    let cover_path = playlist_cover_path(&playlist.name);
    let thumbnail_path = playlist_thumbnail_path(&playlist.name);

    let (unique_covers, unextracted) = classify_playlist_tracks(&playlist.tracks);

    // The files from a previous tile are only "already present" if the playlist still warrants one:
    // a since-modified playlist must not re-validate its old cover state.
    if unique_covers.len() >= 4
        && let Some(path) = &cover_path
        && path.is_file()
        && let Some(path) = &thumbnail_path
        && path.is_file()
    {
        trace!(
            "The cover images for playlist \"{}\" are already present in the cache",
            playlist.name
        );
        PLAYLIST_COVER_AVAILABILITY
            .write()
            .unwrap()
            .insert(playlist.name.clone().into_string());
        task_completed(task_key);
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
        PLAYLIST_COVER_AVAILABILITY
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
                    PLAYLIST_COVER_AVAILABILITY
                        .write()
                        .unwrap()
                        .remove(&*playlist.name);
                    PLAYLIST_COVER_MIRROR
                        .write()
                        .unwrap()
                        .insert(playlist.name.clone().into_string(), *lowest_cover);
                    task_completed(task_key);
                }
                None => {
                    trace!(
                        "Playlist \"{}\" has no cover to serve yet - re-checking on new extractions",
                        playlist.name
                    );
                    task_yield(Task::Playlist(playlist.clone()));
                }
            }
            return;
        }

        for track in candidates {
            schedule_task(Task::Track(track.clone()));
        }
        task_yield(Task::Playlist(playlist.clone()));
        return;
    }

    let mut image_buffers = Vec::with_capacity(4);
    for cover_id in unique_covers {
        let path = match track_cover_path(cover_id) {
            Some(path) => path,
            None => continue,
        };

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

    let buffers = if let (Some(a), Some(b), Some(c), Some(d)) = (
        image_buffers.first(),
        image_buffers.get(1),
        image_buffers.get(2),
        image_buffers.get(3),
    ) {
        [&a.to_rgb8(), &b.to_rgb8(), &c.to_rgb8(), &d.to_rgb8()]
    } else {
        info!("Couldn't load 4 unique cover images, aborting");
        task_failed_transient(task_key.clone());
        return;
    };

    let tile = tile_2x2(buffers);
    let tile = DynamicImage::from(tile);

    let (cover_resolution, thumbnail_resolution, image_filter, image_format) =
        *LazyLock::new(|| {
            (
                config::cover_resolution(),
                config::thumbnail_resolution(),
                config::cover_filter(),
                config::cover_format(),
            )
        });

    let cover = if let Some(res) = cover_resolution.maximum_resolution()
        && needs_resize(&tile, res)
    {
        resize(&tile, res, res, image_filter).into()
    } else {
        tile.clone()
    };

    let thumbnail: DynamicImage = resize(
        &tile,
        thumbnail_resolution,
        thumbnail_resolution,
        image_filter,
    )
    .into();

    let Some(cover_path) = &cover_path else {
        error!("The cover cache dir is unavailable, aborting the playlist cover");
        task_failed_transient(task_key.clone());
        return;
    };
    let Some(thumbnail_path) = &thumbnail_path else {
        error!("The thumbnail cache dir is unavailable, aborting the playlist cover");
        task_failed_transient(task_key.clone());
        return;
    };

    let cover_written = match encode_cover_to_path(&cover, cover_path, image_format) {
        Ok(()) => true,
        Err(e) => {
            warn!("Couldn't write the cover to {cover_path:?}: {e}");
            false
        }
    };

    let thumbnail_written = match encode_cover_to_path(&thumbnail, thumbnail_path, image_format) {
        Ok(()) => true,
        Err(e) => {
            warn!("Couldn't write the thumbnail to {thumbnail_path:?}: {e}");
            false
        }
    };

    if cover_written && thumbnail_written {
        PLAYLIST_COVER_AVAILABILITY
            .write()
            .unwrap()
            .insert(playlist.name.clone().into_string());
        task_completed(task_key);
    } else {
        task_failed_transient(task_key);
    }
}

/// Reads the availability and error tables once, splitting a playlist's tracks into the distinct
/// covers among the extracted ones and the tracks still worth seeding. Members with a permanent
/// error are skipped entirely: re-seeding them would only be dropped at arrival, and counting them
/// as pending would leave the playlist deferring forever.
fn classify_playlist_tracks<'a>(
    tracks: &'a [Arc<Track>],
) -> (HashSet<CoverId>, Vec<&'a Arc<Track>>) {
    let lookup_table = TRACK_COVER_LOOKUP_TABLE.read().unwrap();
    let permanent_errors = PERMANENT_ERRORS.read().unwrap();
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
            None => unextracted.push(track),
        }
    }
    (unique_covers, unextracted)
}

/// Picks at most `count` tracks from the unextracted candidates most likely to yield distinct
/// covers: one per unseen album first (cover repeats are most likely within one album), then
/// unseen titles, then anything left in playlist order. Pure in-memory ranking - no tag I/O.
fn select_distinct_candidates<'a>(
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

/// This isn't like the [`PLAYLIST_COVER_AVAILABILITY`] value, where we just store playlist names
/// that have available covers, because tracks can have the same cover images. Those are saved based
/// on the **image hash**, not the [`TrackId`] to avoid duplication.
static TRACK_COVER_LOOKUP_TABLE: LazyLock<RwLock<HashMap<TrackId, CoverId>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Playlists key their covers by **name** - the playlist cover path is name-hash derived.
static PLAYLIST_COVER_AVAILABILITY: LazyLock<RwLock<HashSet<String>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

/// The time that has to be waited before a transient error is retried.
const TRANSIENT_ERROR_COOLDOWN: Duration = Duration::from_secs(30);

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

/// Playlists with fewer than 4 distinct member covers mirror a member's cached cover instead of
/// tiling - keyed by name, resolving to that member's content-addressed files. Entries persist
/// until purge.
static PLAYLIST_COVER_MIRROR: LazyLock<RwLock<HashMap<String, CoverId>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// The maximum number of queued extraction tasks.
///
/// After this threashold is reached, the task queue thread will drop older tasks, prioritizing the
/// new ones. Already running tasks are untouched, only the queued ones are affected.
const QUEUED_TASK_COUNT_CAP: usize = 32;

static TASK_DISPATCHER: LazyLock<mpsc::Sender<DispatcherEvent>> = LazyLock::new(|| {
    use std::thread;

    let (sender, receiver) = mpsc::channel::<DispatcherEvent>();

    let _ = thread::Builder::new()
        .name("cover_extractor".to_string())
        .spawn(move || {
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
                            if now.duration_since(*instant) < TRANSIENT_ERROR_COOLDOWN {
                                trace!("Rejecting task {key:?} - it has resulted in a transient error, can be re-run later");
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
                        if queued_tasks.len() > QUEUED_TASK_COUNT_CAP
                            && let Some(evicted) = queued_tasks.pop_front()
                        {
                            trace!("Evicting queued task {:?} to make room", evicted.key());
                        }                    }
                    DispatcherEvent::Finished(key) => {
                        running_tasks.remove(&key);

                        if TRANSIENT_ERRORS.read().unwrap().contains_key(&key) {
                            trace!("Removing task {key:?} from the transient error table - the task has succeeded");
                            TRANSIENT_ERRORS.write().unwrap().remove(&key);
                        }
                    }
                    DispatcherEvent::TransientError{key, timestamp} => {
                        trace!("Task {key:?} resulted in a transient error, can be retried in {TRANSIENT_ERROR_COOLDOWN:?}");
                        running_tasks.remove(&key);
                        TRANSIENT_ERRORS.write().unwrap().insert(key, timestamp);
                    }
                    DispatcherEvent::PermanentError(key) => {
                        trace!("Task {key:?} resulted in a permanent error, will not be retried until the cache is purged");
                        running_tasks.remove(&key);
                        PERMANENT_ERRORS.write().unwrap().insert(key);
                    }
                    DispatcherEvent::CachePurgeRequested => {
                        trace!("Cache purge requested, waiting for all extraction threads to finish...");
                        for (_, handle) in running_tasks.drain() {
                            let _ = handle.join();
                        }
                        trace!("All extraction threads have finished, proceeding with the purge");
                        purge_cache();
                    },
                }

                let max_tasks = config::max_extraction_threads();
                // Newest-first drain: under load, the freshest queued task starts as soon as a
                // slot frees; eviction drops the stale frontend. The ends never collide.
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
                        },
                        Err(e) => {
                            error!("Couldn't spawn an extraction thread: {e}");
                        }
                    }
                }
            }
        });

    sender
});

/// Reads the availability table once, splitting a playlist's tracks into the distinct covers
/// among the extracted ones and the tracks still awaiting extraction.
fn schedule_task(task: Task) {
    let _ = TASK_DISPATCHER.send(DispatcherEvent::Task(task));
}

pub fn request_cache_purge() {
    let _ = TASK_DISPATCHER.send(DispatcherEvent::CachePurgeRequested);
}

/// Clears every cached cover file and resets all cover state: the availability/lookup tables, the
/// playlist mirror, the derived-view choices, and the error/cooldown tables. Notifies the frontend
/// through [`Event::CoverCachePurged`].
///
/// In-flight extractions are not interrupted: they finish under the now-empty tables, and their
/// events let the frontend repopulate the covers it still cares about. Purging is also the only
/// thing that revives permanently-failed tasks.
fn purge_cache() {
    *TRACK_COVER_LOOKUP_TABLE.write().unwrap() = HashMap::new();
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
            Ok(path) => {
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
            Err(e) => error!("The {label} cache dir was never initialized: {e}"),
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

impl CoverHandle {
    /// Returns the path to the high resolution cover image.
    ///
    /// Might return `None` if there has been an issue initializing the cover cache.
    pub fn cover(&self) -> Option<PathBuf> {
        match &self.0 {
            CoverHandleValue::Track(id) => track_cover_path(*id),
            CoverHandleValue::Playlist(name) => playlist_cover_path(name),
            CoverHandleValue::TrackMirror(id) => track_cover_path(*id),
        }
    }

    /// Returns the path to the low resolution thumbnail image.
    ///
    /// Might return `None` if there has been an issue initializing the thumbnail cache.
    pub fn thumbnail(&self) -> Option<PathBuf> {
        match &self.0 {
            CoverHandleValue::Track(id) => track_thumbnail_path(*id),
            CoverHandleValue::Playlist(name) => playlist_thumbnail_path(name),
            CoverHandleValue::TrackMirror(id) => track_thumbnail_path(*id),
        }
    }
}

fn playlist_cover_path(name: &str) -> Option<PathBuf> {
    let mut hasher = DefaultHasher::new();
    name.hash(&mut hasher);
    let hash = hasher.finish();

    let format = config::cover_format();
    let extension = format.extension();
    let mut cover_path = PLAYLIST_COVER_CACHE_DIR.clone().ok()?;
    cover_path.push(format!("{hash}.{extension}"));
    Some(cover_path)
}

fn playlist_thumbnail_path(name: &str) -> Option<PathBuf> {
    let mut hasher = DefaultHasher::new();
    name.hash(&mut hasher);
    let hash = hasher.finish();

    let format = config::cover_format();
    let extension = format.extension();
    let mut thumbnail_path = PLAYLIST_THUMBNAIL_CACHE_DIR.clone().ok()?;
    thumbnail_path.push(format!("{hash}.{extension}"));
    Some(thumbnail_path)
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

fn track_cover_path(id: CoverId) -> Option<PathBuf> {
    let cover_cache = TRACK_COVER_CACHE_DIR.clone().ok()?;
    let format = config::cover_format();
    let extension = format.extension();
    let mut cover_path = cover_cache.clone();
    cover_path.push(format!("{}.{extension}", id.0));
    Some(cover_path)
}

fn track_thumbnail_path(id: CoverId) -> Option<PathBuf> {
    let thumbnail_cache = TRACK_THUMBNAIL_CACHE_DIR.clone().ok()?;
    let format = config::cover_format();
    let extension = format.extension();
    let mut thumbnail_path = thumbnail_cache.clone();
    thumbnail_path.push(format!("{}.{extension}", id.0));
    Some(thumbnail_path)
}

pub(crate) fn fetch_cover(source: FetchSource) -> Option<CoverHandle> {
    match source {
        FetchSource::Track(id) => {
            if let Some(cover_id) = TRACK_COVER_LOOKUP_TABLE.read().unwrap().get(&id) {
                Some(track_cover_handle(*cover_id))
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
                        Some(cover_id) => {
                            distinct.insert(*cover_id);
                        }
                        None => pending = true,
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

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Error {
    NoPictures,
    NoSuitablePictures,
    CoverWriteError { path: PathBuf, error: String },
    CacheDirError { path: PathBuf, error: String },
    UnknownFileFormat,
    DecodingError,
    Playlist,
    ImageUnavailable,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoPictures => write!(f, "Could not find any pictures in the tag"),
            Self::NoSuitablePictures => write!(
                f,
                "The tag contains pictures, but none of them can be used as cover art replacement"
            ),
            Self::CoverWriteError { path, error } => write!(
                f,
                "Could not write the cover image to cache at {path:?}: {error}"
            ),
            Self::CacheDirError { path, error } => {
                write!(
                    f,
                    "Could not create the cache directory at {path:?}: {error}"
                )
            }
            Self::UnknownFileFormat => write!(f, "Could not guess the image format"),
            Self::DecodingError => write!(f, "Could not decode the image data"),
            Self::Playlist => write!(f, "Could not create a playlist cover image"),
            Self::ImageUnavailable => write!(
                f,
                "The cover image does not exist in the cache or is unavailable"
            ),
        }
    }
}

/// Resolves and creates a cover cache dir below the configured cache dir.
fn cache_dir(segments: &[&str]) -> Result<PathBuf, Error> {
    let Some(mut cache) = CACHE_DIR.read().unwrap().clone() else {
        return Err(Error::CacheDirError {
            path: PathBuf::new(),
            error: "The cache directory is not configured".to_string(),
        });
    };
    for segment in segments {
        cache.push(segment);
    }
    if !cache.is_dir()
        && let Err(e) = create_dir_all(&cache)
    {
        error!("Could not create directory at {cache:?}!");
        return Err(Error::CoverWriteError {
            path: cache,
            error: e.to_string(),
        });
    }
    Ok(cache)
}

pub(crate) static TRACK_COVER_CACHE_DIR: LazyLock<Result<PathBuf, Error>> =
    LazyLock::new(|| cache_dir(&["covers", "tracks", "hires"]));

pub(crate) static TRACK_THUMBNAIL_CACHE_DIR: LazyLock<Result<PathBuf, Error>> =
    LazyLock::new(|| cache_dir(&["covers", "tracks", "thumbnails"]));

pub(crate) static PLAYLIST_COVER_CACHE_DIR: LazyLock<Result<PathBuf, Error>> =
    LazyLock::new(|| cache_dir(&["covers", "playlists", "hires"]));

pub(crate) static PLAYLIST_THUMBNAIL_CACHE_DIR: LazyLock<Result<PathBuf, Error>> =
    LazyLock::new(|| cache_dir(&["covers", "playlists", "thumbnails"]));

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

fn tile_2x2(images: [&ImageBuffer<Rgb<u8>, Vec<u8>>; 4]) -> ImageBuffer<Rgb<u8>, Vec<u8>> {
    let w = images.iter().map(|img| img.width()).max().unwrap();
    let h = images.iter().map(|img| img.height()).max().unwrap();

    let mut canvas = ImageBuffer::new(w * 2, h * 2);

    for (i, img) in images.iter().enumerate() {
        let x0 = if i % 2 == 0 { 0 } else { w };
        let y0 = if i / 2 == 0 { 0 } else { h };

        for y in 0..img.height() {
            for x in 0..img.width() {
                canvas.put_pixel(x0 + x, y0 + y, *img.get_pixel(x, y));
            }
        }
    }

    canvas
}
