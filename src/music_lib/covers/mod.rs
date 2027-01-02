//! Lazy cover caching: extraction is driven by consumer requests, never done ahead of time.

mod accessor;
pub mod config;
mod state;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt::Debug;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex, Weak, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};

use image::DynamicImage;
use lofty::picture::{Picture, PictureType};
use log::{error, trace};
use serde::{Deserialize, Serialize};

pub use config::*;

use crate::event_pipeline::EventPipeline;
use crate::music_lib::covers::accessor::CoverAccessor;
use crate::music_lib::covers::state::CoverState;
use crate::music_lib::{Library, Playlist, Track, TrackId};
use crate::utils::init_dir;
use crate::{Error, Event};
use bg_atomic_writer::AtomicWriter;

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
    /// A cover was served; the dispatcher records the access day of its pair's cache
    /// stem in the persisted recency table.
    CoverAccessed {
        stem: CacheStem,
        day: u32,
    },
    CachePurgeRequested,
    /// Stop the dispatcher: join in-flight extractions, flush the recency table, exit.
    Shutdown,
}

/// Used to track running tasks by the manager thread.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum TaskKey {
    Track(TrackId),
    Playlist(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Cover {
    pub cover: PathBuf,
    pub thumbnail: PathBuf,
}

impl Cover {
    pub fn new(cover: PathBuf, thumbnail: PathBuf) -> Self {
        Self { cover, thumbnail }
    }

    /// The shared stem of this cover's two cache filenames (`<stem>-<res>.<ext>`), parsed
    /// from the cover file's name so it cannot disagree with what is on disk.
    fn cache_stem(&self) -> Option<CacheStem> {
        let name = self.cover.file_name()?.to_str()?;
        let (stem, _) = name.rsplit_once('-')?;
        CacheStem::parse(stem)
    }
}

/// The shared filename stem of a cover's cache pair: one value covers both files, and the
/// recency table keys on it.
///
/// Deliberately distinct from [`CoverId`], which is a *track* cover's image hash: a
/// playlist cover's stem is its name hash instead, and a stem is always read back from
/// the cache filename rather than recomputed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
struct CacheStem(u64);

impl CacheStem {
    /// Parses a `<digits>` filename stem; anything else is not ours.
    fn parse(stem: &str) -> Option<Self> {
        if stem.is_empty() || !stem.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        stem.parse().ok().map(Self)
    }
}

pub struct CoverCache {
    pub config: Arc<ConfigCells>,
    state: Arc<CoverState>,
    dispatch: DispatchHandle,
    /// Taken and joined by [`CoverCache::shutdown`] so the sweep runs quiesced.
    dispatcher: Mutex<Option<thread::JoinHandle<()>>>,
}

// Identity-only: the cache owns a dispatch thread and shared state tables.
impl std::fmt::Debug for CoverCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoverCache").finish_non_exhaustive()
    }
}

/// Resolves and creates a cover cache dir below the configured cache dir.
fn get_cache_dir(mut dir: PathBuf, segments: &[&str]) -> Result<PathBuf, Error> {
    for segment in segments {
        dir.push(segment);
    }
    init_dir(&dir, false).map_err(Error::CacheDirInaccessible)?;
    Ok(dir)
}

impl CoverCache {
    /// How long to wait before retrying a transient error.
    const TRANSIENT_ERROR_COOLDOWN: Duration = Duration::from_secs(30);

    /// The maximum number of queued extraction tasks.
    ///
    /// After this threshold is reached, the task queue thread will drop older tasks, prioritizing the
    /// new ones. Already running tasks are untouched, only the queued ones are affected.
    const QUEUED_TASK_COUNT_CAP: usize = 32;

    /// How often the recency table is flushed to disk, measured between access events.
    const RECENCY_WRITE_INTERVAL: Duration = Duration::from_secs(30);

    pub(crate) fn try_new(
        config: Config,
        cache_dir: PathBuf,
        library: Arc<Library>,
        events: EventPipeline,
        persistence: AtomicWriter,
    ) -> Result<Self, Error> {
        let config = Arc::new(ConfigCells::new(config));
        let state = Arc::new(CoverState::try_new(
            config.clone(),
            cache_dir,
            library,
            events,
        )?);
        let (sender, receiver) = mpsc::channel();
        let handle = DispatchHandle::new(sender);
        let weak_sender = Arc::downgrade(&handle.dispatch);

        let dispatcher = {
            let state = state.clone();
            thread::Builder::new()
                .name("cover_extractor".to_string())
                .spawn(move || {
                    dispatcher_loop(state, weak_sender, receiver, persistence);
                })
        };
        let dispatcher = match dispatcher {
            Ok(thread_handle) => Mutex::new(Some(thread_handle)),
            Err(e) => {
                error!("Couldn't spawn the dispatch thread: {e}");
                return Err(Error::CoverLoopFailed(e.to_string()));
            }
        };

        Ok(Self {
            config,
            state: state.clone(),
            dispatch: handle,
            dispatcher,
        })
    }

    /// Requests the cache to be purged by the dispatcher.
    ///
    /// The dispatcher waits for all tasks to finish before proceeding with the purge to avoid all sorts
    /// of race condition issues.
    ///
    /// Purging is never automatic: the backend does not purge on cover-settings changes
    /// either, since settings can change while it is not running. The frontend decides
    /// when to purge.
    pub fn request_purge(&self) {
        self.dispatch.request_purge();
    }

    /// Stops the cover dispatcher and evicts stale cover files; called by
    /// [`crate::Backend::shutdown`].
    ///
    /// Stopping first joins in-flight extractions and flushes the recency table, so the
    /// sweep runs quiesced with this session's accesses already recorded.
    pub(crate) fn shutdown(&self) {
        self.dispatch.request_shutdown();
        if let Some(handle) = self.dispatcher.lock().unwrap().take()
            && let Err(e) = handle.join()
        {
            error!("The cover dispatcher panicked during shutdown: {e:?}");
        }
        self.state.sweep_stale_covers();
    }

    /// Fetches a library item's cover, scheduling extraction if it isn't cached yet.
    #[allow(private_bounds)]
    pub fn fetch(&self, accessor: impl CoverAccessor) -> Option<Cover> {
        let key = accessor.fetch_cover(&self.state, self.dispatch.clone());
        let cover = key.and_then(|k| self.state.fetch_cover(self.dispatch.clone(), k));
        if let Some(cover) = &cover
            && let Some(stem) = cover.cache_stem()
        {
            // A message keeps this path lock-free: the dispatcher owns the recency table.
            self.dispatch.cover_accessed(stem, access_day());
        }
        cover
    }

    /// Fetches only the high-resolution cover image, scheduling extraction if it isn't
    /// cached yet: [`Self::fetch`] with the thumbnail half dropped.
    #[allow(private_bounds)]
    pub fn fetch_high_res(&self, accessor: impl CoverAccessor) -> Option<PathBuf> {
        self.fetch(accessor).map(|cover| cover.cover)
    }

    /// Fetches only the thumbnail, scheduling extraction if it isn't cached yet:
    /// [`Self::fetch`] with the high-resolution half dropped.
    #[allow(private_bounds)]
    pub fn fetch_thumbnail(&self, accessor: impl CoverAccessor) -> Option<PathBuf> {
        self.fetch(accessor).map(|cover| cover.thumbnail)
    }
}

#[derive(Clone)]
pub(crate) struct DispatchHandle {
    dispatch: Arc<mpsc::Sender<DispatcherEvent>>,
}

impl DispatchHandle {
    fn new(sender: mpsc::Sender<DispatcherEvent>) -> Self {
        Self {
            dispatch: Arc::new(sender),
        }
    }

    fn schedule_task(&self, task: Task) {
        let _ = self.dispatch.send(DispatcherEvent::Task(task));
    }

    fn request_purge(&self) {
        let _ = self.dispatch.send(DispatcherEvent::CachePurgeRequested);
    }

    /// Asks the dispatcher to stop; joined via [`CoverCache::shutdown`].
    fn request_shutdown(&self) {
        let _ = self.dispatch.send(DispatcherEvent::Shutdown);
    }

    /// Records that a cover was served.
    fn cover_accessed(&self, stem: CacheStem, day: u32) {
        let _ = self
            .dispatch
            .send(DispatcherEvent::CoverAccessed { stem, day });
    }

    /// Performs common actions after a cover image has been cached.
    ///
    /// Releases the task's key in the extraction dispatcher and notifies the frontend through the
    /// event pipeline. Every extraction thread exit path must call this, or the dispatcher's
    /// in-flight accounting starves.
    fn task_completed(&self, key: TaskKey, events: EventPipeline) {
        let _ = self.dispatch.send(DispatcherEvent::Finished(key));
        events.emit(Event::CoverExtracted);
    }

    /// Marks the task as transiently failed so it can be re-run after a cooldown.
    fn task_failed_transient(&self, key: TaskKey) {
        let _ = self.dispatch.send(DispatcherEvent::TransientError {
            key,
            timestamp: Instant::now(),
        });
    }

    /// Marks the task as failed permanently - no further re-runs will be attempted until a cache purge.
    fn task_failed_permanent(&self, key: TaskKey) {
        let _ = self.dispatch.send(DispatcherEvent::PermanentError(key));
    }

    /// Releases the task's key without a `CoverExtracted` burst: the pass ended with no observable
    /// change (member tracks were seeded, or the playlist currently has nothing to serve).
    ///
    /// No dispatcher-side re-trigger on purpose - the frontend is the driver: it refetches pending
    /// covers on the next burst, and the re-run arrives through [`fetch_cover`] with a fresh playlist
    /// snapshot. A dispatcher re-run would reuse the stale `Arc` captured at seeding time instead.
    fn task_yield(&self, task: Task) {
        let _ = self.dispatch.send(DispatcherEvent::Finished(task.key()));
    }

    fn run_extraction_thread(&self, state: Arc<CoverState>, task: Task) {
        trace!("Starting extraction thread for {task:?}");

        let key = task.key();
        if state.transient_errors.read().unwrap().contains_key(&key) {
            trace!("Updating the timestamp for transient error entry for {key:?}");
            state
                .transient_errors
                .write()
                .unwrap()
                .insert(key.clone(), Instant::now());
        }

        // A panicking worker would never send its accounting event: its key would ghost in `active`
        // and a pool slot would leak permanently. Convert the panic into a permanent-error event.
        let completed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match task {
            Task::Track(track) => state.run_track_cover_extraction_thread(self.clone(), track),
            Task::Playlist(playlist) => {
                state.run_playlist_cover_extraction_thread(self.clone(), playlist)
            }
        }));

        if completed.is_err() {
            error!("The extraction thread for {key:?} panicked");
            self.task_failed_permanent(key);
        }
    }
}

/// The access day recorded in the recency table: whole days since the Unix epoch, so the
/// table stores which day a cover was served, never the instant.
fn access_day() -> u32 {
    let seconds = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or_default();
    (seconds / 86_400) as u32
}

/// Records a cover's access day, keeping the newest mark; returns whether the table
/// changed. A same-day repeat access is a no-op, so the persisted bytes stay stable
/// between day rolls.
fn mark_access(recency: &mut BTreeMap<CacheStem, u32>, stem: CacheStem, day: u32) -> bool {
    match recency.get(&stem) {
        Some(&existing) if existing >= day => false,
        _ => {
            recency.insert(stem, day);
            true
        }
    }
}

/// Loads the persisted recency table; a missing, corrupt, or old path-keyed file starts it empty.
fn load_recency(path: &Path) -> BTreeMap<CacheStem, u32> {
    match std::fs::read(path) {
        Ok(bytes) => match serde_json::from_slice(&bytes) {
            Ok(recency) => recency,
            Err(e) => {
                log::warn!(
                    "The cover recency table at {} is corrupt, starting empty: {e}",
                    path.display()
                );
                BTreeMap::new()
            }
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
        Err(e) => {
            log::warn!(
                "Couldn't read the cover recency table at {}: {e}",
                path.display()
            );
            BTreeMap::new()
        }
    }
}

/// Queues the recency table for the saver; the saver's unchanged-write gate skips
/// redundant flushes, and a serialization failure is logged.
fn queue_recency_save(persistence: &AtomicWriter, path: &Path, recency: &BTreeMap<CacheStem, u32>) {
    let bytes = match serde_json::to_vec(recency) {
        Ok(bytes) => bytes,
        Err(e) => {
            error!("Couldn't serialize the cover recency table: {e}");
            return;
        }
    };
    persistence.schedule_write(bg_atomic_writer::SaveJob {
        path: path.to_path_buf(),
        bytes,
    });
}

fn dispatcher_loop(
    state: Arc<CoverState>,
    handle: Weak<mpsc::Sender<DispatcherEvent>>,
    receiver: Receiver<DispatcherEvent>,
    persistence: AtomicWriter,
) {
    let mut queued_tasks: VecDeque<Task> = VecDeque::new();
    let mut running_tasks: HashMap<TaskKey, JoinHandle<()>> = HashMap::new();
    let mut recency = load_recency(&state.recency_path);
    let mut recency_dirty = false;
    let mut last_recency_write = Instant::now();
    let mut shutdown_requested = false;

    while let Ok(event) = receiver.recv() {
        match event {
            DispatcherEvent::Task(task) => {
                let key = task.key();
                if state.permanent_errors.read().unwrap().contains(&key) {
                    trace!("Rejecting task {key:?} - it has resulted in a permanent error before");
                    continue;
                }

                if let Some(instant) = state.transient_errors.read().unwrap().get(&key) {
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
                state.task_finished(key);
            }
            DispatcherEvent::TransientError { key, timestamp } => {
                running_tasks.remove(&key);
                state.transient_error(key, timestamp);
            }
            DispatcherEvent::PermanentError(key) => {
                running_tasks.remove(&key);
                state.permanent_error(key);
            }
            DispatcherEvent::CoverAccessed { stem, day } => {
                if mark_access(&mut recency, stem, day) {
                    recency_dirty = true;
                }
                if recency_dirty
                    && last_recency_write.elapsed() >= CoverCache::RECENCY_WRITE_INTERVAL
                {
                    queue_recency_save(&persistence, &state.recency_path, &recency);
                    recency_dirty = false;
                    last_recency_write = Instant::now();
                }
            }
            DispatcherEvent::Shutdown => {
                for (_, handle) in running_tasks.drain() {
                    let _ = handle.join();
                }
                if recency_dirty {
                    queue_recency_save(&persistence, &state.recency_path, &recency);
                }
                break;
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
                        DispatcherEvent::CoverAccessed { .. } => {}
                        DispatcherEvent::Shutdown => shutdown_requested = true,
                        DispatcherEvent::Finished(key)
                        | DispatcherEvent::TransientError { key, .. }
                        | DispatcherEvent::PermanentError(key) => {
                            running_tasks.remove(&key);
                        }
                    }
                }
                trace!("All extraction threads have finished, proceeding with the purge");
                state.purge();
                recency.clear();
                queue_recency_save(&persistence, &state.recency_path, &recency);
                recency_dirty = false;
                if shutdown_requested {
                    break;
                }
            }
        }

        while running_tasks.len() < state.config.max_extraction_threads().get()
            && let Some(task) = queued_tasks.pop_back()
        {
            let state = state.clone();
            let handle = handle.clone();
            let key = task.key();
            if let Some(handle) = handle.upgrade() {
                let handle = DispatchHandle {
                    dispatch: Arc::new(handle.as_ref().clone()),
                };
                match thread::Builder::new()
                    .name("cover_extraction".to_string())
                    .spawn(move || handle.run_extraction_thread(state, task))
                {
                    Ok(handle) => {
                        running_tasks.insert(key, handle);
                    }
                    Err(e) => {
                        error!("Couldn't spawn an extraction thread: {e}");
                    }
                }
            } else {
                trace!("Handle dropped - stopping the dispatcher");
                return;
            }
        }

        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        if queued_tasks.is_empty() {
            // A burst has been fully handed out; return the pages it freed.
            unsafe { libc::malloc_trim(0) };
        }

        #[cfg(all(feature = "mimalloc", any(target_os = "windows", target_os = "macos")))]
        if queued_tasks.is_empty() {
            // A burst has been fully handed out; return the pages it freed.
            // mimalloc's counterpart to malloc_trim: force also empties the thread-local caches the
            // burst accumulated.
            mimalloc::collect(true);
        }
    }

    trace!("Dispatcher stopped");
}

/// The ID of a track cover.
///
/// Tracks may share cover IDs when they have the same cover image.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct CoverId(u64);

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recency_marks_are_day_granular_and_monotonic() {
        let stem = CacheStem(7);
        let mut recency = BTreeMap::new();

        assert!(mark_access(&mut recency, stem, 100));
        assert!(
            !mark_access(&mut recency, stem, 100),
            "a same-day repeat access must not dirty the table"
        );
        assert!(
            !mark_access(&mut recency, stem, 99),
            "an older day must not regress a newer mark"
        );
        assert!(mark_access(&mut recency, stem, 101));
        assert_eq!(recency[&stem], 101);

        // The persisted shape round-trips: cache stem -> day, nothing else. This also
        // proves the newtype survives serde's string-keyed map encoding.
        let bytes = serde_json::to_vec(&recency).unwrap();
        let parsed: BTreeMap<CacheStem, u32> = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(parsed, recency);
    }
}
