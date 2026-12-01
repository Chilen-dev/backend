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
mod state;

use std::collections::{HashMap, VecDeque};
use std::fmt::Debug;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Weak, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use image::DynamicImage;
use lofty::picture::{Picture, PictureType};
use log::{error, trace};

pub use config::*;

use crate::InitError;
use crate::event_pipeline::EventPipeline;
use crate::music_lib::covers::accessor::CoverAccessor;
use crate::music_lib::covers::state::CoverState;
use crate::music_lib::{Library, Playlist, Track, TrackId};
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Cover {
    pub cover: PathBuf,
    pub thumbnail: PathBuf,
}

impl Cover {
    pub fn new(cover: PathBuf, thumbnail: PathBuf) -> Self {
        Self { cover, thumbnail }
    }
}

pub struct CoverCache {
    state: Arc<CoverState>,
    dispatch: DispatchHandle,
}

// Identity-only: the cache owns a dispatch thread and shared state tables.
impl std::fmt::Debug for CoverCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoverCache").finish_non_exhaustive()
    }
}

/// Resolves and creates a cover cache dir below the configured cache dir.
fn get_cache_dir(mut dir: PathBuf, segments: &[&str]) -> Result<PathBuf, InitError> {
    for segment in segments {
        dir.push(segment);
    }
    init_dir(&dir, false).map_err(InitError::CacheDirInaccessible)?;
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

    pub(crate) fn try_new(
        config: Config,
        cache_dir: PathBuf,
        library: Arc<Library>,
        events: EventPipeline,
    ) -> Result<Self, InitError> {
        let state = Arc::new(CoverState::try_new(config, cache_dir, library, events)?);
        let (sender, receiver) = mpsc::channel();
        let handle = DispatchHandle::new(sender);
        let weak_sender = Arc::downgrade(&handle.dispatch);

        if let Err(e) = {
            let state = state.clone();
            thread::Builder::new()
                .name("cover_extractor".to_string())
                .spawn(move || {
                    dispatcher_loop(state, weak_sender, receiver);
                })
        } {
            error!("Couldn't spawn the dispatch thread: {e}");
            return Err(InitError::CoverLoopFailed(e.to_string()));
        }

        Ok(Self {
            state: state.clone(),
            dispatch: handle,
        })
    }

    /// Requests the cache to be purged by the dispatcher.
    ///
    /// The dispatcher waits for all tasks to finish before proceeding with the purge to avoid all sorts
    /// of race condition issues.
    pub fn request_cache_purge(&self) {
        self.dispatch.request_cache_purge();
    }

    /// Fetches a library item's cover, scheduling extraction if it isn't cached yet.
    #[allow(private_bounds)]
    pub fn fetch(&self, accessor: impl CoverAccessor) -> Option<Cover> {
        let key = accessor.fetch_cover(&self.state, self.dispatch.clone());
        key.and_then(|k| self.state.fetch_cover(self.dispatch.clone(), k))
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

    fn request_cache_purge(&self) {
        let _ = self.dispatch.send(DispatcherEvent::CachePurgeRequested);
    }

    /// Performs common actions after a cover image has been cached.
    ///
    /// Releases the task's key in the extraction dispatcher and notifies the frontend through the
    /// event pipeline. Every extraction thread exit path must call this, or the dispatcher's
    /// in-flight accounting starves.
    fn task_completed(&self, key: TaskKey, events: EventPipeline) {
        let _ = self.dispatch.send(DispatcherEvent::Finished(key));
        events.emit(crate::Event::Covers(Event::CoverExtracted));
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

fn dispatcher_loop(
    state: Arc<CoverState>,
    handle: Weak<mpsc::Sender<DispatcherEvent>>,
    receiver: Receiver<DispatcherEvent>,
) {
    let mut queued_tasks: VecDeque<Task> = VecDeque::new();
    let mut running_tasks: HashMap<TaskKey, JoinHandle<()>> = HashMap::new();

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
                state.purge_cache();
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
