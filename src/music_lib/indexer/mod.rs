//! Scans the music directory in the background and installs the resulting library.

pub mod config;

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
};

use bg_atomic_writer::AtomicWriter;
use lofty::{
    file::{TaggedFile, TaggedFileExt},
    tag::Tag,
};
use log::{error, info, warn};
use walkdir::WalkDir;

use crate::{
    event_pipeline::EventPipeline,
    music_lib::{self, LibraryState, Track, save_library, sorting::Sorter},
};

pub use config::*;

enum Task {
    IndexFiles,
}

/// Requests indexing of the music directory and loads the resulting library in the background.
///
/// Requests run one at a time on a dedicated thread. A burst of reindex requests collapses
/// into a single follow-up run instead of queueing one run per request.
#[derive(Debug)]
pub struct Indexer {
    /// Runtime-configurable properties of the indexer.
    pub config: Arc<music_lib::ConfigCells>,
    handle: mpsc::Sender<Task>,
}

impl Indexer {
    pub(crate) fn try_new(
        config: Arc<music_lib::ConfigCells>,
        library: Arc<RwLock<Option<LibraryState>>>,
        ready: Arc<Mutex<Vec<mpsc::Sender<()>>>>,
        events: EventPipeline,
        sorter: Sorter,
        data_dir: PathBuf,
        persistence: AtomicWriter,
    ) -> Result<Self, crate::Error> {
        let (handle, receiver) = mpsc::channel();

        if let Err(e) = {
            let config = config.clone();
            thread::Builder::new()
                .name("indexer_dispatch".to_owned())
                .spawn(move || {
                    indexer_dispatch(
                        receiver,
                        config,
                        library,
                        ready,
                        events,
                        sorter,
                        data_dir,
                        persistence,
                    )
                })
        } {
            error!("Couldn't start the indexer: {e}");
            return Err(crate::Error::IndexerFailed(e.to_string()));
        }

        Ok(Self { config, handle })
    }

    /// Request the indexer to index the [library source](crate::music_lib::Config::music_dir).
    ///
    /// After the indexer thread has finished, the music library will be rebuilt from the saved
    /// state, and the client will be notified about the change via
    /// [`Event::LibraryChanged`](crate::Event::LibraryChanged).
    pub fn request_indexing(&self) {
        let _ = self.handle.send(Task::IndexFiles);
    }
}

#[allow(clippy::too_many_arguments)]
fn indexer_dispatch(
    receiver: mpsc::Receiver<Task>,
    config: Arc<music_lib::ConfigCells>,
    library: Arc<RwLock<Option<LibraryState>>>,
    ready: Arc<Mutex<Vec<mpsc::Sender<()>>>>,
    events: EventPipeline,
    sorter: Sorter,
    data_dir: PathBuf,
    persistence: AtomicWriter,
) {
    while let Ok(task) = receiver.recv() {
        while receiver.try_recv().is_ok() {}

        match task {
            Task::IndexFiles => {
                match music_lib::load(
                    config.clone(),
                    data_dir.clone(),
                    events.clone(),
                    sorter.clone(),
                ) {
                    Ok(new_lib) => {
                        *library.write().unwrap() = Some(new_lib.clone());

                        // Announce only after publication. Consumers refresh from the library when
                        // they receive these, so it must be set first.
                        events.emit(crate::Event::LibraryChanged);
                        events.emit(crate::Event::LoadProgressChanged(music_lib::Progress::Done));

                        // Wake anyone waiting for the first install. A waiter either saw
                        // the state above and resolved on its own, or registered under
                        // the read lock before this write, so no wakeup can be lost.
                        for tx in std::mem::take(&mut *ready.lock().unwrap()) {
                            let _ = tx.send(());
                        }
                        let _ = save_library(&persistence, new_lib, data_dir.clone());
                    }
                    Err(e) => {
                        error!("Couldn't finish the indexing: {e}");
                    }
                }
            }
        }
    }

    info!("Task sender dropped, stopping dispatch");
}

/// Why reading tags from an audio file failed.
#[derive(Debug)]
pub enum Error {
    NoTagForFile(PathBuf),
    NoPrimaryTag,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::NoTagForFile(path) => write!(f, "Couldn't get the tag for file {path:?}"),
            Error::NoPrimaryTag => write!(f, "The file did not contain any tags"),
        }
    }
}

impl std::error::Error for Error {}

pub(crate) fn read_track_tag(path: &Path) -> Result<TaggedFile, Error> {
    match lofty::read_from_path(path) {
        Ok(tagged_file) => Ok(tagged_file),
        Err(e) => {
            if e.is_unknown_format() {
                info!("Likely not an audio file: {path:?}");
            } else {
                warn!("Could not get tags from file {path:?}: {e}");
            }
            Err(Error::NoTagForFile(path.to_path_buf()))
        }
    }
}

pub(crate) fn get_primary_tag(tagged_file: TaggedFile) -> Result<Tag, Error> {
    match tagged_file.primary_tag() {
        Some(tag) => Ok(tag.clone()),
        None => Err(Error::NoPrimaryTag),
    }
}

/// Reads the tagged files in parallel, reporting progress as it goes.
/// Indexes every candidate file in parallel and returns the tracks found.
///
/// An empty input is a valid empty index, not an error: an empty library is a valid state.
/// (Opening an empty directory as a URI is a deliberate user action and reports
/// `DirectoryWithNoTracks` from `open_uri` instead.)
fn index_files(
    files: Vec<PathBuf>,
    config: Arc<music_lib::ConfigCells>,
    events: EventPipeline,
) -> Vec<Track> {
    if files.is_empty() {
        return Vec::new();
    }

    let mut tracks = Mutex::new(Vec::with_capacity(files.len()));
    let next_index = AtomicUsize::new(0);
    let completed = AtomicUsize::new(0);
    let last_sent = AtomicUsize::new(0);

    let total = files.len();
    let report_every = (total / 100).max(1);

    events.emit(crate::Event::LoadProgressChanged(
        music_lib::Progress::Indexing { progress: 0.0 },
    ));

    std::thread::scope(|s| {
        let available_threads = config
            .indexer
            .indexing_intensity()
            .num_cores()
            .get()
            .min(files.len());

        for _ in 0..available_threads {
            s.spawn(|| {
                while let Some(file) = files.get(next_index.fetch_add(1, Ordering::Relaxed)) {
                    let tagged_file = match read_track_tag(file) {
                        Ok(file) => file,
                        Err(_) => {
                            continue;
                        }
                    };

                    let track = match Track::new(file.clone(), &tagged_file, config.clone()) {
                        Ok(track) => track,
                        Err(e) => {
                            warn!("Could not create a track struct: {e}");
                            continue;
                        }
                    };

                    let done = completed.fetch_add(1, Ordering::Relaxed) + 1;
                    let should_send = last_sent
                        .try_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
                            if done >= last + report_every {
                                Some(done)
                            } else {
                                None
                            }
                        })
                        .is_ok();

                    if should_send {
                        let progress = done as f32 / total as f32;

                        events.emit(crate::Event::LoadProgressChanged(
                            music_lib::Progress::Indexing { progress },
                        ));
                    }

                    tracks.lock().unwrap().push(track);
                }
            });
        }
    });

    tracks.get_mut().unwrap().shrink_to_fit();
    tracks.into_inner().unwrap()
}

/// Walks the music directory and turns every readable audio file into a track.
pub(crate) fn index(config: Arc<music_lib::ConfigCells>, events: EventPipeline) -> Vec<Track> {
    #[cfg(debug_assertions)]
    {
        warn!(
            "\x1b[1mINDEXER RUNNING IN DEBUG MODE\x1b[0m, image decoding will be EXTREMELY SLOW. Consider running Chilen in release mode for the initial indexing",
        );
    }

    let music_dir = config.music_dir().clone();

    events.emit(crate::Event::LoadProgressChanged(
        music_lib::Progress::FindingTracks,
    ));

    let files: Vec<_> = WalkDir::new(music_dir)
        .into_iter()
        .filter_map(|result| {
            let entry = match result {
                Ok(entry) => entry,
                Err(e) => {
                    warn!("Error while trying to access the file: {e}");
                    return None;
                }
            };

            match entry.metadata() {
                Ok(meta) => {
                    if meta.is_file() {
                        Some(PathBuf::from(entry.path()))
                    } else {
                        None
                    }
                }
                Err(e) => {
                    warn!("Could not get path metadata: {e}");
                    None
                }
            }
        })
        .collect();

    index_files(files, config, events)
}
