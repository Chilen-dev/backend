mod state;

use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock, mpsc},
    thread,
    time::{Duration, SystemTime},
};

use crate::{
    Error,
    music_lib::{Library, TrackId},
    playback::QueueSourceKey,
    statistics::state::{State, StateStored},
    utils::init_dir,
};

use bg_atomic_writer::{AtomicWriter, SaveJob};
use log::{debug, error, info, trace, warn};
use serde::{Deserialize, Serialize};

pub use state::{FavoritesRef, LibrarySnapshot, Listened, PlaylistRef, QueueEvent};

enum Command {
    Played {
        track: TrackId,
        queue: QueueSourceKey,
    },
    QueueStarted(QueueSourceKey),
    Paused,
    Heartbeat,
    AttachLibrary(Arc<Library>),
    LibraryChanged,
    Purge,
    Shutdown,
}

#[derive(Debug)]
pub struct Statistics {
    state: Arc<RwLock<State>>,
    /// Where the day files live.
    stats_dir: PathBuf,
    dispatch: Arc<mpsc::Sender<Command>>,
    handle: Mutex<Option<thread::JoinHandle<()>>>,
}

/// Returns the path of the statistics file for the day `time` falls on.
///
/// Statistics are collected per day: as time passes, one file would grow larger and
/// larger, leading to all sorts of issues, so one file per day completely alleviates
/// this issue by keeping every write small and sealed days immutable. The day is the
/// UTC day since the Unix epoch.
fn stats_file_path(base: &Path, time: SystemTime) -> PathBuf {
    let days = time
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        / 86_400;
    let (year, month, day) = civil_from_days(days as u32);
    let mut path = base.to_path_buf();
    path.push(format!("statistics-{year:04}-{month:02}-{day:02}.json"));
    path
}

/// Converts days since the Unix epoch into a `(year, month, day)` tuple: the inverse of
/// the well-known `days_from_civil` algorithm. UTC only, no time zones involved.
fn civil_from_days(days: u32) -> (i64, u32, u32) {
    let z = i64::from(days) + 719_468;
    let era = (if z >= 0 { z } else { z - 146_096 }) / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if month <= 2 { year + 1 } else { year }, month, day)
}

fn load_state(stats_dir: &Path) -> Option<StateStored> {
    let path = stats_file_path(stats_dir, SystemTime::now());

    let mut buf = Vec::new();
    let mut file = match File::open(&path) {
        Ok(h) => h,
        Err(e) => {
            if e.kind() == std::io::ErrorKind::NotFound {
                info!("The statistics file for today doesn't exist, aborting");
            } else {
                error!("Could not open today's statistics file at {path:?}: {e}");
            }
            return None;
        }
    };
    if let Err(e) = file.read_to_end(&mut buf) {
        error!("Could not read today's statistics file at {path:?}: {e}");
        return None;
    };

    match StateStored::deserialize(&mut serde_json::Deserializer::from_slice(&buf)) {
        Ok(state) => Some(state),
        Err(e) => {
            error!("Could not decode the statistics file at {path:?}: {e}");
            None
        }
    }
}

/// Reads and deserializes one day file. Missing is normal; unreadable or corrupt content logs and
/// returns `None`, so callers fall back or start fresh.
fn parse_state(path: &Path) -> Option<StateStored> {
    let mut buf = Vec::new();
    let mut file = match File::open(path) {
        Ok(h) => h,
        Err(e) => {
            if e.kind() == std::io::ErrorKind::NotFound {
                info!("No statistics file at {path:?}");
            } else {
                error!("Could not open the statistics file at {path:?}: {e}");
            }
            return None;
        }
    };
    if let Err(e) = file.read_to_end(&mut buf) {
        error!("Could not read the statistics file at {path:?}: {e}");
        return None;
    }

    match StateStored::deserialize(&mut serde_json::Deserializer::from_slice(&buf)) {
        Ok(state) => Some(state),
        Err(e) => {
            error!("Could not decode the statistics file at {path:?}: {e}");
            None
        }
    }
}

/// The name of the day file covering `at`'s day.
fn day_name(stats_dir: &Path, at: SystemTime) -> Option<String> {
    stats_file_path(stats_dir, at)
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
}

/// Every day file in `stats_dir`, sorted chronologically (zero-padded date names sort
/// lexicographically; quarantine and temporary names never match the suffix).
fn all_day_files(stats_dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(stats_dir) else {
        error!("Could not list the statistics directory {stats_dir:?}");
        return Vec::new();
    };
    let mut files: Vec<PathBuf> = entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("statistics-") && name.ends_with(".json"))
        })
        .collect();
    files.sort();
    files
}

/// The newest readable state at or before `at`'s day. A day without writes left the
/// state unchanged (every write carries the snapshot forward), so the previous file is
/// the truth across such gaps; corrupt files fall through to the next earlier one.
/// Historical snapshot reads only: startup hydrates today's file alone.
fn load_state_at_or_before(stats_dir: &Path, at: SystemTime) -> Option<StateStored> {
    let target_name = day_name(stats_dir, at)?;
    let mut candidates: Vec<PathBuf> = all_day_files(stats_dir)
        .into_iter()
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| *name <= *target_name)
        })
        .collect();
    if candidates.is_empty() {
        info!("No statistics file at or before {target_name}");
        return None;
    }
    candidates.reverse();
    for path in candidates {
        if let Some(state) = parse_state(&path) {
            return Some(state);
        }
        warn!(
            "Falling back to an earlier statistics file after an unreadable {}",
            path.display()
        );
    }
    None
}

impl Statistics {
    pub(super) fn try_new(data_dir: &Path, persistence: AtomicWriter) -> Result<Self, Error> {
        let stats_dir = {
            let mut dir = data_dir.to_path_buf();
            dir.push("statistics");
            dir
        };
        if let Err(e) = init_dir(&stats_dir, false) {
            return Err(Error::StatsDirInaccessible(e.to_string()));
        }

        let loaded = load_state(&stats_dir);
        let initial_path = loaded
            .is_some()
            .then(|| stats_file_path(&stats_dir, SystemTime::now()));
        let state = Arc::new(RwLock::new(
            loaded.map(State::from_loaded).unwrap_or(State::empty()),
        ));

        let (sender, receiver) = mpsc::channel();
        let sender = Arc::new(sender);

        let handle = {
            let state = state.clone();
            let stats_dir = stats_dir.clone();
            match thread::Builder::new()
                .name("statistics".to_owned())
                .spawn(move || stats_loop(receiver, stats_dir, initial_path, state, persistence))
            {
                Ok(handle) => Mutex::new(Some(handle)),
                Err(e) => {
                    error!("Couldn't start the statistics loop: {e}");
                    return Err(Error::StatsFailed(e.to_string()));
                }
            }
        };

        Ok(Self {
            state,
            stats_dir,
            dispatch: sender,
            handle,
        })
    }

    #[cfg(test)]
    pub(crate) fn mock() -> Self {
        let (sender, _receiver) = mpsc::channel();
        Self {
            state: Arc::new(RwLock::new(State::empty())),
            stats_dir: PathBuf::new(),
            dispatch: Arc::new(sender),
            handle: Mutex::new(None),
        }
    }

    /// Asks the statistics loop to drain everything queued before the shutdown, flush
    /// the drained state, and waits for it.
    ///
    /// The final flush belongs to the loop: it is the single writer, so flushing here
    /// would race commands the loop has not consumed yet.
    pub(crate) fn shutdown(&self) {
        let _ = self.dispatch.send(Command::Shutdown);
        if let Some(handle) = self.handle.lock().unwrap().take()
            && let Err(e) = handle.join()
        {
            error!("The statistics loop panicked during shutdown: {e:?}");
        }
    }

    /// A track was played.
    pub(crate) fn played(&self, track: TrackId, queue: QueueSourceKey) {
        let _ = self.dispatch.send(Command::Played { track, queue });
    }

    /// The playback was paused.
    pub(crate) fn paused(&self) {
        let _ = self.dispatch.send(Command::Paused);
    }

    /// Playback continued: closes the open listening span so a later sleep or silent
    /// stop cannot grow it into hours of dead air.
    pub(crate) fn heartbeat(&self) {
        let _ = self.dispatch.send(Command::Heartbeat);
    }

    /// Hands the loop the library to snapshot; sent before indexing starts, so channel
    /// order puts it ahead of every later library change.
    pub(crate) fn attach_library(&self, library: Arc<Library>) {
        let _ = self.dispatch.send(Command::AttachLibrary(library));
    }

    /// The library was loaded or changed: the loop re-snapshots its track ids.
    pub(crate) fn library_changed(&self) {
        let _ = self.dispatch.send(Command::LibraryChanged);
    }

    /// A queue started: recorded as an explicit queue-set event ("this playlist was
    /// played"), separate from the per-track listening spans.
    pub(crate) fn queue_started(&self, queue: QueueSourceKey) {
        let _ = self.dispatch.send(Command::QueueStarted(queue));
    }

    /// Clears all statistics: activity and the library snapshot.
    ///
    /// This method doesn't block - the background worker executes the command.
    pub fn request_purge(&self) {
        let _ = self.dispatch.send(Command::Purge);
    }

    /// Lifetime listening across every day bucket, sorted by total descending.
    pub fn listening_totals(&self) -> Vec<Listened> {
        StateStored::summed_listening(&self.parts_in(None, None))
    }

    /// The listening recorded in `[from, to]`, sorted by total descending.
    ///
    /// Day granularity: each file is one whole day, so partial-day bounds snap to file
    /// days (the same convention as the cover recency table).
    pub fn listening_between(&self, from: SystemTime, to: SystemTime) -> Vec<Listened> {
        StateStored::summed_listening(&self.parts_in(Some(from), Some(to)))
    }

    /// Queue starts with `at` in `[from, to]`, oldest first.
    pub fn queue_events_between(&self, from: SystemTime, to: SystemTime) -> Vec<QueueEvent> {
        StateStored::concat_queue_events(&self.parts_in(Some(from), Some(to)), from, to)
    }

    /// The current library snapshot.
    pub fn library_snapshot(&self) -> Option<LibrarySnapshot> {
        StateStored::from(&*self.state.read().unwrap()).snapshot()
    }

    /// The library snapshot as of `at`.
    ///
    /// The nearest earlier day file, or [`None`] before the first save ever.
    pub fn library_snapshot_at(&self, at: SystemTime) -> Option<LibrarySnapshot> {
        load_state_at_or_before(&self.stats_dir, at)?.snapshot()
    }

    /// Day buckets covering `[from, to]` (`None` = unbounded).
    fn parts_in(&self, from: Option<SystemTime>, to: Option<SystemTime>) -> Vec<StateStored> {
        let Some(today_name) = day_name(&self.stats_dir, SystemTime::now()) else {
            return Vec::new();
        };
        let from_name = from.and_then(|at| day_name(&self.stats_dir, at));
        let to_name = to.and_then(|at| day_name(&self.stats_dir, at));
        let mut parts = Vec::new();
        for path in all_day_files(&self.stats_dir) {
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if from_name.as_deref().is_some_and(|bound| name < bound) {
                continue;
            }
            if to_name.as_deref().is_some_and(|bound| name > bound) {
                continue;
            }
            if name == today_name {
                continue;
            }
            if let Some(state) = parse_state(&path) {
                parts.push(state);
            } else {
                warn!(
                    "Skipping an unreadable statistics file at {}",
                    path.display()
                );
            }
        }
        let touches_today = from_name.as_deref().is_none_or(|f| *f <= *today_name)
            && to_name.as_deref().is_none_or(|t| *t >= *today_name);
        if touches_today {
            parts.push(StateStored::from(&*self.state.read().unwrap()));
        }
        parts
    }
}

fn state_bytes(state: &Arc<RwLock<State>>) -> Option<Vec<u8>> {
    let stored = StateStored::from(&*state.read().unwrap());
    let mut bytes = Vec::new();
    if let Err(e) = stored.serialize(&mut serde_json::Serializer::new(&mut bytes)) {
        error!("Could not serialize the statistics data: {e}");
        return None;
    }
    Some(bytes)
}

fn stats_loop(
    receiver: mpsc::Receiver<Command>,
    stats_dir: PathBuf,
    initial_path: Option<PathBuf>,
    state: Arc<RwLock<State>>,
    persistence: AtomicWriter,
) {
    const SAVE_INTERVAL: Duration = Duration::from_secs(30);
    let mut last_save: Option<SystemTime> = None;
    // Baseline: the file the startup load came from, so the first save of a session
    // that loaded yesterday's bucket across midnight still detects the rollover.
    let mut last_path = initial_path;
    let mut library: Option<Arc<Library>> = None;

    while let Ok(command) = receiver.recv() {
        let now = SystemTime::now();
        match command {
            Command::Played { track, queue } => {
                let mut state = state.write().unwrap();
                state.played(track, queue, now);
            }
            Command::QueueStarted(queue) => {
                let mut state = state.write().unwrap();
                state.queue_started(queue, now);
            }
            Command::Paused => {
                let mut state = state.write().unwrap();
                state.paused(now);
            }
            Command::Heartbeat => {
                let mut state = state.write().unwrap();
                state.heartbeat(now);
            }
            Command::AttachLibrary(attached) => {
                library = Some(attached);
            }
            Command::LibraryChanged => {
                if let Some(library) = &library {
                    let live = library.state.read().unwrap();
                    if let Some(live) = live.as_ref() {
                        state.write().unwrap().set_library_contents(live);
                    } else {
                        error!("The library state is not initialized");
                    }
                } else {
                    error!("The library handle was never assigned");
                }
            }
            Command::Purge => {
                *state.write().unwrap() = State::empty();
                for path in all_day_files(&stats_dir) {
                    let _ = std::fs::remove_file(&path);
                    persistence.forget(path);
                }
                if let Some(bytes) = state_bytes(&state) {
                    persistence.schedule_write(SaveJob {
                        path: stats_file_path(&stats_dir, SystemTime::now()),
                        bytes,
                    });
                }
                debug!("Statistics purged");
            }
            Command::Shutdown => {
                break;
            }
        }

        let should_save = last_save
            .map(|s| {
                now.duration_since(s)
                    .map(|v| v > SAVE_INTERVAL)
                    .unwrap_or_default()
            })
            .unwrap_or(true);

        if should_save {
            last_save = Some(now);

            let path = stats_file_path(&stats_dir, now);
            if last_path.as_deref() != Some(path.as_path())
                && let Some(previous) = last_path.replace(path.clone())
            {
                // Day rollover: yesterday's bucket is already sealed in its own file,
                // the saver's copy of that path is released, and this save starts the
                // new day's bucket (the library snapshot carries over).
                persistence.forget(previous);
                state.write().unwrap().start_new_day();
            }

            if let Some(bytes) = state_bytes(&state) {
                persistence.schedule_write(SaveJob { path, bytes });
            }
        }
    }

    debug!("Statistics loop stopping, performing the final flush");
    if let Some(bytes) = state_bytes(&state) {
        let path = stats_file_path(&stats_dir, SystemTime::now());
        if let Err(e) = crate::utils::write_atomic(&path, &bytes) {
            error!("Could not flush the statistics data: {e}");
        }
    }

    trace!("Quit");
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::music_lib::LibraryState;

    #[test]
    fn civil_from_days_matches_known_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(10_957), (2000, 1, 1));
        assert_eq!(civil_from_days(19_723), (2024, 1, 1));
    }

    #[test]
    fn day_paths_are_stable_within_a_day() {
        let base = Path::new("/stats");
        let morning = SystemTime::UNIX_EPOCH + Duration::from_secs(86_400 * 19_723 + 3_600);
        let evening = SystemTime::UNIX_EPOCH + Duration::from_secs(86_400 * 19_723 + 82_800);
        let next_day = SystemTime::UNIX_EPOCH + Duration::from_secs(86_400 * 19_724);

        assert_eq!(
            stats_file_path(base, morning),
            stats_file_path(base, evening),
            "two moments of the same UTC day must share one path"
        );
        assert_ne!(
            stats_file_path(base, evening),
            stats_file_path(base, next_day)
        );
        assert_eq!(
            stats_file_path(base, morning),
            Path::new("/stats/statistics-2024-01-01.json")
        );
    }

    /// A unique scratch directory, so test runs never clobber each other's leftovers.
    fn scratch_stats_dir(name: &str) -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("chilen-stats-{name}-{unique}"));
        std::fs::create_dir_all(&dir).expect("Couldn't create the scratch dir");
        dir
    }

    #[test]
    fn startup_hydrates_todays_file_only() {
        let dir = scratch_stats_dir("startup");
        let yesterday = SystemTime::UNIX_EPOCH + Duration::from_secs(86_400);

        let mut old = State::empty();
        old.played(TrackId(1), QueueSourceKey::None, SystemTime::UNIX_EPOCH);
        old.paused(SystemTime::UNIX_EPOCH + Duration::from_secs(10));
        let bytes = serde_json::to_vec(&StateStored::from(&old)).expect("serialize");
        std::fs::write(stats_file_path(&dir, yesterday), bytes).expect("write");

        assert!(
            load_state(&dir).is_none(),
            "sealed days must not hydrate into memory"
        );

        let mut current = State::empty();
        current.queue_started(
            QueueSourceKey::Library,
            SystemTime::UNIX_EPOCH + Duration::from_secs(999),
        );
        let bytes = serde_json::to_vec(&StateStored::from(&current)).expect("serialize");
        std::fs::write(stats_file_path(&dir, SystemTime::now()), bytes).expect("write");

        let loaded = load_state(&dir).expect("today's file loads");
        assert_eq!(loaded.queue_events.len(), 1, "today's bucket comes back");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn snapshot_queries_skip_gaps_and_corrupt_files() {
        let dir = scratch_stats_dir("snapshot");
        let day_one = SystemTime::UNIX_EPOCH + Duration::from_secs(86_400);
        let day_two = day_one + Duration::from_secs(86_400);
        let day_three = day_two + Duration::from_secs(86_400);

        let mut lib = LibraryState::new_testing(Vec::new());
        lib.create_playlist("keeper", None)
            .expect("Couldn't create");
        let mut live = State::empty();
        live.set_library_contents(&lib);
        let bytes = serde_json::to_vec(&StateStored::from(&live)).expect("serialize");
        std::fs::write(stats_file_path(&dir, day_one), bytes).expect("write");
        std::fs::write(stats_file_path(&dir, day_two), b"{corrupt").expect("write");

        let stats = Statistics {
            state: Arc::new(RwLock::new(State::empty())),
            stats_dir: dir.clone(),
            dispatch: Arc::new(mpsc::channel().0),
            handle: Mutex::new(None),
        };

        let snapshot = stats
            .library_snapshot_at(day_three)
            .expect("the nearest earlier readable file");
        assert_eq!(snapshot.playlists[0].name, "keeper");
        assert!(
            stats.library_snapshot_at(SystemTime::UNIX_EPOCH).is_none(),
            "nothing before the first save"
        );
        assert!(stats.library_snapshot().is_none(), "memory has no snapshot");

        let hydrated = Statistics {
            state: Arc::new(RwLock::new(live)),
            stats_dir: dir.clone(),
            dispatch: Arc::new(mpsc::channel().0),
            handle: Mutex::new(None),
        };
        let memory = hydrated.library_snapshot().expect("memory snapshot");
        assert_eq!(memory.playlists[0].name, "keeper");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
