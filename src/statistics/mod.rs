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
    persistence::{Persistence, SaveJob, write_atomic},
    playback::QueueSource,
    statistics::state::{State, StateStored},
    utils::init_dir,
};

use log::{debug, error, info, trace};
use serde::{Deserialize, Serialize};

enum Command {
    Played { track: TrackId, queue: QueueSource },
    QueueStarted(QueueSource),
    Paused,
    Heartbeat,
    AttachLibrary(Arc<Library>),
    LibraryChanged,
    Shutdown,
}

#[derive(Debug)]
pub struct Statistics {
    state: Arc<RwLock<State>>,
    dispatch: Arc<mpsc::Sender<Command>>,
    handle: Mutex<Option<thread::JoinHandle<()>>>,
}

/// Returns the path of the statistics file for the day `time` falls on.
///
/// Statistics are collected per day: as time passes, one file would grow larger and
/// larger, leading to all sorts of issues, so one file per day completely alleviates
/// this issue by keeping every write small and sealed days immutable. The day is the
/// UTC day since the Unix epoch.
///
/// Each file is a full snapshot as of its last write that day: state intentionally
/// carries across days, and the payload's exact timestamps make any window derivable
/// (newest file = current truth; file N minus file N-1 = that day's activity).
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
            error!("Could not deserialize today's statistics file at {path:?}: {e}");
            None
        }
    }
}

impl Statistics {
    pub(super) fn try_new(data_dir: &Path, persistence: Persistence) -> Result<Self, Error> {
        let stats_dir = {
            let mut dir = data_dir.to_path_buf();
            dir.push("statistics");
            dir
        };
        if let Err(e) = init_dir(&stats_dir, false) {
            return Err(Error::StatsDirInaccessible(e.to_string()));
        }

        let state = Arc::new(RwLock::new(
            load_state(&stats_dir)
                .map(State::from_loaded)
                .unwrap_or(State::empty()),
        ));

        let (sender, receiver) = mpsc::channel();
        let sender = Arc::new(sender);

        let handle = {
            let state = state.clone();
            let stats_dir = stats_dir.clone();
            match thread::Builder::new()
                .name("statistics".to_owned())
                .spawn(move || stats_loop(receiver, stats_dir, state, persistence))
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
            dispatch: sender,
            handle,
        })
    }

    #[cfg(test)]
    pub(crate) fn mock() -> Self {
        let (sender, _receiver) = mpsc::channel();
        Self {
            state: Arc::new(RwLock::new(State::empty())),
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
    pub(crate) fn played(&self, track: TrackId, queue: QueueSource) {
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
    pub(crate) fn queue_started(&self, queue: QueueSource) {
        let _ = self.dispatch.send(Command::QueueStarted(queue));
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
    state: Arc<RwLock<State>>,
    persistence: Persistence,
) {
    const SAVE_INTERVAL: Duration = Duration::from_secs(30);
    let mut last_save: Option<SystemTime> = None;
    let mut last_path: Option<PathBuf> = None;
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
                persistence.forget(previous);
            }

            if let Some(bytes) = state_bytes(&state) {
                persistence.queue_save(SaveJob { path, bytes });
            }
        }
    }

    debug!("Statistics loop stopping, performing the final flush");
    if let Some(bytes) = state_bytes(&state) {
        let path = stats_file_path(&stats_dir, SystemTime::now());
        if let Err(e) = write_atomic(&path, &bytes) {
            error!("Could not flush the statistics data: {e}");
        }
    }

    trace!("Quit");
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
