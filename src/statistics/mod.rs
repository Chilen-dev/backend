mod state;

use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::{Arc, RwLock, mpsc},
    thread,
    time::{Duration, SystemTime},
};

use crate::{
    Error,
    music_lib::TrackId,
    persistence::{Persistence, SaveJob, write_atomic},
    playback::QueueSource,
    statistics::state::{State, StateStored},
    utils::init_dir,
};

use log::{debug, error, info, trace};
use serde::{Deserialize, Serialize};

enum Command {
    Played { track: TrackId, queue: QueueSource },
    Paused,
    Shutdown,
}

#[derive(Debug)]
pub struct Statistics {
    data_dir: PathBuf,
    state: Arc<RwLock<State>>,
    dispatch: Arc<mpsc::Sender<Command>>,
}

// TODO: The statistics mechanism must be aware of this so as not to carry stats from the previous day to the next one.
/// Returns the path to today's statistics file.
///
/// Statistics are collected per day, as with time, the size of the written file would grow larger
/// and larger, leading to all sorts of issues. Sawing one file per day completely alleviates
/// this issue.
fn stats_file_path(base: &Path) -> PathBuf {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let mut path = base.to_path_buf();
    path.push(format!("statistics-{millis}.json"));
    path
}

fn load_state(stats_dir: &Path) -> Option<StateStored> {
    let path = stats_file_path(stats_dir);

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

        if let Err(e) = {
            let state = state.clone();
            let data_dir = data_dir.to_path_buf();
            thread::Builder::new()
                .name("statistics".to_owned())
                .spawn(move || stats_loop(receiver, data_dir, state, persistence))
        } {
            return Err(Error::StatsFailed(e.to_string()));
        }

        Ok(Self {
            data_dir: data_dir.to_path_buf(),
            state,
            dispatch: sender,
        })
    }

    #[cfg(test)]
    pub(crate) fn mock() -> Self {
        let (sender, _receiver) = mpsc::channel();
        Self {
            state: Arc::new(RwLock::new(State::empty())),
            dispatch: Arc::new(sender),
            data_dir: PathBuf::new(),
        }
    }

    pub(crate) fn shutdown(&self) {
        let _ = self.dispatch.send(Command::Shutdown);

        debug!("Received the shutdown command, doing the final flush");

        if let Some(bytes) = state_bytes(&self.state)
            && let Err(e) = write_atomic(&stats_file_path(&self.data_dir), &bytes)
        {
            error!("Could not flush the stats data: {e}");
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
}

fn state_bytes(state: &Arc<RwLock<State>>) -> Option<Vec<u8>> {
    let state = state.read().unwrap().clone();
    let stored = StateStored::from(state);
    let mut bytes = Vec::new();
    if let Err(e) = stored.serialize(&mut serde_json::Serializer::new(&mut bytes)) {
        error!("Could not serialize the statistics data: {e}");
        return None;
    }
    Some(bytes)
}

fn stats_loop(
    receiver: mpsc::Receiver<Command>,
    data_dir: PathBuf,
    state: Arc<RwLock<State>>,
    persistence: Persistence,
) {
    const SAVE_INTERVAL: Duration = Duration::from_secs(30);
    let mut last_save: Option<SystemTime> = None;

    while let Ok(command) = receiver.recv() {
        let now = SystemTime::now();
        match command {
            Command::Played { track, queue } => {
                let mut state = state.write().unwrap();
                state.played(track, queue, now);
            }
            Command::Paused => {
                let mut state = state.write().unwrap();
                state.paused(now);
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

            if let Some(bytes) = state_bytes(&state) {
                persistence.queue_save(SaveJob {
                    path: stats_file_path(&data_dir),
                    bytes,
                });
            }
        }
    }

    trace!("Quit");
}
