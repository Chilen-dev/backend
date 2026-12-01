use std::{sync::RwLock, time::Duration};

use serde::{Deserialize, Serialize};

#[cfg(feature = "mpris")]
use crate::playback::mpris;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Config {
    /// Minimum allowed player position where skipping to the previous track doesn't rewind the
    /// player position to the start of the track.
    ///
    /// Setting this to [`None`] disables the behavior completely.
    pub rewind_threshold: Option<Duration>,
    #[cfg(feature = "mpris")]
    pub mpris: mpris::Config,
}

#[derive(Debug)]
pub struct ConfigCells {
    rewind_threshold: RwLock<Option<Duration>>,
}

impl From<Config> for ConfigCells {
    fn from(value: Config) -> Self {
        Self {
            rewind_threshold: value.rewind_threshold.into(),
        }
    }
}

impl ConfigCells {
    pub fn rewind_threshold(&self) -> Option<Duration> {
        *self.rewind_threshold.read().unwrap()
    }

    pub fn set_rewind_threshold(&self, threshold: Option<Duration>) {
        *self.rewind_threshold.write().unwrap() = threshold;
    }
}
