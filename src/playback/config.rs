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
    /// MPRIS settings; only present in builds with the `mpris` feature enabled, so this
    /// struct's shape follows the backend's feature set.
    #[cfg(feature = "mpris")]
    pub mpris: mpris::Config,
}

#[derive(Debug)]
pub struct ConfigCells {
    rewind_threshold: RwLock<Option<Duration>>,
}

impl ConfigCells {
    pub(crate) fn new(config: Config) -> Self {
        Self {
            rewind_threshold: config.rewind_threshold.into(),
        }
    }

    pub fn rewind_threshold(&self) -> Option<Duration> {
        *self.rewind_threshold.read().unwrap()
    }

    pub fn set_rewind_threshold(&self, threshold: Option<Duration>) {
        *self.rewind_threshold.write().unwrap() = threshold;
    }
}
