use std::{sync::RwLock, time::Duration};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Config {
    /// Minimum allowed player position where skipping to the previous track doesn't rewind the
    /// player position to the start of the track.
    ///
    /// Setting this to [`None`] disables the behavior completely.
    pub rewind_threshold: Option<Duration>,
}

pub(crate) struct ConfigCells {
    rewind_threshold: RwLock<Option<Duration>>,
}
