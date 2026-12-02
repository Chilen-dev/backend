use std::{num::NonZero, sync::RwLock, thread::available_parallelism};

use serde::{Deserialize, Serialize};

/// How many CPU cores should the indexer allocate.
///
/// At least one core will always be allocated.
#[derive(Default, Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IndexingIntensity {
    /// Use all available CPU cores.
    #[default]
    Fast,
    /// Use half the available CPU cores.
    Balanced,
    /// Use a quarter of the available CPU cores.
    Lightweight,
    /// Exact number of CPU cores to use.
    Exact(NonZero<usize>),
}

impl IndexingIntensity {
    /// Returns the number of CPU cores the indexer should use.
    pub(crate) fn num_cores(self) -> NonZero<usize> {
        let max_cores = available_parallelism().unwrap_or(NonZero::new(1).unwrap());
        match self {
            IndexingIntensity::Fast => max_cores,
            IndexingIntensity::Balanced => NonZero::new((max_cores.get() / 2).max(1)).unwrap(),
            IndexingIntensity::Lightweight => NonZero::new((max_cores.get() / 4).max(1)).unwrap(),
            IndexingIntensity::Exact(val) => val,
        }
    }
}

/// The configuration of the indexer.
///
/// This is only used when running the backend, you can later edit the properties by accessing the
/// [config](super::Indexer::config) on the indexer handle.
#[cfg_attr(test, derive(Default))]
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Config {
    /// How many CPU cores should the indexer allocate.
    pub indexing_intensity: IndexingIntensity,
}

/// Runtime-configurable properties of the [indexer](super::Indexer).
///
/// Set them by accessing [`Indexer::config`](super::Indexer::config).
#[derive(Debug)]
pub struct ConfigCells {
    indexing_intensity: RwLock<IndexingIntensity>,
}

impl From<Config> for ConfigCells {
    fn from(value: Config) -> Self {
        Self {
            indexing_intensity: value.indexing_intensity.into(),
        }
    }
}

impl ConfigCells {
    /// Returns the current [indexing intensity](IndexingIntensity) setting.
    pub fn indexing_intensity(&self) -> IndexingIntensity {
        *self.indexing_intensity.read().unwrap()
    }

    /// Sets a new [indexing intensity](IndexingIntensity) setting.
    ///
    /// This will be used the next time the indexer is requested to index the library source.
    pub fn set_indexing_intensity(&self, intensity: IndexingIntensity) {
        *self.indexing_intensity.write().unwrap() = intensity;
    }
}
