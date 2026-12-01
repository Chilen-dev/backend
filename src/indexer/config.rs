use std::sync::RwLock;

use serde::{Deserialize, Serialize};

/// Defines the intensity level for resource allocation during indexing.
///
/// The indexer will always allocate at least one CPU core.
#[derive(Default, Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IndexingIntensity {
    /// Use all available CPU cores.
    #[default]
    Fast,
    /// Use half the available CPU cores.
    Balanced,
    /// Use a quarter of the available CPU cores.
    Lightweight,
}

impl IndexingIntensity {
    /// Returns the percentage of available CPU cores the indexer should use.
    pub(crate) fn multiplier(&self) -> f32 {
        match self {
            IndexingIntensity::Fast => 1.0,
            IndexingIntensity::Balanced => 0.5,
            IndexingIntensity::Lightweight => 0.25,
        }
    }
}

#[cfg_attr(test, derive(Default))]
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Config {
    pub indexing_intensity: IndexingIntensity,
}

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
    pub fn indexing_intensity(&self) -> IndexingIntensity {
        *self.indexing_intensity.read().unwrap()
    }

    pub fn set_indexing_intensity(&self, intensity: IndexingIntensity) {
        *self.indexing_intensity.write().unwrap() = intensity;
    }
}
