use std::path::PathBuf;

use icu::locale::Locale;
use serde::{Deserialize, Serialize};

use crate::{
    InitError,
    music_lib::{self, covers},
    playback,
    utils::init_dir,
};

/// Backend configuration passed to [`Backend::new`](crate::Backend::new).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Config {
    pub cache_dir: PathBuf,
    pub data_dir: PathBuf,
    pub locale: Locale,
    pub playback: playback::Config,
    pub library: music_lib::Config,
    #[serde(default)]
    pub covers: covers::Config,
}

/// Resolved data and cache paths, immutable while the backend is running.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ResolvedPaths {
    pub(crate) cache_dir: PathBuf,
    pub(crate) data_dir: PathBuf,
}

impl ResolvedPaths {
    pub fn try_new(cache_dir: PathBuf, data_dir: PathBuf) -> Result<Self, InitError> {
        init_dir(&cache_dir, false).map_err(InitError::CacheDirInaccessible)?;
        init_dir(&data_dir, false).map_err(InitError::DataDirInaccessible)?;

        Ok(Self {
            cache_dir,
            data_dir,
        })
    }
}
