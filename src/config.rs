use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::{
    InitError,
    music_lib::{self, covers},
    playback,
    utils::init_dir,
};

pub use icu::locale::Locale;

/// Backend configuration passed to [`Backend::run`](crate::Backend::run).
///
/// Parts of the backend config can be modified with appropriate setter methods, while this struct
/// is *only* used during initialization.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Config {
    /// The cache directory for the backend.
    ///
    /// This property can't be modified at runtime. If the directory is not writable the backend
    /// will throw an error at startup.
    pub cache_dir: PathBuf,
    /// The data directory for the backend.
    ///
    /// This property can't be modified at runtime. If the directory is not writable the backend
    /// will throw an error at startup.
    pub data_dir: PathBuf,
    /// The locale used for localized [sorting](crate::music_lib::sorting).
    ///
    /// This property can't directly be modified at runtime, however the collator constructed form
    /// the locale can, which is effectively the same.
    pub locale: Locale,
    /// The config of the [playback](playback) module.
    pub playback: playback::Config,
    /// The config of the [library](music_lib) module.
    pub library: music_lib::Config,
    /// The config of the [covers](covers) module.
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
