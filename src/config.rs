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

#[cfg(test)]
pub(crate) fn testing_config() -> Config {
    use std::num::NonZero;
    #[cfg(feature = "mpris")]
    use std::time::Duration;

    use crate::{indexer, music_lib::ValueSeparators};

    #[cfg(feature = "mpris")]
    use crate::playback::mpris;

    Config {
        cache_dir: PathBuf::new(),
        data_dir: PathBuf::new(),
        locale: "en-US".parse().unwrap(),
        playback: playback::Config {
            rewind_threshold: None,
            #[cfg(feature = "mpris")]
            mpris: mpris::Config {
                identity: "chilen_backend_test".to_string(),
                identifier: "com.tpaau.chilen_backend_test".to_string(),
                restart_cooldown: Duration::from_secs(5),
            },
        },
        library: music_lib::Config {
            value_separators: ValueSeparators::default(),
            music_dir: PathBuf::new(),
            indexer: indexer::Config::default(),
        },
        covers: covers::Config {
            format: covers::ImageFormat::Png,
            filter: image::imageops::FilterType::Nearest,
            thumbnail_resolution: NonZero::new(20).unwrap(),
            cover_resolution: covers::CoverResolution::Low,
            max_extraction_threads: NonZero::new(1).unwrap(),
        },
    }
}

/// Resolved data and cache paths, immutable while the backend is running.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ResolvedPaths {
    pub(crate) cache_dir: PathBuf,
    pub(crate) data_dir: PathBuf,
}

impl ResolvedPaths {
    pub fn try_new(cache_dir: PathBuf, data_dir: PathBuf) -> Result<Self, InitError> {
        init_dir(&cache_dir, false).map_err(InitError::CacheDirUnreadable)?;
        init_dir(&data_dir, false).map_err(InitError::DataDirUnreadable)?;

        Ok(Self {
            cache_dir,
            data_dir,
        })
    }
}
