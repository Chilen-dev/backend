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
    /// A friendly name to identify the media player to users (eg: “VLC media player”).
    pub identity: String,
    /// The bus name suffix to be used with MPRIS.
    ///
    /// The resulting bus name will be `org.mpris.MediaPlayer2.<bus_name_suffix>`, where
    /// `<bus_name_suffix>` must be a unique identifier, such as one based on a UNIX process id.
    /// For example, this could be:
    ///
    /// - `org.mpris.MediaPlayer2.vlc.instance7389`
    ///
    /// **Note:** According to the D-Bus specification, the unique identifier “must only contain
    /// the ASCII characters \[A-Z\]\[a-z\]\[0-9\]_-” and “must not begin with a digit”.
    #[cfg(feature = "mpris")]
    pub identifier: String,
    pub cache_dir: PathBuf,
    pub data_dir: PathBuf,
    pub locale: Locale,
    pub playback: playback::Config,
    pub library: music_lib::Config,
    /// Runtime-editable cover configuration. See [`covers::Config`].
    #[serde(default)]
    pub covers: covers::Config,
}

#[cfg(test)]
pub(crate) fn testing_config() -> Config {
    use std::num::NonZero;

    use crate::{indexer, music_lib::ValueSeparators};

    Config {
        identity: "chilen_backend_test".to_string(),
        #[cfg(feature = "mpris")]
        identifier: "com.tpaau.chilen_backend_test".to_string(),
        cache_dir: PathBuf::new(),
        data_dir: PathBuf::new(),
        locale: "en-US".parse().unwrap(),
        playback: playback::Config {
            rewind_threshold: None,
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
