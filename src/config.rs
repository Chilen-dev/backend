use std::path::PathBuf;

use icu::{collator::Collator, locale::Locale};
use serde::{Deserialize, Serialize};

use crate::{
    indexer,
    music_lib::{self, covers},
    playback,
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
    // TODO: Support for multiple music library directories
    pub music_dir: PathBuf,
    pub data_dir: PathBuf,
    pub locale: Locale,
    pub playback: playback::Config,
    pub library: music_lib::Config,
    pub indexer: indexer::Config,
    /// Runtime-editable cover configuration. See [`covers::Config`].
    #[serde(default)]
    pub covers: covers::Config,
}

#[cfg(test)]
pub(crate) fn testing_init_config() {
    use std::{num::NonZero, sync::Arc};

    use crate::{indexer, music_lib::ValueSeparators};

    *crate::CONFIG.write().unwrap() = Some(Arc::new(Config {
        identity: "Chilen".to_string(),
        #[cfg(feature = "mpris")]
        identifier: "com.tpaau.Chilen".to_string(),
        cache_dir: PathBuf::new(),
        music_dir: PathBuf::new(),
        data_dir: PathBuf::new(),
        locale: "en-US".parse().unwrap(),
        playback: playback::Config {
            rewind_threshold: None,
        },
        library: music_lib::Config {
            value_separators: ValueSeparators::default(),
        },
        indexer: indexer::Config::default(),
        covers: covers::Config {
            format: covers::ImageFormat::Png,
            filter: image::imageops::FilterType::Nearest,
            thumbnail_resolution: NonZero::new(20).unwrap(),
            resolution: covers::CoverResolution::Low,
            max_extraction_threads: NonZero::new(1).unwrap(),
        },
    }))
}

pub(crate) struct ResolvedPaths {
    pub cache_dir: PathBuf,
    pub music_dir: PathBuf,
    pub data_dir: PathBuf,
}

/// Runtime-editable config properties.
pub(crate) struct ConfigCells {
    pub collator: Option<Collator>,
    pub playback: playback::ConfigCells,
    pub library: music_lib::ConfigCells,
    pub indexer: indexer::ConfigCells,
    pub covers: covers::ConfigCells,
}
