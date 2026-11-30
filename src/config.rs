use std::{path::PathBuf, sync::RwLock};

use icu::{
    collator::{Collator, options::CollatorOptions},
    locale::Locale,
};
use serde::{Deserialize, Serialize};

use crate::{
    InitError, indexer,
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
            cover_resolution: covers::CoverResolution::Low,
            max_extraction_threads: NonZero::new(1).unwrap(),
        },
    }))
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ResolvedPaths {
    cache_dir: PathBuf,
    data_dir: PathBuf,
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

/// Runtime-editable config properties.
pub struct ConfigCells {
    collator: Option<Collator>,
    music_dir: RwLock<PathBuf>,
    pub library: music_lib::ConfigCells,
    pub indexer: indexer::ConfigCells,
}

impl ConfigCells {
    pub fn try_new(config: Config) -> Result<Self, InitError> {
        init_dir(&config.music_dir, true).map_err(InitError::LibrarySourceUnreadable)?;

        let collator = Collator::try_new(config.locale.clone().into(), CollatorOptions::default())
            .map(|c| c.static_to_owned())
            .ok();

        Ok(Self {
            collator,
            music_dir: config.music_dir.into(),
            library: config.library.into(),
            indexer: config.indexer.into(),
        })
    }
}
