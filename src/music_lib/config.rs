use std::{path::PathBuf, sync::RwLock};

use log::error;
use serde::{Deserialize, Serialize};

use crate::{InitError, music_lib::indexer, utils::init_dir};

#[cfg_attr(test, derive(Default))]
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Config {
    pub indexer: indexer::Config,
    pub value_separators: ValueSeparators,
    // TODO: Support for multiple music library directories
    pub music_dir: PathBuf,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ValueSeparators {
    pub artist: Vec<String>,
    pub genre: Vec<String>,
}

impl ValueSeparators {
    pub fn new(separators: Vec<String>) -> Self {
        Self {
            artist: separators.clone(),
            genre: separators,
        }
    }
}

#[derive(Debug)]
pub struct ConfigCells {
    value_separators: RwLock<ValueSeparators>,
    music_dir: RwLock<PathBuf>,
    pub indexer: indexer::ConfigCells,
}

impl ConfigCells {
    pub(crate) fn try_new(config: Config) -> Result<Self, InitError> {
        if let Err(e) = init_dir(&config.music_dir, true) {
            let msg = format!("Failed to initialize the music library directory: {e}");
            error!("{msg}");
            return Err(InitError::LibrarySourceUnreadable(msg));
        }

        Ok(Self {
            value_separators: config.value_separators.into(),
            indexer: config.indexer.into(),
            music_dir: config.music_dir.into(),
        })
    }
}

impl ConfigCells {
    pub fn value_separators(&self) -> ValueSeparators {
        self.value_separators.read().unwrap().clone()
    }

    pub fn set_value_separators(&self, separators: ValueSeparators) {
        *self.value_separators.write().unwrap() = separators;
    }

    pub fn music_dir(&self) -> PathBuf {
        self.music_dir.read().unwrap().clone()
    }

    pub fn set_music_dir(&self, dir: PathBuf) -> Result<(), InitError> {
        if let Err(e) = init_dir(&dir, true) {
            let msg = format!("Failed to initialize the music library directory: {e}");
            error!("{msg}");
            return Err(InitError::LibrarySourceUnreadable(msg));
        }

        *self.music_dir.write().unwrap() = dir;

        Ok(())
    }
}
