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

/// Separator strings for splitting multi-value tags.
#[derive(Debug, Default, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ValueSeparators {
    /// Strings that split the artist tag.
    pub artist: Vec<String>,
    /// Strings that split the genre tag.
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

/// Rejects empty separator strings, which would split on every character.
fn validate_separators(separators: &ValueSeparators) -> Result<(), InitError> {
    if separators
        .artist
        .iter()
        .chain(separators.genre.iter())
        .any(|s| s.is_empty())
    {
        return Err(InitError::EmptyValueSeparator);
    }
    Ok(())
}

impl ConfigCells {
    pub(crate) fn try_new(config: Config) -> Result<Self, InitError> {
        validate_separators(&config.value_separators)?;

        if let Err(e) = init_dir(&config.music_dir, true) {
            let msg = format!("Failed to initialize the music library directory: {e}");
            error!("{msg}");
            return Err(InitError::LibrarySourceUnreadable(msg));
        }

        Ok(Self {
            value_separators: config.value_separators.into(),
            indexer: indexer::ConfigCells::new(config.indexer),
            music_dir: config.music_dir.into(),
        })
    }

    pub fn value_separators(&self) -> ValueSeparators {
        self.value_separators.read().unwrap().clone()
    }

    /// Sets the value separators, rejecting empty strings.
    pub fn set_value_separators(&self, separators: ValueSeparators) -> Result<(), InitError> {
        validate_separators(&separators)?;
        *self.value_separators.write().unwrap() = separators;
        Ok(())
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
