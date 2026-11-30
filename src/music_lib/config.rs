use std::sync::RwLock;

use serde::{Deserialize, Serialize};

#[cfg_attr(test, derive(Default))]
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Config {
    pub value_separators: ValueSeparators,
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

pub struct ConfigCells {
    value_separators: RwLock<ValueSeparators>,
}

impl From<Config> for ConfigCells {
    fn from(value: Config) -> Self {
        Self {
            value_separators: value.value_separators.into(),
        }
    }
}

impl ConfigCells {
    pub fn value_separators(&self) -> ValueSeparators {
        self.value_separators.read().unwrap().clone()
    }

    pub fn set_value_separators(&self, separators: ValueSeparators) {
        *self.value_separators.write().unwrap() = separators;
    }
}
