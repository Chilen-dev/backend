use std::sync::RwLock;

use serde::{Deserialize, Serialize};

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

pub(crate) struct ConfigCells {
    value_separators: RwLock<ValueSeparators>,
}
