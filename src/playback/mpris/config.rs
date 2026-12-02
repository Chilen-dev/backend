use std::{sync::RwLock, time::Duration};

use serde::{Deserialize, Serialize};

/// Configuration needed to launch the MPRIS server.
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
    pub identifier: String,
    pub restart_cooldown: Duration,
    // TODO: Those two are unused
    /// Whether clients can request the player to [quit](crate::Event::Quit).
    pub can_quit: bool,
    /// Whether clients can request the player to [raise](crate::Event::Raise).
    pub can_raise: bool,
    /// Whether clients can request the player to [toggle fullscreen mode](crate::Event::SetFullscreen).
    pub can_set_fullscreen: bool,
}

/// The runtime-configurable properties of an [`MprisServer`](super::MprisServer).
#[derive(Debug)]
pub struct ConfigCells {
    identity: RwLock<String>,
    identifier: RwLock<String>,
    can_quit: RwLock<bool>,
    can_raise: RwLock<bool>,
    can_set_fullscreen: RwLock<bool>,
    restart_cooldown: RwLock<Duration>,
}

impl From<Config> for ConfigCells {
    fn from(value: Config) -> Self {
        Self {
            identity: value.identity.into(),
            identifier: value.identifier.into(),
            can_quit: value.can_quit.into(),
            can_raise: value.can_raise.into(),
            can_set_fullscreen: value.can_set_fullscreen.into(),
            restart_cooldown: value.restart_cooldown.into(),
        }
    }
}

impl ConfigCells {
    pub fn identity(&self) -> String {
        self.identity.read().unwrap().clone()
    }

    pub fn set_identity(&self, identity: String) {
        *self.identity.write().unwrap() = identity;
    }

    pub fn identifier(&self) -> String {
        self.identifier.read().unwrap().clone()
    }

    pub fn set_identifier(&self, identifier: String) {
        *self.identifier.write().unwrap() = identifier;
    }

    pub fn can_quit(&self) -> bool {
        *self.can_quit.read().unwrap()
    }

    pub fn set_can_quit(&self, can_quit: bool) {
        *self.can_quit.write().unwrap() = can_quit;
    }

    pub fn can_raise(&self) -> bool {
        *self.can_raise.read().unwrap()
    }

    pub fn set_can_raise(&self, can_raise: bool) {
        *self.can_raise.write().unwrap() = can_raise;
    }

    pub fn can_set_fullscreen(&self) -> bool {
        *self.can_set_fullscreen.read().unwrap()
    }

    pub fn set_can_set_fullscreen(&self, can_set_fullscreen: bool) {
        *self.can_set_fullscreen.write().unwrap() = can_set_fullscreen;
    }

    pub fn restart_cooldown(&self) -> Duration {
        *self.restart_cooldown.read().unwrap()
    }

    pub fn set_restart_cooldown(&self, restart_cooldown: Duration) {
        *self.restart_cooldown.write().unwrap() = restart_cooldown;
    }
}
