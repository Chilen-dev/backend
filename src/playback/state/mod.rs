//! State management of the player.

pub(crate) mod persistence;
#[cfg(test)]
mod tests;

use std::{
    sync::{Arc, LazyLock, RwLock, RwLockReadGuard, RwLockWriteGuard},
    thread,
    time::Duration,
};

use log::{error, trace};

use rand::seq::SliceRandom;
use std::ops::{Deref, DerefMut};

use crate::{
    Error, event_pipeline,
    music_lib::Track,
    playback::{LoopState, PlaybackState, PlayerVolume, Queue, QueueSource, ShuffleState},
};

#[cfg(feature = "mpris")]
use crate::playback::mpris;

#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    Initialized(PlayerState),
    PositionChanged(usize),
    PlayerPositionChanged(Duration),
    PlayerVolumeChanged(PlayerVolume),
    PlaybackStateChanged(PlaybackState),
    // Sometimes things need to arrive all at once to prevent issues.
    TracksChanged {
        position: usize,
        tracks: Vec<Arc<Track>>,
        shuffled_indices: Vec<usize>,
    },
    ShuffledTrackIndicesChanged(Vec<usize>),
    QueueSourceChanged(QueueSource),
    ShuffleStateChanged(ShuffleState),
    LoopStateChanged(LoopState),
}

impl Event {
    fn emit(self) {
        event_pipeline::emit(crate::Event::Playback(self));
    }
}

/// Data structure used to store playback state on the disc and in the RAM at runtime.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PlayerState {
    /// The index of the current track.
    ///
    /// It can either point to the `tracks` variable or `shuffled_tracks` is shuffle is supported
    /// and set to [`ShuffleState::On`].
    pub position: usize,
    pub player_position: Duration,
    pub player_volume: PlayerVolume,
    pub playback_state: PlaybackState,
    pub tracks: Vec<Arc<Track>>,
    pub shuffled_track_indices: Vec<usize>,
    pub queue_source: QueueSource,
    pub shuffle_state: ShuffleState,
    pub loop_state: LoopState,
}

impl PlayerState {
    pub fn queue_empty(&self) -> bool {
        self.tracks.is_empty()
    }

    pub fn current(&self) -> Option<&Arc<Track>> {
        match self.shuffle_state {
            ShuffleState::Off => {
                return self.tracks.get(self.position);
            }
            ShuffleState::On => {
                if let Some(index) = self.shuffled_track_indices.get(self.position) {
                    return self.tracks.get(*index);
                }
            }
        }
        None
    }

    /// Returns the index of the current track in the *unshuffled* queue.
    ///
    /// If the queue is not shuffled, this will simply return the
    /// [position](PlayerState::position) of the player. Otherwise, it will return the index
    /// attached to the current track.
    ///
    /// Returns [`None`] if the index is out of bounds.
    pub fn real_track_index(&self, index: usize) -> Option<usize> {
        match self.shuffle_state {
            ShuffleState::Off => {
                if index >= self.tracks.len() {
                    None
                } else {
                    Some(index)
                }
            }
            ShuffleState::On => self.shuffled_track_indices.get(index).copied(),
        }
    }

    pub fn can_seek(&self) -> bool {
        self.playback_state != PlaybackState::Stopped
    }

    pub fn can_play(&self) -> bool {
        // MPRIS `CanPlay` is a capability ("there is a current track"), not "nothing is playing"
        self.position < self.tracks.len()
    }

    pub fn can_pause(&self) -> bool {
        self.playback_state == PlaybackState::Playing
    }

    pub fn can_toggle_playing(&self) -> bool {
        match self.playback_state {
            PlaybackState::Playing => self.can_pause(),
            PlaybackState::Paused | PlaybackState::Stopped => self.can_play(),
        }
    }

    pub fn can_go_next(&self) -> bool {
        match self.loop_state {
            LoopState::Off => !self.tracks.is_empty() && self.position < self.tracks.len() - 1,
            _ => !self.tracks.is_empty(),
        }
    }

    pub fn can_go_previous(&self) -> bool {
        match self.loop_state {
            LoopState::Off => !self.tracks.is_empty() && self.position > 0,
            _ => !self.tracks.is_empty(),
        }
    }

    pub fn is_playing(&self) -> bool {
        self.playback_state == PlaybackState::Playing
    }

    pub fn is_paused(&self) -> bool {
        self.playback_state == PlaybackState::Paused
    }

    pub fn stopped(&self) -> bool {
        self.playback_state == PlaybackState::Stopped
    }

    pub fn shuffle_enabled(&self) -> bool {
        self.shuffle_state.enabled()
    }

    pub fn handle_event(&mut self, event: Event) {
        match event {
            Event::Initialized(player_state) => *self = player_state,
            Event::PositionChanged(pos) => self.position = pos,
            Event::PlayerPositionChanged(player_position) => self.player_position = player_position,
            Event::PlayerVolumeChanged(player_volume) => self.player_volume = player_volume,
            Event::PlaybackStateChanged(playback_state) => self.playback_state = playback_state,
            Event::ShuffleStateChanged(shuffle_state) => self.shuffle_state = shuffle_state,
            Event::LoopStateChanged(loop_state) => self.loop_state = loop_state,
            Event::TracksChanged {
                position,
                tracks,
                shuffled_indices,
            } => {
                self.position = position;
                self.tracks = tracks;
                self.shuffled_track_indices = shuffled_indices;
            }
            Event::QueueSourceChanged(queue_source) => self.queue_source = queue_source,
            Event::ShuffledTrackIndicesChanged(indices) => self.shuffled_track_indices = indices,
        }
    }

    pub(crate) fn on_playback_state_changed(&self) {
        trace!("Playback state changed: {:?}", self.playback_state);

        Event::PlaybackStateChanged(self.playback_state).emit();

        #[cfg(feature = "mpris")]
        {
            use mpris_server::Property;
            mpris::update_properties(vec![
                Property::PlaybackStatus(mpris::playback_state_2_mpris(&self.playback_state)),
                Property::CanPlay(self.can_play()),
                Property::CanPause(self.can_pause()),
                Property::CanSeek(self.can_seek()),
            ]);
        }
    }

    pub(crate) fn set_queue(&mut self, queue: Queue) {
        self.position = 0;
        self.queue_source = queue.source();
        self.tracks = queue.tracks();
        self.set_playback_state(PlaybackState::Stopped);
        if self.shuffle_enabled() {
            self.shuffle();
        }
        Event::QueueSourceChanged(self.queue_source.clone()).emit();
        Event::TracksChanged {
            position: self.position,
            tracks: self.tracks.clone(),
            shuffled_indices: self.shuffled_track_indices.clone(),
        }
        .emit();
        self.on_track_changed();
    }

    pub(crate) fn play_new_queue(&mut self, queue: impl Into<Queue>, index: Option<usize>) {
        trace!("Setting a new queue");
        let queue = queue.into();
        self.queue_source = queue.source();
        self.tracks = queue.tracks();

        self.position = index
            .unwrap_or_default()
            .min(self.tracks.len().saturating_sub(1));
        if self.shuffle_enabled() {
            if index.is_some() {
                self.shuffle();
            } else {
                self.full_shuffle();
            }
        }

        Event::QueueSourceChanged(self.queue_source.clone()).emit();
        Event::TracksChanged {
            position: self.position,
            tracks: self.tracks.clone(),
            shuffled_indices: self.shuffled_track_indices.clone(),
        }
        .emit();
        self.on_track_changed();
        self.set_player_position(Duration::ZERO);
    }

    pub(crate) fn append_tracks(&mut self, tracks: &mut Vec<Arc<Track>>) {
        let start = self.shuffled_track_indices.len();
        let count = tracks.len();
        self.tracks.append(tracks);
        self.shuffled_track_indices.extend(start..start + count);

        Event::TracksChanged {
            position: self.position,
            tracks: self.tracks.clone(),
            shuffled_indices: self.shuffled_track_indices.clone(),
        }
        .emit();
        #[cfg(feature = "mpris")]
        {
            use mpris_server::{Metadata, Property};

            mpris::update_properties(vec![
                match self.current() {
                    Some(track) => Property::Metadata(mpris::get_meta(track, self.position)),
                    None => Property::Metadata(Metadata::new()),
                },
                Property::CanGoPrevious(self.can_go_previous()),
                Property::CanGoNext(self.can_go_next()),
                Property::CanPlay(self.can_play()),
                Property::CanPause(self.can_pause()),
            ]);
        }
    }

    pub(crate) fn remove_tracks(&mut self, mut indices: Vec<usize>) -> Result<(), Error> {
        indices.sort_unstable();
        indices.dedup();
        let position_shift = indices.iter().filter(|i| **i < self.position).count();
        let mut to_remove = vec![false; self.tracks.len()];
        for i in &indices {
            if let Some(val) = to_remove.get_mut(*i) {
                *val = true;
            } else {
                error!("Cannot remove tracks from the queue: Track index {i} is out of bounds");
                return Err(Error::NoTrackAtIndex(*i));
            }
        }
        let prev_track = self.current().cloned();
        if self.shuffle_enabled() {
            let mut remove_real = vec![false; self.tracks.len()];
            for &queue_index in &indices {
                let real_index = self.shuffled_track_indices[queue_index];
                remove_real[real_index] = true;
            }

            let mut remap = vec![0; self.tracks.len()];
            let mut new_index = 0;
            for old_index in 0..self.tracks.len() {
                if !remove_real[old_index] {
                    remap[old_index] = new_index;
                    new_index += 1;
                }
            }

            self.shuffled_track_indices = std::mem::take(&mut self.shuffled_track_indices)
                .into_iter()
                .enumerate()
                .filter_map(|(queue_index, old_real_index)| {
                    (!to_remove[queue_index]).then_some(remap[old_real_index])
                })
                .collect();

            self.tracks = std::mem::take(&mut self.tracks)
                .into_iter()
                .enumerate()
                .filter_map(|(real_index, track)| (!remove_real[real_index]).then_some(track))
                .collect();
        } else {
            self.tracks = std::mem::take(&mut self.tracks)
                .into_iter()
                .enumerate()
                .filter_map(|(i, track)| (!to_remove[i]).then_some(track))
                .collect();
        }
        self.position = self.position.saturating_sub(position_shift);
        if prev_track != self.current().cloned() {
            self.set_player_position(Duration::ZERO);
            self.on_track_changed();
        }

        Event::TracksChanged {
            position: self.position,
            tracks: self.tracks.clone(),
            shuffled_indices: self.shuffled_track_indices.clone(),
        }
        .emit();
        Ok(())
    }

    /// Shuffles all tracks in the queue, without preserving the currently playing track.
    fn full_shuffle(&mut self) {
        if self.tracks.is_empty() {
            use log::warn;
            warn!("Refusing to shuffle an empty queue");
            return;
        }

        self.shuffled_track_indices = self.tracks.iter().enumerate().map(|(i, _)| i).collect();
        let mut rng = rand::rng();
        self.shuffled_track_indices.shuffle(&mut rng);

        Event::ShuffledTrackIndicesChanged(self.shuffled_track_indices.clone()).emit();
    }

    /// Shuffle the queue.
    ///
    /// This operation will preserve the current track, but it will be put first in the queue
    /// (position will reset to 0).
    pub(crate) fn shuffle(&mut self) {
        if self.tracks.is_empty() {
            use log::warn;

            warn!("Refusing to shuffle an empty queue");
            return;
        }

        self.shuffled_track_indices = self.tracks.iter().enumerate().map(|(i, _)| i).collect();
        let len = self.shuffled_track_indices.len();
        let pos = self.position;

        self.shuffled_track_indices.swap(pos, 0);
        let mut rng = rand::rng();
        self.shuffled_track_indices[1..len].shuffle(&mut rng);
        self.position = 0;

        Event::PositionChanged(self.position).emit();
        Event::ShuffledTrackIndicesChanged(self.shuffled_track_indices.clone()).emit();
    }

    pub(crate) fn set_shuffle_state(&mut self, shuffle_state: ShuffleState) {
        if !shuffle_state.enabled()
            && let Some(track) = self.current()
        {
            match self.tracks.iter().position(|t| t == track) {
                Some(pos) => {
                    self.position = pos;
                    Event::PositionChanged(self.position).emit();
                }
                None => {
                    log::warn!(
                        "Could not find the previous track in the queue, this should never happen"
                    );
                    thread::spawn(crate::playback::stop);
                }
            }
        } else {
            self.shuffle();
        }
        self.shuffle_state = shuffle_state;
        Event::ShuffleStateChanged(self.shuffle_state).emit();
        #[cfg(feature = "mpris")]
        {
            use mpris_server::Property;

            let properties = vec![
                Property::Shuffle(self.shuffle_enabled()),
                Property::CanGoPrevious(self.can_go_previous()),
                Property::CanGoNext(self.can_go_next()),
            ];
            mpris::update_properties(properties);
        }
    }

    pub(crate) fn increment_player_position(&mut self, duration: Duration) {
        self.player_position += duration;
        Event::PlayerPositionChanged(self.player_position).emit();
        #[cfg(feature = "mpris")]
        {
            use mpris_server::{Metadata, Property};

            let meta = match self.current() {
                Some(track) => mpris::get_meta(track, self.position),
                None => Metadata::new(),
            };
            mpris::update_properties(vec![Property::Metadata(meta)]);
            mpris::set_position(self.player_position);
        }
    }

    pub(crate) fn set_player_position(&mut self, player_position: Duration) {
        self.player_position = player_position;
        Event::PlayerPositionChanged(self.player_position).emit();
        #[cfg(feature = "mpris")]
        {
            use mpris_server::{Metadata, Property};

            let meta = match self.current() {
                Some(track) => mpris::get_meta(track, self.position),
                None => Metadata::new(),
            };
            mpris::update_properties(vec![Property::Metadata(meta)]);
            mpris::set_position(player_position);
        }
    }

    pub(crate) fn set_player_volume(&mut self, player_volume: PlayerVolume) {
        self.player_volume = player_volume;
        Event::PlayerVolumeChanged(self.player_volume).emit();
        #[cfg(feature = "mpris")]
        {
            use mpris_server::Property;

            let properties = vec![Property::Volume(self.player_volume.get())];
            mpris::update_properties(properties);
        }
    }

    pub(crate) fn set_loop_state(&mut self, loop_state: LoopState) {
        self.loop_state = loop_state;
        Event::LoopStateChanged(self.loop_state).emit();
        #[cfg(feature = "mpris")]
        {
            use mpris_server::Property;

            let properties = vec![
                Property::LoopStatus(mpris::loop_state_2_mpris(&self.loop_state)),
                Property::CanGoPrevious(self.can_go_previous()),
                Property::CanGoNext(self.can_go_next()),
            ];
            mpris::update_properties(properties);
        }
    }

    pub(crate) fn set_playback_state(&mut self, playback_state: PlaybackState) {
        self.playback_state = playback_state;
        if self.playback_state == PlaybackState::Stopped {
            self.set_player_position(Duration::ZERO);
        }
        self.on_playback_state_changed();
    }

    pub(crate) fn play_track(&mut self, index: usize) -> Option<&Arc<Track>> {
        if index < self.tracks.len() {
            self.position = index;
            self.on_track_changed();
            self.set_player_position(Duration::ZERO);
            self.current()
        } else {
            None
        }
    }

    pub(crate) fn next_track(&mut self) -> Option<&Arc<Track>> {
        match self.loop_state {
            LoopState::Off => {
                if !self.tracks.is_empty() && self.position < self.tracks.len() - 1 {
                    self.position += 1;
                    self.on_track_changed();
                    return self.current();
                }
                None
            }
            LoopState::Track => {
                self.on_track_changed();
                self.current()
            }
            LoopState::Playlist => {
                if self.tracks.is_empty() {
                    None
                } else if !self.tracks.is_empty() && self.position < self.tracks.len() - 1 {
                    self.position += 1;
                    self.on_track_changed();
                    self.current()
                } else {
                    self.position = 0;
                    self.on_track_changed();
                    self.current()
                }
            }
        }
    }

    pub(crate) fn previous_track(&mut self) -> Option<&Arc<Track>> {
        match self.loop_state {
            LoopState::Off => {
                if self.position > 0 && !self.tracks.is_empty() {
                    self.position -= 1;
                    self.on_track_changed();
                    self.current()
                } else {
                    None
                }
            }
            LoopState::Track => {
                self.on_track_changed();
                self.current()
            }
            LoopState::Playlist => {
                if self.tracks.is_empty() {
                    None
                } else if self.position > 0 {
                    self.position -= 1;
                    self.on_track_changed();
                    self.current()
                } else if !self.tracks.is_empty() {
                    self.position = self.tracks.len() - 1;
                    self.on_track_changed();
                    self.current()
                } else {
                    None
                }
            }
        }
    }

    fn on_track_changed(&self) {
        Event::PositionChanged(self.position).emit();

        #[cfg(feature = "mpris")]
        {
            use mpris_server::{Metadata, Property};

            let properties = vec![
                match self.current() {
                    Some(track) => Property::Metadata(mpris::get_meta(track, self.position)),
                    None => Property::Metadata(Metadata::new()),
                },
                Property::CanGoPrevious(self.can_go_previous()),
                Property::CanGoNext(self.can_go_next()),
            ];
            mpris::update_properties(properties);
            mpris::set_position(self.player_position);
        }
    }

    #[cfg(feature = "mpris")]
    pub(crate) fn get_mpris_properties(&self) -> Vec<mpris_server::Property> {
        use mpris_server::{Metadata, Property};

        vec![
            Property::PlaybackStatus(mpris::playback_state_2_mpris(&self.playback_state)),
            Property::LoopStatus(mpris::loop_state_2_mpris(&self.loop_state)),
            Property::Shuffle(self.shuffle_enabled()),
            Property::Volume(self.player_volume.get()),
            Property::CanGoNext(self.can_go_next()),
            Property::CanGoPrevious(self.can_go_previous()),
            Property::CanPlay(self.can_play()),
            Property::CanPause(self.can_pause()),
            Property::CanSeek(self.can_seek()),
            match self.current() {
                Some(track) => Property::Metadata(mpris::get_meta(track, self.position)),
                None => Property::Metadata(Metadata::new()),
            },
        ]
    }
}

pub(crate) static PLAYER_STATE: LazyLock<Arc<RwLock<Option<PlayerState>>>> =
    LazyLock::new(|| Arc::new(RwLock::new(None)));

/// A read-locked view of the [`PlayerState`], guaranteed to be initialized by [`player_state_ref`].
pub(crate) struct PlayerStateRef(RwLockReadGuard<'static, Option<PlayerState>>);

impl Deref for PlayerStateRef {
    type Target = PlayerState;

    fn deref(&self) -> &Self::Target {
        // Guaranteed to be `Some` by the acquiring function.
        self.0.as_ref().expect("player state should be initialized")
    }
}

/// A write-locked view of the [`PlayerState`], guaranteed to be initialized by [`player_state_mut`].
pub(crate) struct PlayerStateMut(RwLockWriteGuard<'static, Option<PlayerState>>);

impl Deref for PlayerStateMut {
    type Target = PlayerState;

    fn deref(&self) -> &Self::Target {
        // Guaranteed to be `Some` by the acquiring function.
        self.0.as_ref().expect("player state should be initialized")
    }
}

impl DerefMut for PlayerStateMut {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // Guaranteed to be `Some` by the acquiring function.
        self.0.as_mut().expect("player state should be initialized")
    }
}

/// Reads the [`PlayerState`], acquiring the lock here so call sites cannot forget it.
///
/// Fails with [`Error::StateNotInitialized`] if the state was not initialized yet.
pub(crate) fn player_state_ref() -> Result<PlayerStateRef, Error> {
    let guard = PLAYER_STATE.read().unwrap();
    if guard.is_some() {
        Ok(PlayerStateRef(guard))
    } else {
        Err(Error::StateNotInitialized)
    }
}

/// The mutable counterpart of [`player_state_ref`].
pub(crate) fn player_state_mut() -> Result<PlayerStateMut, Error> {
    let guard = PLAYER_STATE.write().unwrap();
    if guard.is_some() {
        Ok(PlayerStateMut(guard))
    } else {
        Err(Error::StateNotInitialized)
    }
}
