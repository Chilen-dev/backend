//! State management of the player.

pub(crate) mod persistence;
#[cfg(test)]
mod tests;

use std::{sync::Arc, time::Duration};

use log::{error, trace};

use rand::seq::SliceRandom;

use crate::{
    Event,
    event_pipeline::EventPipeline,
    music_lib::Track,
    playback::{Error, LoopState, PlaybackState, PlayerVolume, Queue, QueueSource, ShuffleState},
};

#[cfg(feature = "mpris")]
use crate::playback::mpris::MprisDispatch;

/// Data structure used to store playback state on the disc and in the RAM at runtime.
#[derive(Debug, Clone)]
pub(crate) struct PlayerState {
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
    #[cfg(feature = "mpris")]
    mpris_dispatch: MprisDispatch,
    events: EventPipeline,
}

impl PlayerState {
    pub(crate) fn empty(
        events: EventPipeline,
        #[cfg(feature = "mpris")] mpris_dispatch: MprisDispatch,
    ) -> Self {
        Self {
            position: usize::default(),
            player_position: Duration::default(),
            player_volume: PlayerVolume::default(),
            playback_state: PlaybackState::default(),
            tracks: Vec::default(),
            shuffled_track_indices: Vec::default(),
            queue_source: QueueSource::default(),
            shuffle_state: ShuffleState::default(),
            loop_state: LoopState::default(),
            #[cfg(feature = "mpris")]
            mpris_dispatch,
            events,
        }
    }

    #[cfg(test)]
    pub fn mock() -> Self {
        #[cfg(feature = "mpris")]
        {
            Self::empty(
                EventPipeline::mock(),
                crate::playback::mpris::MprisConnection::default().dispatch,
            )
        }
        #[cfg(not(feature = "mpris"))]
        {
            Self::empty(EventPipeline::mock())
        }
    }

    /// The number of tracks in the queue.
    pub fn queue_len(&self) -> usize {
        self.tracks.len()
    }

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

    /// A clone of the queue in play order: the shuffled order when shuffle is on,
    /// insertion order otherwise. Insertion order stays internal; clients only ever see
    /// the order tracks play in.
    pub(crate) fn queue_tracks(&self) -> Vec<Arc<Track>> {
        if !self.shuffle_enabled() || self.shuffled_track_indices.len() != self.tracks.len() {
            return self.tracks.clone();
        }
        self.shuffled_track_indices
            .iter()
            .map(|&index| self.tracks[index].clone())
            .collect()
    }

    /// Maps an index in the queue to that track's index in the unshuffled order.
    ///
    /// The identity when shuffle is off; [`None`] when the index is out of bounds.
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

    /// The unshuffled index of the currently playing track.
    ///
    /// [`Self::real_track_index`] of the queue position; [`None`] when the queue is empty.
    pub fn real_queue_index(&self) -> Option<usize> {
        self.real_track_index(self.position)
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

    /// Whether toggling playback would succeed: always while playing, while paused
    /// unless the queue is empty, and while stopped only when there is a current track
    /// to resume.
    pub fn can_toggle_playing(&self) -> bool {
        match self.playback_state {
            PlaybackState::Playing => true,
            PlaybackState::Paused => !self.queue_empty(),
            PlaybackState::Stopped => self.current().is_some(),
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

    pub(crate) fn on_playback_state_changed(&self) {
        trace!("Playback state changed: {:?}", self.playback_state);

        self.events.emit(Event::PlayerStateChanged);

        #[cfg(feature = "mpris")]
        self.mpris_dispatch.playback_status_changed();
    }

    pub(crate) fn set_queue(&mut self, queue: Queue) {
        self.position = 0;
        self.queue_source = queue.source();
        self.tracks = queue.tracks();
        self.set_playback_state(PlaybackState::Stopped);
        if self.shuffle_enabled() {
            self.shuffle();
        }
        self.events.emit(Event::PlayerStateChanged);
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

        self.set_player_position(Duration::ZERO);
        self.events.emit(Event::PlayerStateChanged);
        self.on_track_changed();
    }

    pub(crate) fn append_tracks(&mut self, tracks: &mut Vec<Arc<Track>>) {
        let start = self.shuffled_track_indices.len();
        let count = tracks.len();
        self.tracks.append(tracks);
        self.shuffled_track_indices.extend(start..start + count);

        self.events.emit(Event::PlayerStateChanged);
        #[cfg(feature = "mpris")]
        self.mpris_dispatch.refresh_metadata();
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

        self.events.emit(Event::PlayerStateChanged);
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

        self.events.emit(Event::PlayerStateChanged);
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

        self.events.emit(Event::PlayerStateChanged);
    }

    /// Returns whether an emergency stop is needed.
    ///
    /// If `true` is returned, the player should stop immediately.
    #[must_use]
    pub(crate) fn set_shuffle_state(&mut self, shuffle_state: ShuffleState) -> bool {
        let mut emergency_stop = false;
        if !shuffle_state.enabled()
            && let Some(track) = self.current()
        {
            match self.tracks.iter().position(|t| t == track) {
                Some(pos) => {
                    self.position = pos;
                    self.events.emit(Event::PlayerStateChanged);
                }
                None => {
                    log::error!(
                        "Could not find the previous track in the queue, this should never happen"
                    );
                    emergency_stop = true;
                }
            }
        } else {
            self.shuffle();
        }
        self.shuffle_state = shuffle_state;
        self.events.emit(Event::PlayerStateChanged);
        #[cfg(feature = "mpris")]
        self.mpris_dispatch.shuffle_changed();
        emergency_stop
    }

    /// Tracks the playing position without seek semantics: state plus a coalescable event,
    /// and no mpris signal, because a tracked tick is neither a seek nor a metadata change.
    #[cfg(not(test))]
    pub(crate) fn track_player_position(&mut self, position: Duration) {
        self.player_position = position;
        self.events.emit(Event::PlayerStateChanged);
    }

    pub(crate) fn set_player_position(&mut self, player_position: Duration) {
        self.player_position = player_position;
        self.events.emit(Event::PlayerStateChanged);
        #[cfg(feature = "mpris")]
        {
            self.mpris_dispatch.refresh_metadata();
            self.mpris_dispatch.seeked();
        }
    }

    /// Reports a failed seek so MPRIS does not keep showing a position that was never
    /// applied.
    #[cfg(feature = "mpris")]
    pub(crate) fn notify_seek_failed(&mut self) {
        self.mpris_dispatch.seeked();
    }

    pub(crate) fn set_player_volume(&mut self, player_volume: PlayerVolume) {
        self.player_volume = player_volume;
        self.events.emit(Event::PlayerStateChanged);
        #[cfg(feature = "mpris")]
        self.mpris_dispatch.volume_changed();
    }

    pub(crate) fn set_loop_state(&mut self, loop_state: LoopState) {
        self.loop_state = loop_state;
        self.events.emit(Event::PlayerStateChanged);
        #[cfg(feature = "mpris")]
        self.mpris_dispatch.loop_changed();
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
        self.events.emit(Event::PlayerStateChanged);

        #[cfg(feature = "mpris")]
        {
            self.mpris_dispatch.refresh_metadata();
            self.mpris_dispatch.seeked();
        }
    }
}
