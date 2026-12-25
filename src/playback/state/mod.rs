//! State management of the player.

pub(crate) mod persistence;
#[cfg(test)]
mod tests;

use std::time::Duration;

use log::{error, info, trace};

use rand::seq::SliceRandom;

use crate::{
    Event,
    event_pipeline::EventPipeline,
    music_lib::{Library, TrackId},
    playback::{
        Error, LoopState, PlaybackState, PlayerVolume, QueueEntry, QueueSourceKey, ShuffleState,
    },
    statistics::Statistics,
};

#[cfg(feature = "mpris")]
use crate::playback::mpris::MprisDispatch;

/// Tracks the current playback state of the player. Shuffle status, playback status, player position, queue, etc.
///
/// The queue holds track ids with their provenance; tracks are resolved on demand.
#[derive(Debug, Clone)]
pub(crate) struct PlayerState {
    /// The index of the current track.
    ///
    /// It can either point to the `entries` variable or `shuffled_track_indices` if shuffle is
    /// supported and set to [`ShuffleState::On`]. It always addresses the *play* order.
    pub position: usize,
    pub player_position: Duration,
    pub player_volume: PlayerVolume,
    pub playback_state: PlaybackState,
    pub entries: Vec<QueueEntry>,
    /// The play-order permutation over `entries` while shuffling is on; always kept the
    /// same length as `entries`.
    pub shuffled_track_indices: Vec<usize>,
    pub queue_source: QueueSourceKey,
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
            entries: Vec::default(),
            shuffled_track_indices: Vec::default(),
            queue_source: QueueSourceKey::default(),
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

    pub fn queue_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The current entry in play order, doesn't check that the ID still resolves.
    pub fn current_entry(&self) -> Option<&QueueEntry> {
        match self.shuffle_state {
            ShuffleState::Off => self.entries.get(self.position),
            ShuffleState::On => {
                if let Some(index) = self.shuffled_track_indices.get(self.position) {
                    self.entries.get(*index)
                } else {
                    None
                }
            }
        }
    }

    /// The current track's identity: [`Self::current_entry`] without the provenance.
    pub fn current_id(&self) -> Option<TrackId> {
        self.current_entry().map(|entry| entry.id)
    }

    /// Maps a play index to that track's insertion index.
    ///
    /// The identity when shuffle is off; [`None`] when the index is out of bounds.
    pub fn real_track_index(&self, index: usize) -> Option<usize> {
        match self.shuffle_state {
            ShuffleState::Off => {
                if index >= self.entries.len() {
                    None
                } else {
                    Some(index)
                }
            }
            ShuffleState::On => self.shuffled_track_indices.get(index).copied(),
        }
    }

    /// The insertion index of the current track: [`Self::real_track_index`] of the play
    /// position; [`None`] when the queue is empty.
    pub fn real_queue_index(&self) -> Option<usize> {
        self.real_track_index(self.position)
    }

    pub fn can_seek(&self) -> bool {
        self.playback_state != PlaybackState::Stopped
    }

    pub fn can_play(&self) -> bool {
        // MPRIS `CanPlay` is a capability ("there is a current track"), not "nothing is playing"
        self.position < self.entries.len()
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
            PlaybackState::Stopped => self.current_id().is_some(),
        }
    }

    pub fn can_go_next(&self) -> bool {
        match self.loop_state {
            LoopState::Off => !self.entries.is_empty() && self.position < self.entries.len() - 1,
            _ => !self.entries.is_empty(),
        }
    }

    pub fn can_go_previous(&self) -> bool {
        match self.loop_state {
            LoopState::Off => !self.entries.is_empty() && self.position > 0,
            _ => !self.entries.is_empty(),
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

    pub(crate) fn set_queue(&mut self, source: QueueSourceKey, tracks: Vec<TrackId>) {
        self.position = 0;
        self.queue_source = source.clone();
        self.entries = QueueEntry::batch(&source, &tracks);
        self.set_playback_state(PlaybackState::Stopped);
        if self.shuffle_enabled() {
            self.shuffle();
        } else {
            self.shuffled_track_indices = (0..self.entries.len()).collect();
        }
        self.events.emit(Event::PlayerStateChanged);
        self.on_track_changed();
    }

    pub(crate) fn play_new_queue(
        &mut self,
        source: QueueSourceKey,
        tracks: Vec<TrackId>,
        index: Option<usize>,
    ) {
        trace!("Setting a new queue");
        self.queue_source = source.clone();
        self.entries = QueueEntry::batch(&source, &tracks);

        self.position = index
            .unwrap_or_default()
            .min(self.entries.len().saturating_sub(1));
        if self.shuffle_enabled() {
            if index.is_some() {
                self.shuffle();
            } else {
                self.full_shuffle();
            }
        } else {
            self.shuffled_track_indices = (0..self.entries.len()).collect();
        }

        self.set_player_position(Duration::ZERO);
        self.events.emit(Event::PlayerStateChanged);
        self.on_track_changed();
    }

    pub(crate) fn append_entries(&mut self, source: QueueSourceKey, tracks: Vec<TrackId>) {
        let start = self.entries.len();
        let appended = QueueEntry::batch(&source, &tracks);
        let count = appended.len();
        self.entries.extend(appended);
        self.shuffled_track_indices.extend(start..start + count);

        self.events.emit(Event::PlayerStateChanged);
        #[cfg(feature = "mpris")]
        self.mpris_dispatch.refresh_metadata();
    }

    pub(crate) fn remove_tracks(&mut self, mut indices: Vec<usize>) -> Result<(), Error> {
        indices.sort_unstable();
        indices.dedup();
        let position_shift = indices.iter().filter(|i| **i < self.position).count();
        let mut to_remove = vec![false; self.entries.len()];
        for i in &indices {
            if let Some(val) = to_remove.get_mut(*i) {
                *val = true;
            } else {
                error!("Cannot remove tracks from the queue: Track index {i} is out of bounds");
                return Err(Error::NoTrackAtIndex(*i));
            }
        }
        let prev_track = self.current_id();
        if self.shuffle_enabled() {
            let mut remove_real = vec![false; self.entries.len()];
            for &queue_index in &indices {
                let real_index = self.shuffled_track_indices[queue_index];
                remove_real[real_index] = true;
            }

            let mut remap = vec![0; self.entries.len()];
            let mut new_index = 0;
            for old_index in 0..self.entries.len() {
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

            self.entries = std::mem::take(&mut self.entries)
                .into_iter()
                .enumerate()
                .filter_map(|(real_index, entry)| (!remove_real[real_index]).then_some(entry))
                .collect();
        } else {
            self.entries = std::mem::take(&mut self.entries)
                .into_iter()
                .enumerate()
                .filter_map(|(i, entry)| (!to_remove[i]).then_some(entry))
                .collect();
            self.shuffled_track_indices = (0..self.entries.len()).collect();
        }
        self.position = self.position.saturating_sub(position_shift);
        if prev_track != self.current_id() {
            self.set_player_position(Duration::ZERO);
            self.on_track_changed();
        }

        self.events.emit(Event::PlayerStateChanged);
        Ok(())
    }

    /// Shuffles all tracks in the queue, without preserving the currently playing track.
    fn full_shuffle(&mut self) {
        if self.entries.is_empty() {
            use log::warn;
            warn!("Refusing to shuffle an empty queue");
            self.shuffled_track_indices.clear();
            return;
        }

        self.shuffled_track_indices = (0..self.entries.len()).collect();
        let mut rng = rand::rng();
        self.shuffled_track_indices.shuffle(&mut rng);

        self.events.emit(Event::PlayerStateChanged);
    }

    /// Shuffle the queue.
    ///
    /// This operation will preserve the current track, but it will be put first in the queue
    /// (position will reset to 0).
    pub(crate) fn shuffle(&mut self) {
        if self.entries.is_empty() {
            use log::warn;

            warn!("Refusing to shuffle an empty queue");
            self.shuffled_track_indices.clear();
            return;
        }

        self.shuffled_track_indices = (0..self.entries.len()).collect();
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
        if !shuffle_state.enabled() && self.current_id().is_some() {
            // Disabling shuffle must keep the same track playing: rebase the position onto
            // its unshuffled (insertion) index. Positional, so duplicates stay put.
            match self.real_queue_index() {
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

    /// Re-emits the metadata over MPRIS.
    #[cfg(feature = "mpris")]
    pub(crate) fn refresh_mpris_metadata(&self) {
        self.mpris_dispatch.refresh_metadata();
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

    pub(crate) fn play_track(&mut self, index: usize) -> Option<TrackId> {
        if index < self.entries.len() {
            self.position = index;
            self.on_track_changed();
            self.set_player_position(Duration::ZERO);
            self.current_id()
        } else {
            None
        }
    }

    pub(crate) fn next_track(&mut self) -> Option<TrackId> {
        match self.loop_state {
            LoopState::Off => {
                if !self.entries.is_empty() && self.position < self.entries.len() - 1 {
                    self.position += 1;
                    self.on_track_changed();
                    return self.current_id();
                }
                None
            }
            LoopState::Track => {
                self.on_track_changed();
                self.current_id()
            }
            LoopState::Playlist => {
                if self.entries.is_empty() {
                    None
                } else if !self.entries.is_empty() && self.position < self.entries.len() - 1 {
                    self.position += 1;
                    self.on_track_changed();
                    self.current_id()
                } else {
                    self.position = 0;
                    self.on_track_changed();
                    self.current_id()
                }
            }
        }
    }

    pub(crate) fn previous_track(&mut self) -> Option<TrackId> {
        match self.loop_state {
            LoopState::Off => {
                if self.position > 0 && !self.entries.is_empty() {
                    self.position -= 1;
                    self.on_track_changed();
                    self.current_id()
                } else {
                    None
                }
            }
            LoopState::Track => {
                self.on_track_changed();
                self.current_id()
            }
            LoopState::Playlist => {
                if !self.entries.is_empty() && self.position > 0 {
                    self.position -= 1;
                    self.on_track_changed();
                    self.current_id()
                } else if !self.entries.is_empty() {
                    self.position = self.entries.len() - 1;
                    self.on_track_changed();
                    self.current_id()
                } else {
                    None
                }
            }
        }
    }

    /// Jumps to the next entry and stops when the current id no longer resolves in `library`,
    /// returning whether it was gone.
    ///
    /// A library reload can remove the track that is in play: playback must not continue on it. The
    /// jump follows the loop mode and takes exactly one step, matching the module's no-recursion
    /// rule.
    pub(crate) fn stop_if_current_gone(
        &mut self,
        library: &Library,
        statistics: &Statistics,
    ) -> bool {
        let Some(id) = self.current_id() else {
            return false;
        };
        if library.find_track_by_id(id).is_ok() {
            return false;
        }

        self.set_player_position(Duration::ZERO);
        let jumped = self.next_track().is_some();
        self.set_playback_state(PlaybackState::Stopped);
        statistics.paused();
        info!(
            "The current track is gone from the library; stopped {}",
            if jumped {
                "on the next entry"
            } else {
                "at the end of the queue"
            }
        );
        true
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
