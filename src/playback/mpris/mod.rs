//! Module responsible for management of the MPRIS server on Linux.

// NOTE: The server might disappear from the player list on the desktop because of the filtering
// applied. Just because it's not visible doesn't mean it's not running. Run `playerctl --list-all`
// for a full list of MPRIS servers.

pub mod config;

use std::{
    path::Path,
    sync::{Arc, mpsc},
    thread,
    time::{Duration, Instant},
};

use log::{error, info, trace};
use mpris_server::{PlayerInterface, Property, RootInterface, Server, Time};

use crate::{
    Event,
    event_pipeline::EventPipeline,
    music_lib::{Lyrics, Track, covers::CoverCache},
    playback::{
        Error, LoopState, PlaybackState, Player, PlayerVolume, ShuffleState, SignedDuration,
    },
};

pub use config::*;

type MprisError = mpris_server::zbus::fdo::Error;
type MprisResult<T> = mpris_server::zbus::fdo::Result<T>;

#[derive(Debug, Clone)]
/// One-shot command or change notification for the MPRIS worker.
enum Command {
    PlaybackStatusChanged,
    ShuffleChanged,
    LoopChanged,
    VolumeChanged,
    RefreshMetadata,
    Seeked,
    Restart,
}

/// The two ends of the MPRIS command channel: the dispatch handle and the worker's receiver.
#[derive(Debug)]
pub(crate) struct MprisConnection {
    pub dispatch: MprisDispatch,
    receiver: mpsc::Receiver<Command>,
}

impl Default for MprisConnection {
    fn default() -> Self {
        let (dispatch, receiver) = mpsc::channel();
        Self {
            dispatch: MprisDispatch(Arc::new(dispatch)),
            receiver,
        }
    }
}

/// Send-only handle used to notify the MPRIS worker of changes.
#[derive(Debug, Clone)]
pub(crate) struct MprisDispatch(Arc<mpsc::Sender<Command>>);

impl MprisDispatch {
    pub fn playback_status_changed(&self) {
        let _ = self.0.send(Command::PlaybackStatusChanged);
    }

    pub fn shuffle_changed(&self) {
        let _ = self.0.send(Command::ShuffleChanged);
    }

    pub fn loop_changed(&self) {
        let _ = self.0.send(Command::LoopChanged);
    }

    pub fn volume_changed(&self) {
        let _ = self.0.send(Command::VolumeChanged);
    }

    pub fn refresh_metadata(&self) {
        let _ = self.0.send(Command::RefreshMetadata);
    }

    pub fn seeked(&self) {
        let _ = self.0.send(Command::Seeked);
    }

    pub fn restart(&self) {
        let _ = self.0.send(Command::Restart);
    }
}

/// Handle to the MPRIS server.
///
/// Exposes the server's runtime config.
#[derive(Debug)]
pub struct MprisServer {
    pub config: Arc<ConfigCells>,
    dispatch: MprisDispatch,
}

impl MprisServer {
    pub(crate) fn try_new(
        config: Config,
        player: Arc<Player>,
        cover_cache: Arc<CoverCache>,
        events: EventPipeline,
        connection: MprisConnection,
    ) -> Result<Self, crate::Error> {
        let config: Arc<ConfigCells> = Arc::new(ConfigCells::try_new(config)?);

        start_mpris(
            config.clone(),
            player,
            cover_cache,
            events,
            connection.receiver,
        )?;

        Ok(Self {
            config,
            dispatch: connection.dispatch,
        })
    }

    pub fn restart(&self) {
        self.dispatch.restart();
    }

    pub fn seeked(&self) {
        self.dispatch.seeked();
    }
}

fn start_mpris(
    config: Arc<ConfigCells>,
    player: Arc<Player>,
    cover_cache: Arc<CoverCache>,
    events: EventPipeline,
    receiver: mpsc::Receiver<Command>,
) -> Result<(), crate::Error> {
    let interface = MprisInterface {
        config,
        player,
        cover_cache,
        events,
    };

    if let Err(e) = {
        thread::Builder::new()
            .name("mpris_server".to_owned())
            .spawn(move || mpris_loop(interface, receiver))
    } {
        error!("Failed to start the MPRIS server thread: {e}");
        return Err(crate::Error::MprisLaunchFailed(e.to_string()));
    }
    Ok(())
}

/// What the clients were last told, so a refresh only emits what changed.
///
/// Cover extraction re-dispatches [`Command::RefreshMetadata`] in bursts, and re-sending identical
/// metadata would make shells reload the art for nothing.
#[derive(Default)]
struct LastSent {
    metadata: Option<Property>,
    /// One slot per navigation capability, so only the flipped one goes out.
    can_go: [Option<Property>; 2],
}

impl LastSent {
    /// Records `meta` and `can_go`, returning only the values that differ from the last emission.
    ///
    /// An empty result means no `PropertiesChanged` signal is due.
    fn refresh(&mut self, meta: mpris_server::Metadata, can_go: [Property; 2]) -> Vec<Property> {
        let meta = Property::Metadata(meta);
        let mut changed = Vec::new();
        if self.metadata.as_ref() != Some(&meta) {
            self.metadata = Some(meta.clone());
            changed.push(meta);
        }
        for (slot, now) in self.can_go.iter_mut().zip(can_go) {
            if slot.as_ref() != Some(&now) {
                *slot = Some(now.clone());
                changed.push(now);
            }
        }
        changed
    }
}

/// Serves MPRIS commands until every [`Command`] sender is dropped.
fn mpris_loop(interface: MprisInterface, receiver: mpsc::Receiver<Command>) {
    trace!("Starting the MPRIS server");

    let mut last_restart: Option<Instant> = None;
    // What the clients last saw, kept across server restarts.
    let mut last_sent = LastSent::default();

    loop {
        if let Some(last) = last_restart {
            loop {
                let remaining = interface
                    .config
                    .restart_cooldown()
                    .saturating_sub(last.elapsed());
                if remaining.is_zero() {
                    break;
                }
                trace!("MPRIS restart cooldown: waiting {remaining:?}");
                match receiver.recv_timeout(remaining) {
                    Ok(command) => trace!("Dropping {command:?} during the restart cooldown"),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => break,
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        info!("All MPRIS command senders dropped, stopping the server");
                        return;
                    }
                }
            }
        }

        last_restart = Some(Instant::now());
        let server = match pollster::block_on(start_server(interface.clone())) {
            Ok(server) => server,
            Err(e) => {
                error!("Cannot start the MPRIS server: {e}; retrying after the cooldown");
                continue;
            }
        };

        loop {
            let command = match receiver.recv() {
                Ok(command) => command,
                Err(_) => {
                    info!("All MPRIS command senders dropped, stopping the server");
                    return;
                }
            };

            // Every command names *what* changed; the values are read fresh here, from the
            // one place that holds both the state and the cover cache.
            let properties = match command {
                Command::PlaybackStatusChanged => {
                    let can_go = can_go_properties(&interface.player);
                    let state = interface.player.player_state_ref();
                    let mut properties = vec![
                        Property::PlaybackStatus(state.playback_state.into()),
                        Property::CanPlay(state.can_play()),
                        Property::CanPause(state.can_pause()),
                        Property::CanSeek(state.can_seek()),
                    ];
                    properties.extend(can_go);
                    properties
                }
                Command::ShuffleChanged => {
                    let shuffle = interface.player.player_state_ref().shuffle_enabled();
                    let mut properties = vec![Property::Shuffle(shuffle)];
                    properties.extend(can_go_properties(&interface.player));
                    properties
                }
                Command::LoopChanged => {
                    let loop_status = interface.player.player_state_ref().loop_state;
                    let mut properties = vec![Property::LoopStatus(loop_status.into())];
                    properties.extend(can_go_properties(&interface.player));
                    properties
                }
                Command::VolumeChanged => {
                    vec![Property::Volume(interface.player.volume().get())]
                }
                Command::RefreshMetadata => {
                    // A track change moves the play position, so the navigation
                    // capabilities move with it; read them alongside the new metadata.
                    let can_go = can_go_properties(&interface.player);
                    let meta =
                        current_meta(&interface.player, &interface.cover_cache).unwrap_or_default();

                    let properties = last_sent.refresh(meta, can_go);
                    if properties.is_empty() {
                        continue;
                    }
                    properties
                }
                Command::Seeked => {
                    let position = interface.player.player_state_ref().player_position;
                    if let Err(e) = pollster::block_on(server.emit(mpris_server::Signal::Seeked {
                        position: Time::from_nanos(
                            position.as_nanos().try_into().unwrap_or(i64::MAX),
                        ),
                    })) {
                        error!("Could not update player position: {e}");
                        if needs_restart(&e) {
                            break;
                        }
                        info!("Not a connection error - not attempting a server restart");
                    }
                    continue;
                }
                Command::Restart => {
                    info!("MPRIS server restart requested");
                    break;
                }
            };

            if let Err(e) = pollster::block_on(server.properties_changed(properties)) {
                error!("Cannot update MPRIS properties: {e}");
                if needs_restart(&e) {
                    break;
                }
                info!("Not a connection error - not attempting a server restart");
            }
        }
    }
}

/// The MPRIS interface implementation that remote clients call.
#[derive(Clone, Debug)]
pub(crate) struct MprisInterface {
    config: Arc<ConfigCells>,
    player: Arc<Player>,
    cover_cache: Arc<CoverCache>,
    events: EventPipeline,
}

/// Mime types the backend can open via `open_uri`, reported as the MPRIS `SupportedMimeType`s
/// property.
///
/// Audio mime types mirror the enabled `codec-*` features. Codec is only listed when its decoder is
/// actually compiled in. Playlist types are always listed.
fn supported_mime_types() -> Vec<String> {
    let mut mime_types: Vec<&str> = Vec::new();

    #[cfg(feature = "codec-mp3")]
    mime_types.extend(["audio/mpeg", "audio/MPA", "audio/mpa-robust"]);
    #[cfg(feature = "codec-mpa")]
    mime_types.extend(["audio/MPA", "audio/mpa-robust"]);
    #[cfg(feature = "codec-vorbis")]
    mime_types.extend(["audio/ogg", "audio/vorbis", "audio/vorbis-config"]);
    #[cfg(feature = "codec-opus")]
    mime_types.extend(["audio/ogg", "audio/webm"]);
    #[cfg(feature = "codec-flac")]
    mime_types.extend(["audio/flac", "audio/x-flac"]);
    #[cfg(feature = "codec-aac")]
    mime_types.extend(["audio/aac", "audio/mp4"]);
    #[cfg(feature = "codec-alac")]
    mime_types.extend(["audio/mp4"]);
    #[cfg(feature = "codec-wav")]
    mime_types.extend(["audio/vnd.wave", "audio/wav", "audio/wave", "audio/x-wav"]);
    #[cfg(feature = "codec-aiff")]
    mime_types.extend(["audio/aiff", "audio/x-aiff"]);
    #[cfg(feature = "codec-caf")]
    mime_types.extend(["audio/x-caf"]);
    #[cfg(feature = "codec-mkv")]
    mime_types.extend(["audio/matroska", "audio/webm"]);

    // `open_uri` reads M3U(M8) playlists directly, regardless of the codec features.
    mime_types.extend(["audio/x-mpegurl", "application/vnd.apple.mpegurl"]);

    mime_types.sort_unstable();
    mime_types.dedup();
    mime_types.into_iter().map(String::from).collect()
}

impl From<PlaybackState> for mpris_server::PlaybackStatus {
    fn from(value: PlaybackState) -> Self {
        match value {
            PlaybackState::Playing => Self::Playing,
            PlaybackState::Paused => Self::Paused,
            PlaybackState::Stopped => Self::Stopped,
        }
    }
}

impl From<LoopState> for mpris_server::LoopStatus {
    fn from(value: LoopState) -> Self {
        match value {
            LoopState::Off => Self::None,
            LoopState::Track => Self::Track,
            LoopState::Playlist => Self::Playlist,
        }
    }
}

impl From<mpris_server::LoopStatus> for LoopState {
    fn from(value: mpris_server::LoopStatus) -> Self {
        match value {
            mpris_server::LoopStatus::None => Self::Off,
            mpris_server::LoopStatus::Track => Self::Track,
            mpris_server::LoopStatus::Playlist => Self::Playlist,
        }
    }
}

/// Maps a playback error onto its D-Bus error equivalent.
fn get_error(playback_error: Error) -> MprisError {
    match playback_error {
        Error::SeekNotSupported => MprisError::NotSupported(playback_error.to_string()),
        _ => MprisError::Failed(playback_error.to_string()),
    }
}

/// Maps a playback result onto the MPRIS error shape.
fn get_response(result: Result<(), Error>) -> MprisResult<()> {
    match result {
        Ok(_) => Ok(()),
        Err(e) => Err(get_error(e)),
    }
}

/// Sanitizes a tag-derived string for D-Bus/MPRIS transport.
fn sanitize_mpris_string(s: &str) -> String {
    s.chars().filter(|&c| c != '\0').collect()
}

/// Sanitizes each string for D-Bus/MPRIS transport.
fn sanitize_mpris_strings(s: &[Box<str>]) -> Vec<String> {
    s.iter().map(|s| sanitize_mpris_string(s)).collect()
}

impl RootInterface for MprisInterface {
    async fn raise(&self) -> MprisResult<()> {
        if self.config.can_raise() {
            self.events.emit(Event::Raise);
            Ok(())
        } else {
            Err(MprisError::Failed(
                "Raise is not supported by the player".to_owned(),
            ))
        }
    }

    async fn quit(&self) -> MprisResult<()> {
        if self.config.can_quit() {
            self.events.emit(Event::Quit);
            Ok(())
        } else {
            Err(MprisError::Failed(
                "Quit is not supported by the player".to_owned(),
            ))
        }
    }

    async fn can_quit(&self) -> mpris_server::zbus::fdo::Result<bool> {
        Ok(self.config.can_quit())
    }

    async fn fullscreen(&self) -> mpris_server::zbus::fdo::Result<bool> {
        // TODO: Fullscreen checking
        Err(mpris_server::zbus::fdo::Error::NotSupported(
            "TBD".to_string(),
        ))
    }

    async fn can_set_fullscreen(&self) -> mpris_server::zbus::fdo::Result<bool> {
        Ok(self.config.can_toggle_fullscreen())
    }

    async fn set_fullscreen(&self, fullscreen: bool) -> mpris_server::zbus::Result<()> {
        if self.config.can_toggle_fullscreen() {
            self.events.emit(Event::SetFullscreen(fullscreen));
            Ok(())
        } else {
            Err(mpris_server::zbus::Error::Unsupported)
        }
    }

    async fn can_raise(&self) -> mpris_server::zbus::fdo::Result<bool> {
        Ok(self.config.can_raise())
    }

    async fn has_track_list(&self) -> mpris_server::zbus::fdo::Result<bool> {
        // TODO: Implement track lists for Mpris
        Ok(false)
    }

    async fn identity(&self) -> mpris_server::zbus::fdo::Result<String> {
        Ok(self.config.identity())
    }

    async fn desktop_entry(&self) -> mpris_server::zbus::fdo::Result<String> {
        // TODO: Desktop entry
        Err(mpris_server::zbus::fdo::Error::NotSupported(
            "TBD".to_string(),
        ))
    }

    async fn supported_uri_schemes(&self) -> mpris_server::zbus::fdo::Result<Vec<String>> {
        Ok(vec![String::from("file")])
    }

    async fn supported_mime_types(&self) -> mpris_server::zbus::fdo::Result<Vec<String>> {
        Ok(supported_mime_types())
    }
}

impl PlayerInterface for MprisInterface {
    async fn next(&self) -> MprisResult<()> {
        get_response(self.player.skip_next())
    }

    async fn previous(&self) -> MprisResult<()> {
        get_response(self.player.skip_previous())
    }

    async fn pause(&self) -> MprisResult<()> {
        get_response(self.player.pause())
    }

    async fn play_pause(&self) -> MprisResult<()> {
        get_response(self.player.toggle_playing())
    }

    async fn stop(&self) -> MprisResult<()> {
        get_response(self.player.stop())
    }

    async fn play(&self) -> MprisResult<()> {
        get_response(self.player.play(None))
    }

    async fn seek(&self, offset: mpris_server::Time) -> MprisResult<()> {
        get_response(
            self.player
                .seek(SignedDuration::from_secs(offset.as_secs())),
        )
    }

    async fn set_position(
        &self,
        track_id: mpris_server::TrackId,
        position: mpris_server::Time,
    ) -> MprisResult<()> {
        let meta = match self.metadata().await {
            Ok(meta) => meta,
            Err(e) => {
                return Err(MprisError::Failed(format!(
                    "Could not get the metadata: {e}"
                )));
            }
        };
        if Some(track_id) != meta.trackid() {
            return Err(MprisError::InvalidArgs(
                "The track id provided doesn't match with the current track id".to_string(),
            ));
        }
        get_response(
            self.player.set_position(Duration::from_millis(
                position
                    .as_millis()
                    .clamp(0, u32::MAX.into())
                    .try_into()
                    .unwrap(),
            )),
        )
    }

    async fn open_uri(&self, uri: String) -> MprisResult<()> {
        match self.player.open_uri(Path::new(&uri)) {
            Ok(_) => Ok(()),
            Err(e) => Err(MprisError::Failed(e.to_string())),
        }
    }

    async fn playback_status(&self) -> MprisResult<mpris_server::PlaybackStatus> {
        Ok(self.player.playback_state().into())
    }

    async fn loop_status(&self) -> MprisResult<mpris_server::LoopStatus> {
        Ok(self.player.loop_state().into())
    }

    async fn set_loop_status(
        &self,
        loop_status: mpris_server::LoopStatus,
    ) -> mpris_server::zbus::Result<()> {
        self.player.set_loop_state(loop_status.into());
        Ok(())
    }

    async fn rate(&self) -> MprisResult<mpris_server::PlaybackRate> {
        Ok(mpris_server::PlaybackRate::from(1))
    }

    async fn set_rate(&self, _rate: mpris_server::PlaybackRate) -> mpris_server::zbus::Result<()> {
        Err(mpris_server::zbus::Error::Unsupported)
    }

    async fn shuffle(&self) -> MprisResult<bool> {
        Ok(self.player.shuffle_state().enabled())
    }

    async fn set_shuffle(&self, shuffle: bool) -> mpris_server::zbus::Result<()> {
        let shuffle_state = match shuffle {
            true => ShuffleState::On,
            false => ShuffleState::Off,
        };
        if let Err(e) = self.player.set_shuffle_state(shuffle_state) {
            return Err(get_error(e).into());
        }
        Ok(())
    }

    async fn metadata(&self) -> MprisResult<mpris_server::Metadata> {
        Ok(current_meta(&self.player, &self.cover_cache).unwrap_or_default())
    }

    async fn volume(&self) -> MprisResult<mpris_server::Volume> {
        Ok(self.player.volume().get())
    }

    async fn set_volume(&self, volume: mpris_server::Volume) -> mpris_server::zbus::Result<()> {
        self.player.set_volume(PlayerVolume::new(volume));
        Ok(())
    }

    async fn position(&self) -> MprisResult<mpris_server::Time> {
        Ok(mpris_server::Time::from_nanos(
            self.player
                .position()
                .as_nanos()
                .try_into()
                .unwrap_or(i64::MAX),
        ))
    }

    async fn minimum_rate(&self) -> MprisResult<mpris_server::PlaybackRate> {
        Ok(mpris_server::PlaybackRate::from(1))
    }

    async fn maximum_rate(&self) -> MprisResult<mpris_server::PlaybackRate> {
        Ok(mpris_server::PlaybackRate::from(1))
    }

    async fn can_go_next(&self) -> MprisResult<bool> {
        Ok(self.player.can_go_next())
    }

    async fn can_go_previous(&self) -> MprisResult<bool> {
        Ok(self.player.can_go_previous())
    }

    async fn can_play(&self) -> MprisResult<bool> {
        Ok(self.player.can_play())
    }

    async fn can_pause(&self) -> MprisResult<bool> {
        Ok(self.player.can_pause())
    }

    async fn can_seek(&self) -> mpris_server::zbus::fdo::Result<bool> {
        Ok(self.player.can_seek())
    }

    async fn can_control(&self) -> MprisResult<bool> {
        Ok(true)
    }
}

/// The navigation capability properties, read fresh from the handle: they move with the
/// queue and the play position, so every batch that can move either reports them, and
/// `CanGoPrevious` must account for the rewind-threshold restart.
fn can_go_properties(player: &Player) -> [Property; 2] {
    [
        Property::CanGoPrevious(player.can_go_previous()),
        Property::CanGoNext(player.can_go_next()),
    ]
}

/// Whether the error means the D-Bus connection is dead and the server must be restarted.
fn needs_restart(error: &mpris_server::zbus::Error) -> bool {
    use std::io::ErrorKind;
    match error {
        mpris_server::zbus::Error::InputOutput(io_err) => matches!(
            io_err.kind(),
            ErrorKind::BrokenPipe
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::NotConnected
                | ErrorKind::TimedOut
        ),
        mpris_server::zbus::Error::NameTaken => true,
        _ => false,
    }
}

/// Creates the server and publishes the current playback state as its initial properties.
async fn start_server(
    interface: MprisInterface,
) -> Result<Server<MprisInterface>, mpris_server::zbus::Error> {
    trace!("Starting the MPRIS server");
    let identifier = interface.config.identifier();
    let server = match Server::new(&identifier, interface.clone()).await {
        Ok(server) => server,
        Err(e) => {
            error!("Failed to start the MPRIS server: {e}");
            return Err(e);
        }
    };

    let state = interface.player.player_state_ref().clone();

    let mut properties = vec![
        Property::PlaybackStatus(state.playback_state.into()),
        Property::LoopStatus(state.loop_state.into()),
        Property::Shuffle(state.shuffle_enabled()),
        Property::Volume(interface.player.volume().get()),
        Property::CanPlay(state.can_play()),
        Property::CanPause(state.can_pause()),
        Property::CanSeek(state.can_seek()),
        Property::Metadata(
            current_meta(&interface.player, &interface.cover_cache).unwrap_or_default(),
        ),
    ];
    properties.extend(can_go_properties(&interface.player));

    if let Err(e) = server.properties_changed(properties).await {
        error!("Could not set the initial server properties: {e}");
    } else {
        trace!("Successfully set the initial server properties");
    }

    Ok(server)
}

/// Builds the metadata for the current track, or `None` when the queue has no current track or its ID no longer resolves.
fn current_meta(player: &Player, cover_cache: &Arc<CoverCache>) -> Option<mpris_server::Metadata> {
    let (id, position) = {
        let state = player.player_state_ref();
        (state.current_id()?, state.position)
    };
    let track = player.library.find_track_by_id(id).ok()?;
    Some(get_meta(cover_cache, &track, position))
}

/// Builds the MPRIS metadata for a track, including cover art when it is cached.
pub(crate) fn get_meta(
    cover_cache: &Arc<CoverCache>,
    track: &Track,
    position: usize,
) -> mpris_server::Metadata {
    use mpris_server::{Time, builder::MetadataBuilder};

    let builder = MetadataBuilder::default()
        .length(Time::from_nanos(
            track.duration.as_nanos().try_into().unwrap_or(i64::MAX),
        ))
        .url(track.path.to_string_lossy())
        .artist(
            track
                .artists
                .as_ref()
                .map(|a| sanitize_mpris_strings(a))
                .unwrap_or(vec!["Unknown artist".to_string()]),
        )
        .title(sanitize_mpris_string(
            &track.title.clone().unwrap_or_default(),
        ))
        .album(sanitize_mpris_string(
            &track.album.clone().unwrap_or_default(),
        ))
        .genre(
            track
                .genres
                .as_ref()
                .map(|g| sanitize_mpris_strings(g))
                .unwrap_or(vec!["Unknown genre".to_string()]),
        )
        .comment(track.comment.as_ref().map(|c| sanitize_mpris_string(c)))
        .track_number(track.track.unwrap_or(0).try_into().unwrap_or(0))
        .disc_number(track.disc.unwrap_or(0).try_into().unwrap_or(0))
        .lyrics(sanitize_mpris_string(&match &track.lyrics {
            Some(lyrics) => {
                use lrc_rs::LyricsAccess;

                match lyrics {
                    Lyrics::Synced(synced) => synced.clone().to_unsynced(),
                    Lyrics::Unsynced { lyrics, reason: _ } => lyrics.to_string(),
                }
            }
            None => String::new(),
        }))
        .trackid(track.dbus_track_id(position));

    let builder = if let Some(cover) = cover_cache.fetch(track) {
        builder.art_url(cover.cover.to_string_lossy().to_string())
    } else {
        builder
    };

    builder.build()
}

#[cfg(test)]
mod tests {
    use mpris_server::Metadata;

    use super::*;
    use crate::{event_pipeline::EventPipeline, playback::state::PlayerState};

    fn meta(title: &str) -> Metadata {
        Metadata::builder().title(title).build()
    }

    fn can_go(next: bool) -> [Property; 2] {
        [Property::CanGoPrevious(true), Property::CanGoNext(next)]
    }

    #[test]
    fn first_refresh_emits_everything() {
        let mut last = LastSent::default();

        // Metadata plus both navigation capabilities.
        assert_eq!(last.refresh(meta("song"), can_go(true)).len(), 3);
    }

    #[test]
    fn unchanged_refresh_emits_nothing() {
        // The cover-extraction burst path: identical values must not signal.
        let mut last = LastSent::default();
        last.refresh(meta("song"), can_go(true));

        assert!(last.refresh(meta("song"), can_go(true)).is_empty());
    }

    #[test]
    fn landed_cover_emits_only_metadata() {
        let mut last = LastSent::default();
        last.refresh(Metadata::default(), can_go(true));

        let changed = last.refresh(meta("song"), can_go(true));

        assert_eq!(changed, vec![Property::Metadata(meta("song"))]);
    }

    #[test]
    fn capability_flip_emits_only_can_go() {
        let mut last = LastSent::default();
        last.refresh(meta("song"), can_go(true));

        let changed = last.refresh(meta("song"), can_go(false));

        assert_eq!(changed, vec![Property::CanGoNext(false)]);
    }

    #[test]
    fn player_state_refresh_dispatches_command() {
        let connection = MprisConnection::default();
        let state = PlayerState::empty(EventPipeline::mock(), connection.dispatch);

        state.refresh_mpris_metadata();

        assert!(matches!(
            connection.receiver.try_recv(),
            Ok(Command::RefreshMetadata)
        ));
    }
}
