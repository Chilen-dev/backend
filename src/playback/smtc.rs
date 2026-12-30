//! Windows media integration via the System Media Transport Controls (SMTC).
//!
//! This is the MPRIS counterpart ([`super::mpris`]): the OS media overlay, lock screen media
//! card, and hardware media keys read their state from here and send transport commands back.
//! Same shape as the MPRIS module - a connection/dispatch pair plus a worker thread - but the
//! transport is WinRT instead of D-Bus.
//!
//! Two platform facts shape the implementation:
//! - **Carrier:** `SystemMediaTransportControls::GetForCurrentView()` requires a `CoreWindow`
//!   (UWP-only), so desktop apps reach SMTC through a headless [`MediaPlayer`] instead. The
//!   player has no source and its command manager is detached, making it a pure carrier we
//!   drive manually.
//! - **Apartment:** the worker initializes its own MTA WinRT apartment, so nothing here ever
//!   touches the UI thread's COM state.

use std::{
    path::PathBuf,
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};

use log::{error, trace, warn};
use windows::{
    Foundation::{TimeSpan, TypedEventHandler},
    Media::{
        AutoRepeatModeChangeRequestedEventArgs, MediaPlaybackAutoRepeatMode, MediaPlaybackStatus,
        MediaPlaybackType, Playback::MediaPlayer, PlaybackPositionChangeRequestedEventArgs,
        ShuffleEnabledChangeRequestedEventArgs, SystemMediaTransportControls,
        SystemMediaTransportControlsButton as Button,
        SystemMediaTransportControlsButtonPressedEventArgs,
        SystemMediaTransportControlsTimelineProperties,
    },
    Storage::{StorageFile, Streams::RandomAccessStreamReference},
    Win32::System::WinRT::{RO_INIT_MULTITHREADED, RoInitialize, RoUninitialize},
    core::HSTRING,
};

use crate::{
    music_lib::{TrackId, covers::CoverCache},
    playback::{LoopState, PlaybackState, Player, ShuffleState},
};

/// How often the worker wakes without a notification: progress bars advance on this tick.
const POSITION_TICK: Duration = Duration::from_secs(1);

/// One-shot command or change notification for the SMTC worker.
#[derive(Debug, Clone)]
enum Command {
    Refresh,
}

/// The two ends of the SMTC notification channel: the dispatch handle and the worker's receiver.
#[derive(Debug)]
pub(crate) struct SmtcConnection {
    pub dispatch: SmtcDispatch,
    receiver: mpsc::Receiver<Command>,
}

impl Default for SmtcConnection {
    fn default() -> Self {
        let (dispatch, receiver) = mpsc::channel();
        Self {
            dispatch: SmtcDispatch(Arc::new(dispatch)),
            receiver,
        }
    }
}

/// Send-only handle used to notify the SMTC worker of changes.
#[derive(Debug, Clone)]
pub(crate) struct SmtcDispatch(Arc<mpsc::Sender<Command>>);

impl SmtcDispatch {
    pub fn refresh(&self) {
        let _ = self.0.send(Command::Refresh);
    }
}

/// Handle to the Windows media integration (SMTC).
#[derive(Debug)]
pub struct Smtc {
    dispatch: SmtcDispatch,
}

impl Smtc {
    /// Starts the SMTC worker thread.
    pub(crate) fn try_new(
        player: Arc<Player>,
        cover_cache: Arc<CoverCache>,
        connection: SmtcConnection,
    ) -> Result<Self, crate::Error> {
        let SmtcConnection { dispatch, receiver } = connection;

        if let Err(e) = thread::Builder::new()
            .name("smtc_server".to_owned())
            .spawn(move || {
                smtc_loop(
                    SmtcInterface {
                        player,
                        cover_cache,
                    },
                    receiver,
                )
            })
        {
            error!("Failed to start the SMTC server thread: {e}");
            return Err(crate::Error::SmtcLaunchFailed(e.to_string()));
        }

        Ok(Self { dispatch })
    }

    /// Asks the worker to re-read the player state and push whatever changed.
    pub fn refresh(&self) {
        self.dispatch.refresh();
    }
}

/// What the worker reads from the player on every wake-up.
struct SmtcInterface {
    player: Arc<Player>,
    cover_cache: Arc<CoverCache>,
}

/// Everything SMTC displays, as one comparable value: the worker pushes only what changed,
/// mirroring the MPRIS [`LastSent`] dedup so a burst of identical refreshes costs one write.
///
/// [`LastSent`]: super::mpris::LastSent
#[derive(Debug, PartialEq)]
struct Snapshot {
    status: MediaPlaybackStatus,
    track: Option<TrackId>,
    title: String,
    artist: String,
    album: String,
    /// The cached cover path; content-addressed by `CoverId`, so path equality is art equality.
    art: Option<PathBuf>,
    duration: Duration,
    position_secs: u64,
    repeat: MediaPlaybackAutoRepeatMode,
    shuffle: bool,
}

impl SmtcInterface {
    /// Pushes whatever changed since `last` into SMTC.
    ///
    /// Individual push failures are logged, never fatal. The next wake-up retries them against the
    /// same snapshot.
    fn refresh(&self, smtc: &SystemMediaTransportControls, last: &mut Option<Snapshot>) {
        let snap = snapshot(&self.player, &self.cover_cache);
        let prev = last.as_ref();

        if prev.is_none_or(|p| p.status != snap.status) {
            log_push("playback status", smtc.SetPlaybackStatus(snap.status));
        }
        if prev.is_none_or(|p| {
            p.track != snap.track
                || p.title != snap.title
                || p.artist != snap.artist
                || p.album != snap.album
                || p.art != snap.art
        }) {
            log_push("display", push_display(smtc, &snap));
        }
        if prev.is_none_or(|p| {
            p.position_secs != snap.position_secs
                || p.duration != snap.duration
                || p.status != snap.status
        }) {
            log_push("timeline", push_timeline(smtc, &snap));
        }
        if prev.is_none_or(|p| p.repeat != snap.repeat) {
            log_push("repeat mode", smtc.SetAutoRepeatMode(snap.repeat));
        }
        if prev.is_none_or(|p| p.shuffle != snap.shuffle) {
            log_push("shuffle", smtc.SetShuffleEnabled(snap.shuffle));
        }

        *last = Some(snap);
    }
}

fn log_push(what: &str, result: windows::core::Result<()>) {
    match result {
        Ok(()) => trace!("Pushed the SMTC {what}"),
        Err(e) => warn!("Could not update the SMTC {what}: {e}"),
    }
}

/// Reads the current player state into the SMTC-facing snapshot.
fn snapshot(player: &Player, covers: &CoverCache) -> Snapshot {
    let id = {
        let state = player.player_state_ref();
        state.current_id()
    };
    let track = id.and_then(|id| player.library.find_track_by_id(id).ok());
    let (title, artist, album, duration, art) = match track.as_deref() {
        Some(t) => (
            t.title.clone().unwrap_or_default().to_string(),
            t.artists
                .as_ref()
                .map(|a| {
                    a.iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_else(|| "Unknown artist".to_owned()),
            t.album.clone().unwrap_or_default().to_string(),
            t.duration,
            covers.fetch(t).map(|cover| cover.cover),
        ),
        None => (
            String::new(),
            String::new(),
            String::new(),
            Duration::ZERO,
            None,
        ),
    };

    Snapshot {
        status: player.playback_state().into(),
        track: id,
        title,
        artist,
        album,
        art,
        duration,
        position_secs: player.position().as_secs(),
        repeat: player.loop_state().into(),
        shuffle: player.shuffle_state() == ShuffleState::On,
    }
}

/// Commits the display updater: identity text plus a thumbnail reference to the cover cache file.
fn push_display(smtc: &SystemMediaTransportControls, snap: &Snapshot) -> windows::core::Result<()> {
    let updater = smtc.DisplayUpdater()?;
    // Clear first: without it, a track with no cover would keep the previous track's art.
    updater.ClearAll()?;
    updater.SetType(MediaPlaybackType::Music)?;
    let music = updater.MusicProperties()?;
    music.SetTitle(&HSTRING::from(snap.title.as_str()))?;
    music.SetArtist(&HSTRING::from(snap.artist.as_str()))?;
    music.SetAlbumTitle(&HSTRING::from(snap.album.as_str()))?;
    if let Some(path) = &snap.art {
        let file =
            StorageFile::GetFileFromPathAsync(&HSTRING::from(path.to_string_lossy().as_ref()))?;
        let file = pollster::block_on(file.into_future())?;
        // The thumbnail is the art channel for Music: CopyFromFileAsync targets media
        // files (it extracts embedded tags+art) and can silently return false for a
        // bare image, leaving the session with no art or a stale one.
        let thumb = RandomAccessStreamReference::CreateFromFile(&file)?;
        updater.SetThumbnail(&thumb)?;
    }
    updater.Update()?;
    Ok(())
}

/// Publishes the playback range and the current position for the OS progress bar.
fn push_timeline(
    smtc: &SystemMediaTransportControls,
    snap: &Snapshot,
) -> windows::core::Result<()> {
    let timeline = SystemMediaTransportControlsTimelineProperties::new()?;
    timeline.SetStartTime(TimeSpan::from(Duration::ZERO))?;
    timeline.SetEndTime(TimeSpan::from(snap.duration))?;
    let position = Duration::from_secs(snap.position_secs.min(snap.duration.as_secs()));
    timeline.SetPosition(TimeSpan::from(position))?;
    smtc.UpdateTimelineProperties(&timeline)
}

impl From<PlaybackState> for MediaPlaybackStatus {
    fn from(value: PlaybackState) -> Self {
        match value {
            PlaybackState::Playing => MediaPlaybackStatus::Playing,
            PlaybackState::Paused => MediaPlaybackStatus::Paused,
            PlaybackState::Stopped => MediaPlaybackStatus::Stopped,
        }
    }
}

impl From<LoopState> for MediaPlaybackAutoRepeatMode {
    fn from(value: LoopState) -> Self {
        match value {
            LoopState::Off => MediaPlaybackAutoRepeatMode::None,
            LoopState::Playlist => MediaPlaybackAutoRepeatMode::List,
            LoopState::Track => MediaPlaybackAutoRepeatMode::Track,
        }
    }
}

impl From<MediaPlaybackAutoRepeatMode> for LoopState {
    fn from(value: MediaPlaybackAutoRepeatMode) -> Self {
        match value {
            MediaPlaybackAutoRepeatMode::Track => LoopState::Track,
            MediaPlaybackAutoRepeatMode::List => LoopState::Playlist,
            _ => LoopState::Off,
        }
    }
}

/// Enables the buttons the player answers.
///
/// Handlers run on WinRT threadpool threads. They only call into `Player`, which routes everything
/// through the playback loop's command channel.
fn setup(smtc: &SystemMediaTransportControls, player: &Arc<Player>) -> windows::core::Result<()> {
    // Master switch: without it the shell ignores the session entirely - the per-button
    // flags below still return Ok, but no controls appear anywhere.
    smtc.SetIsEnabled(true)?;
    smtc.SetIsPlayEnabled(true)?;
    smtc.SetIsPauseEnabled(true)?;
    smtc.SetIsStopEnabled(true)?;
    smtc.SetIsNextEnabled(true)?;
    smtc.SetIsPreviousEnabled(true)?;

    let buttons = Arc::clone(player);
    let handler = TypedEventHandler::<
        SystemMediaTransportControls,
        SystemMediaTransportControlsButtonPressedEventArgs,
    >::new(move |_sender, args| {
        let Some(args) = args.as_ref() else {
            return Ok(());
        };
        let result = match args.Button()? {
            Button::Play => buttons.play(None),
            Button::Pause => buttons.pause(),
            Button::Stop => buttons.stop(),
            Button::Next => buttons.skip_next(),
            Button::Previous => buttons.skip_previous(),
            _ => Ok(()),
        };
        if let Err(e) = result {
            trace!("The SMTC button was rejected: {e}");
        }
        Ok(())
    });
    smtc.ButtonPressed(&handler)?;

    let repeater = Arc::clone(player);
    let handler = TypedEventHandler::<
        SystemMediaTransportControls,
        AutoRepeatModeChangeRequestedEventArgs,
    >::new(move |_sender, args| {
        if let Some(args) = args.as_ref() {
            repeater.set_loop_state(args.RequestedAutoRepeatMode()?.into());
        }
        Ok(())
    });
    smtc.AutoRepeatModeChangeRequested(&handler)?;

    let shuffler = Arc::clone(player);
    let handler = TypedEventHandler::<
        SystemMediaTransportControls,
        ShuffleEnabledChangeRequestedEventArgs,
    >::new(move |_sender, args| {
        if let Some(args) = args.as_ref() {
            let state = if args.RequestedShuffleEnabled()? {
                ShuffleState::On
            } else {
                ShuffleState::Off
            };
            if let Err(e) = shuffler.set_shuffle_state(state) {
                trace!("The SMTC shuffle change was rejected: {e}");
            }
        }
        Ok(())
    });
    smtc.ShuffleEnabledChangeRequested(&handler)?;

    let seeker = Arc::clone(player);
    let handler = TypedEventHandler::<
        SystemMediaTransportControls,
        PlaybackPositionChangeRequestedEventArgs,
    >::new(move |_sender, args| {
        if let Some(args) = args.as_ref() {
            let ticks = args.RequestedPlaybackPosition()?.Duration;
            let position = Duration::from_nanos(ticks.max(0) as u64).saturating_mul(100);
            if let Err(e) = seeker.set_position(position) {
                trace!("The SMTC position change was rejected: {e}");
            }
        }
        Ok(())
    });
    smtc.PlaybackPositionChangeRequested(&handler)?;

    Ok(())
}

/// Serves SMTC events until every [`Command`] sender is dropped.
fn smtc_loop(interface: SmtcInterface, receiver: mpsc::Receiver<Command>) {
    trace!("Starting the SMTC server");

    // The worker's own MTA apartment. Declared first so it outlives every WinRT object
    // below (locals drop in reverse declaration order).
    struct Apartment;
    impl Drop for Apartment {
        fn drop(&mut self) {
            unsafe { RoUninitialize() };
        }
    }
    let _apartment = match unsafe { RoInitialize(RO_INIT_MULTITHREADED) } {
        Ok(()) => Apartment,
        Err(e) => {
            error!("Could not initialize WinRT for the SMTC server: {e}");
            return;
        }
    };

    // The carrier: GetForCurrentView() needs a CoreWindow (UWP-only), so desktop apps reach
    // SMTC through a headless MediaPlayer with no source of its own.
    let media = match MediaPlayer::new() {
        Ok(media) => media,
        Err(e) => {
            error!("Could not create the SMTC media player: {e}");
            return;
        }
    };
    if let Err(e) = media
        .CommandManager()
        .and_then(|manager| manager.SetIsEnabled(false))
    {
        warn!("Could not detach the SMTC command manager: {e}");
    }
    let smtc = match media.SystemMediaTransportControls() {
        Ok(smtc) => smtc,
        Err(e) => {
            error!("Could not reach the SMTC endpoint: {e}");
            return;
        }
    };
    if let Err(e) = setup(&smtc, &interface.player) {
        error!("Could not configure the SMTC endpoint: {e}");
        return;
    }
    trace!("The SMTC endpoint is ready");

    // Wakes on notifications and on the position tick; exits once every sender dropped.
    let mut last: Option<Snapshot> = None;
    while let Ok(Command::Refresh) | Err(mpsc::RecvTimeoutError::Timeout) =
        receiver.recv_timeout(POSITION_TICK)
    {
        interface.refresh(&smtc, &mut last);
    }

    trace!("SMTC server stopping");
}
