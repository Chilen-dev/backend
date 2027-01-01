//! macOS media integration via the Now Playing info center and remote command center.
//!
//! This is the macOS counterpart to [`super::mpris`] and [`super::smtc`]: Control Center's
//! Now Playing card, the menu-bar media widget, and hardware media keys read their state
//! from [`MPNowPlayingInfoCenter`] and send transport commands back through
//! [`MPRemoteCommandCenter`].

use std::{
    path::{Path, PathBuf},
    ptr::NonNull,
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};

use block2::RcBlock;
use log::{error, trace, warn};
use objc2::{
    AllocAnyThread,
    rc::{Retained, autoreleasepool},
    runtime::AnyObject,
};
use objc2_app_kit::NSImage;
use objc2_core_foundation::CGSize;
use objc2_foundation::{NSMutableDictionary, NSNumber, NSString};
use objc2_media_player::{
    MPChangePlaybackPositionCommandEvent, MPChangeRepeatModeCommandEvent,
    MPChangeShuffleModeCommandEvent, MPMediaItemArtwork, MPMediaItemPropertyAlbumTitle,
    MPMediaItemPropertyArtist, MPMediaItemPropertyArtwork, MPMediaItemPropertyPlaybackDuration,
    MPMediaItemPropertyTitle, MPNowPlayingInfoCenter, MPNowPlayingInfoMediaType,
    MPNowPlayingInfoPropertyDefaultPlaybackRate, MPNowPlayingInfoPropertyElapsedPlaybackTime,
    MPNowPlayingInfoPropertyMediaType, MPNowPlayingInfoPropertyPlaybackQueueCount,
    MPNowPlayingInfoPropertyPlaybackQueueIndex, MPNowPlayingInfoPropertyPlaybackRate,
    MPNowPlayingPlaybackState, MPRemoteCommand, MPRemoteCommandCenter, MPRemoteCommandEvent,
    MPRemoteCommandHandlerStatus, MPRepeatType, MPShuffleType,
};

use crate::{
    music_lib::{TrackId, covers::CoverCache},
    playback::{LoopState, PlaybackState, Player, ShuffleState},
};

/// How often the worker wakes without a notification: progress bars advance on this tick.
const POSITION_TICK: Duration = Duration::from_secs(1);

/// One-shot command or change notification for the Now Playing worker.
#[derive(Debug, Clone, Copy)]
enum Command {
    Refresh,
}

/// The two ends of the Now Playing notification channel: the dispatch handle and the worker's receiver.
#[derive(Debug)]
pub(crate) struct NowPlayingConnection {
    pub dispatch: NowPlayingDispatch,
    receiver: mpsc::Receiver<Command>,
}

impl Default for NowPlayingConnection {
    fn default() -> Self {
        let (dispatch, receiver) = mpsc::channel();
        Self {
            dispatch: NowPlayingDispatch(Arc::new(dispatch)),
            receiver,
        }
    }
}

/// Send-only handle used to notify the Now Playing worker of changes.
#[derive(Debug, Clone)]
pub(crate) struct NowPlayingDispatch(Arc<mpsc::Sender<Command>>);

impl NowPlayingDispatch {
    pub fn refresh(&self) {
        let _ = self.0.send(Command::Refresh);
    }
}

/// Handle to the macOS media integration (Now Playing).
#[derive(Debug)]
pub struct NowPlaying {
    dispatch: NowPlayingDispatch,
}

impl NowPlaying {
    /// Starts the Now Playing worker thread.
    pub(crate) fn try_new(
        player: Arc<Player>,
        cover_cache: Arc<CoverCache>,
        connection: NowPlayingConnection,
    ) -> Result<Self, crate::Error> {
        let NowPlayingConnection { dispatch, receiver } = connection;

        if let Err(e) = thread::Builder::new()
            .name("now_playing".to_owned())
            .spawn(move || {
                now_playing_loop(
                    NowPlayingInterface {
                        player,
                        cover_cache,
                    },
                    receiver,
                )
            })
        {
            error!("Failed to start the Now Playing server thread: {e}");
            return Err(crate::Error::NowPlayingLaunchFailed(e.to_string()));
        }

        Ok(Self { dispatch })
    }

    /// Asks the worker to re-read the player state and push whatever changed.
    pub fn refresh(&self) {
        self.dispatch.refresh();
    }
}

/// What the worker reads from the player on every wake-up.
struct NowPlayingInterface {
    player: Arc<Player>,
    cover_cache: Arc<CoverCache>,
}

/// Everything Now Playing displays, as one comparable value: the worker pushes only what changed,
/// mirroring the SMTC snapshot dedup so a burst of identical refreshes costs one update.
#[derive(Debug, PartialEq)]
struct Snapshot {
    status: PlaybackState,
    track: Option<TrackId>,
    title: String,
    artist: String,
    album: String,
    /// The cached cover path; content-addressed by `CoverId`, so path equality is art equality.
    art: Option<PathBuf>,
    duration: Duration,
    position: Duration,
    queue_index: Option<usize>,
    queue_len: usize,
    repeat: LoopState,
    shuffle: bool,
}

impl NowPlayingInterface {
    /// Pushes whatever changed since `last` into Now Playing.
    fn refresh(
        &self,
        center: &MPNowPlayingInfoCenter,
        last: &mut Option<Snapshot>,
        artwork: &mut Option<(PathBuf, Retained<MPMediaItemArtwork>)>,
    ) {
        let snap = snapshot(&self.player, &self.cover_cache);
        if last.as_ref() == Some(&snap) {
            return;
        }
        let prev = last.as_ref();

        if prev.is_none_or(|p| p.repeat != snap.repeat) {
            let command =
                unsafe { MPRemoteCommandCenter::sharedCommandCenter().changeRepeatModeCommand() };
            unsafe { command.setCurrentRepeatType(snap.repeat.into()) };
        }
        if prev.is_none_or(|p| p.shuffle != snap.shuffle) {
            let command =
                unsafe { MPRemoteCommandCenter::sharedCommandCenter().changeShuffleModeCommand() };
            unsafe { command.setCurrentShuffleType(shuffle_type(snap.shuffle)) };
        }

        push_now_playing(center, &snap, artwork);
        *last = Some(snap);
    }
}

/// Reads the current player state into the Now Playing-facing snapshot.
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
        status: player.playback_state(),
        track: id,
        title,
        artist,
        album,
        art,
        duration,
        position: player.position(),
        queue_index: player.queue_position(),
        queue_len: player.queue_len(),
        repeat: player.loop_state(),
        shuffle: player.shuffle_state() == ShuffleState::On,
    }
}

/// Commits the snapshot to Now Playing, clearing it while stopped.
fn push_now_playing(
    center: &MPNowPlayingInfoCenter,
    snap: &Snapshot,
    artwork: &mut Option<(PathBuf, Retained<MPMediaItemArtwork>)>,
) {
    if snap.track.is_none() || snap.status == PlaybackState::Stopped {
        *artwork = None;
        unsafe {
            center.setNowPlayingInfo(None);
            center.setPlaybackState(MPNowPlayingPlaybackState::Stopped);
        }
        return;
    }

    let info = NSMutableDictionary::<NSString, AnyObject>::new();
    insert_string(&info, unsafe { MPMediaItemPropertyTitle }, &snap.title);
    insert_string(&info, unsafe { MPMediaItemPropertyArtist }, &snap.artist);
    insert_string(&info, unsafe { MPMediaItemPropertyAlbumTitle }, &snap.album);
    insert_number(
        &info,
        unsafe { MPMediaItemPropertyPlaybackDuration },
        NSNumber::new_f64(snap.duration.as_secs_f64()),
    );
    let elapsed = snap.position.min(snap.duration).as_secs_f64();
    insert_number(
        &info,
        unsafe { MPNowPlayingInfoPropertyElapsedPlaybackTime },
        NSNumber::new_f64(elapsed),
    );
    let rate = if snap.status == PlaybackState::Playing {
        1.0
    } else {
        0.0
    };
    insert_number(
        &info,
        unsafe { MPNowPlayingInfoPropertyPlaybackRate },
        NSNumber::new_f64(rate),
    );
    insert_number(
        &info,
        unsafe { MPNowPlayingInfoPropertyDefaultPlaybackRate },
        NSNumber::new_f64(1.0),
    );
    insert_number(
        &info,
        unsafe { MPNowPlayingInfoPropertyMediaType },
        NSNumber::new_usize(MPNowPlayingInfoMediaType::Audio.0),
    );
    if snap.queue_len > 0 {
        if let Some(index) = snap.queue_index {
            insert_number(
                &info,
                unsafe { MPNowPlayingInfoPropertyPlaybackQueueIndex },
                NSNumber::new_usize(index),
            );
        }
        insert_number(
            &info,
            unsafe { MPNowPlayingInfoPropertyPlaybackQueueCount },
            NSNumber::new_usize(snap.queue_len),
        );
    }

    if let Some(path) = &snap.art {
        if artwork.as_ref().map(|(p, _)| p) != Some(path) {
            *artwork = load_artwork(path).map(|art| (path.clone(), art));
        }
        if let Some((_, art)) = artwork.as_ref() {
            let art: &AnyObject = art;
            info.insert(unsafe { MPMediaItemPropertyArtwork }, art);
        }
    } else {
        *artwork = None;
    }

    unsafe {
        center.setNowPlayingInfo(Some(&info));
        center.setPlaybackState(snap.status.into());
    }
}

fn insert_string(dict: &NSMutableDictionary<NSString, AnyObject>, key: &NSString, value: &str) {
    let value = NSString::from_str(value);
    dict.insert(key, &value);
}

fn insert_number(
    dict: &NSMutableDictionary<NSString, AnyObject>,
    key: &NSString,
    value: Retained<NSNumber>,
) {
    dict.insert(key, &value);
}

/// Loads a cached cover image into an artwork object that serves the requested size.
fn load_artwork(path: &Path) -> Option<Retained<MPMediaItemArtwork>> {
    let file = NSString::from_str(&path.to_string_lossy());
    let Some(image) = NSImage::initWithContentsOfFile(NSImage::alloc(), &file) else {
        warn!(
            "Could not load the Now Playing cover art: {}",
            path.display()
        );
        return None;
    };
    let size = image.size();
    let handler_image = image.clone();
    let handler =
        RcBlock::new(move |_size: CGSize| -> NonNull<NSImage> { NonNull::from(&*handler_image) });
    Some(unsafe {
        MPMediaItemArtwork::initWithBoundsSize_requestHandler(
            MPMediaItemArtwork::alloc(),
            size,
            &handler,
        )
    })
}

/// Remote command endpoints registered with the command center.
///
/// Removing the handlers on drop lets the process exit cleanly and stops the system from calling
/// into a worker that is going away.
struct Handlers {
    entries: Vec<(Retained<MPRemoteCommand>, Retained<AnyObject>)>,
}

impl Drop for Handlers {
    fn drop(&mut self) {
        for (command, token) in self.entries.drain(..) {
            unsafe { command.removeTarget(Some(&*token)) };
        }
    }
}

fn register(
    command: Retained<MPRemoteCommand>,
    handler: impl Fn(NonNull<MPRemoteCommandEvent>) -> MPRemoteCommandHandlerStatus + 'static,
    entries: &mut Vec<(Retained<MPRemoteCommand>, Retained<AnyObject>)>,
) {
    let block = RcBlock::new(handler);
    let token = unsafe { command.addTargetWithHandler(&block) };
    unsafe { command.setEnabled(true) };
    entries.push((command, token));
}

/// Registers the transport commands the player answers.
fn setup(center: &MPRemoteCommandCenter, player: &Arc<Player>) -> Handlers {
    let mut entries = Vec::new();

    let handler = Arc::clone(player);
    register(
        unsafe { center.playCommand() },
        move |_| command_status(handler.play(None)),
        &mut entries,
    );

    let handler = Arc::clone(player);
    register(
        unsafe { center.pauseCommand() },
        move |_| command_status(handler.pause()),
        &mut entries,
    );

    let handler = Arc::clone(player);
    register(
        unsafe { center.togglePlayPauseCommand() },
        move |_| command_status(handler.toggle_playing()),
        &mut entries,
    );

    let handler = Arc::clone(player);
    register(
        unsafe { center.stopCommand() },
        move |_| command_status(handler.stop()),
        &mut entries,
    );

    let handler = Arc::clone(player);
    register(
        unsafe { center.nextTrackCommand() },
        move |_| command_status(handler.skip_next()),
        &mut entries,
    );

    let handler = Arc::clone(player);
    register(
        unsafe { center.previousTrackCommand() },
        move |_| command_status(handler.skip_previous()),
        &mut entries,
    );

    let handler = Arc::clone(player);
    register(
        unsafe { center.changePlaybackPositionCommand() }.into_super(),
        move |event| {
            let event = unsafe { event.as_ref() };
            let any: &AnyObject = event;
            let Some(event) = any.downcast_ref::<MPChangePlaybackPositionCommandEvent>() else {
                return MPRemoteCommandHandlerStatus::CommandFailed;
            };
            let secs = unsafe { event.positionTime() };
            let Ok(position) = Duration::try_from_secs_f64(secs) else {
                return MPRemoteCommandHandlerStatus::CommandFailed;
            };
            command_status(handler.set_position(position))
        },
        &mut entries,
    );

    let handler = Arc::clone(player);
    register(
        unsafe { center.changeRepeatModeCommand() }.into_super(),
        move |event| {
            let event = unsafe { event.as_ref() };
            let any: &AnyObject = event;
            let Some(event) = any.downcast_ref::<MPChangeRepeatModeCommandEvent>() else {
                return MPRemoteCommandHandlerStatus::CommandFailed;
            };
            let state = match unsafe { event.repeatType() } {
                MPRepeatType::One => LoopState::Track,
                MPRepeatType::All => LoopState::Playlist,
                _ => LoopState::Off,
            };
            handler.set_loop_state(state);
            MPRemoteCommandHandlerStatus::Success
        },
        &mut entries,
    );

    let handler = Arc::clone(player);
    register(
        unsafe { center.changeShuffleModeCommand() }.into_super(),
        move |event| {
            let event = unsafe { event.as_ref() };
            let any: &AnyObject = event;
            let Some(event) = any.downcast_ref::<MPChangeShuffleModeCommandEvent>() else {
                return MPRemoteCommandHandlerStatus::CommandFailed;
            };
            let state = if unsafe { event.shuffleType() } == MPShuffleType::Off {
                ShuffleState::Off
            } else {
                ShuffleState::On
            };
            command_status(handler.set_shuffle_state(state))
        },
        &mut entries,
    );

    Handlers { entries }
}

fn command_status(result: Result<(), crate::playback::Error>) -> MPRemoteCommandHandlerStatus {
    match result {
        Ok(()) => MPRemoteCommandHandlerStatus::Success,
        Err(e) => {
            trace!("The Now Playing command was rejected: {e}");
            MPRemoteCommandHandlerStatus::CommandFailed
        }
    }
}

impl From<PlaybackState> for MPNowPlayingPlaybackState {
    fn from(value: PlaybackState) -> Self {
        match value {
            PlaybackState::Playing => Self::Playing,
            PlaybackState::Paused => Self::Paused,
            PlaybackState::Stopped => Self::Stopped,
        }
    }
}

impl From<LoopState> for MPRepeatType {
    fn from(value: LoopState) -> Self {
        match value {
            LoopState::Off => Self::Off,
            LoopState::Track => Self::One,
            LoopState::Playlist => Self::All,
        }
    }
}

fn shuffle_type(enabled: bool) -> MPShuffleType {
    if enabled {
        MPShuffleType::Items
    } else {
        MPShuffleType::Off
    }
}

/// Serves Now Playing updates until every [`Command`] sender is dropped.
fn now_playing_loop(interface: NowPlayingInterface, receiver: mpsc::Receiver<Command>) {
    trace!("Starting the Now Playing server");

    let handlers = autoreleasepool(|_| {
        let center = unsafe { MPRemoteCommandCenter::sharedCommandCenter() };
        setup(&center, &interface.player)
    });
    let center = autoreleasepool(|_| unsafe { MPNowPlayingInfoCenter::defaultCenter() });

    let mut last: Option<Snapshot> = None;
    let mut artwork: Option<(PathBuf, Retained<MPMediaItemArtwork>)> = None;
    while let Ok(Command::Refresh) | Err(mpsc::RecvTimeoutError::Timeout) =
        receiver.recv_timeout(POSITION_TICK)
    {
        autoreleasepool(|_| {
            interface.refresh(&center, &mut last, &mut artwork);
        });
    }

    autoreleasepool(|_| unsafe {
        center.setNowPlayingInfo(None);
        center.setPlaybackState(MPNowPlayingPlaybackState::Stopped);
    });
    drop(handlers);

    trace!("Now Playing server stopping");
}
