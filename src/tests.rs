use std::{
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard, OnceLock},
};

#[cfg(feature = "mpris")]
use std::time::Duration;

use crate::{
    config::ResolvedPaths,
    event_pipeline::EventPipeline,
    music_lib::{self, Config as MusicLibConfig, ConfigCells, Library, Track, sorting::Sorter},
    playback::{Config as PlaybackConfig, Player},
};

#[cfg(feature = "mpris")]
use crate::playback::mpris::MprisConnection;

static TEST_LIBRARY: OnceLock<Arc<Library>> = OnceLock::new();
static TEST_PLAYER: OnceLock<Arc<Player>> = OnceLock::new();
/// Serializes the tests that share the one `Player`: each resets it, mutates it, and asserts
/// on it, so overlapping runs would stomp each other's state. Poison is ignored so one failing
/// test doesn't cascade into every later one.
static TEST_GUARD: Mutex<()> = Mutex::new(());

fn assets_dir() -> PathBuf {
    // `env!` bakes the path in at compile time, so the test binary still finds the assets
    // when launched outside cargo (e.g. directly under gdb).
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("assets/audio")
        .canonicalize()
        .expect("the audio assets directory should exist")
}

/// Per-process scratch directories, so a state file left behind by a previous run cannot
/// leak into this one.
fn test_paths() -> ResolvedPaths {
    let base = std::env::temp_dir().join(format!("chilen_test_{}", std::process::id()));
    ResolvedPaths::try_new(base.join("cache"), base.join("data"))
        .expect("Couldn't create the test directories")
}

/// The shared test library: loaded synchronously from the audio assets and installed
/// directly, so tests never race the indexer worker.
pub(crate) fn test_library() -> &'static Arc<Library> {
    TEST_LIBRARY.get_or_init(|| {
        let config = MusicLibConfig {
            music_dir: assets_dir(),
            ..Default::default()
        };

        let paths = test_paths();
        let library = Library::try_new(
            config.clone(),
            paths.clone(),
            EventPipeline::mock(),
            Sorter::none(),
            crate::persistence::Persistence::try_new().expect("Couldn't create the test saver"),
        )
        .expect("Couldn't create the test library");

        let cells = Arc::new(ConfigCells::try_new(config).expect("Couldn't create the config"));
        let loaded = music_lib::load(
            cells,
            paths.data_dir.clone(),
            EventPipeline::mock(),
            Sorter::none(),
        )
        .expect("Couldn't load the audio assets");
        library.install_for_tests(loaded);

        Arc::new(library)
    })
}

/// The tracks of the shared test library.
pub(crate) fn test_tracks() -> Vec<Arc<Track>> {
    test_library()
        .library_ref()
        .expect("The test library is not loaded")
        .tracks
        .clone()
}

/// The shared test player, constructed once: muted sink, fresh state, empty queue.
pub(crate) fn test_player() -> &'static Arc<Player> {
    TEST_PLAYER.get_or_init(|| {
        let paths = test_paths();
        let library = test_library().clone();

        #[cfg(feature = "mpris")]
        let covers = crate::music_lib::covers::CoverCache::try_new(
            crate::music_lib::covers::Config::default(),
            paths.cache_dir.clone(),
            library.clone(),
            EventPipeline::mock(),
        )
        .expect("Couldn't create the test cover cache");

        #[cfg(feature = "mpris")]
        let playback_config = PlaybackConfig {
            rewind_threshold: None,
            mpris: crate::playback::mpris::Config {
                identity: "Chilen (test)".to_string(),
                identifier: "chilen_test".to_string(),
                can_quit: true,
                can_raise: true,
                can_set_fullscreen: true,
                restart_cooldown: Duration::from_secs(5),
            },
        };
        #[cfg(not(feature = "mpris"))]
        let playback_config = PlaybackConfig {
            rewind_threshold: None,
        };

        #[cfg(feature = "mpris")]
        let connection = MprisConnection::default();

        #[cfg(feature = "mpris")]
        let player = Player::try_new(
            playback_config,
            library,
            Arc::new(covers),
            EventPipeline::mock(),
            paths,
            crate::persistence::Persistence::try_new().expect("Couldn't create the test saver"),
            &connection,
        )
        .expect("Couldn't create the test player");
        #[cfg(not(feature = "mpris"))]
        let player = Player::try_new(
            playback_config,
            library,
            EventPipeline::mock(),
            paths,
            crate::persistence::Persistence::try_new().expect("Couldn't create the test saver"),
        )
        .expect("Couldn't create the test player");

        Arc::new(player)
    })
}

/// Reset the shared player to a fresh, muted state with a stopped sink, and hold the
/// shared-player lock until the returned guard drops - bind it (`let _guard = …`) so the
/// test's whole critical section is serialized against the other sink tests.
pub(crate) fn setup_test_env() -> MutexGuard<'static, ()> {
    let guard = TEST_GUARD
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let player = test_player();
    // No background loop in tests: it would race fixtures and wedge behind shared locks.
    player.stop_loop();
    player.reset_for_tests();
    guard
}
