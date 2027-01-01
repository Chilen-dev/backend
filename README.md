# Chilen Backend

Highly configurable local music player backend with advanced library organization, playlists, favorites and desktop integration.

The [Chilen](https://github.com/Chilen-dev/chilen) desktop player already uses this backend; treat that project as the reference implementation when integrating it.

## Features

- **Library**: background indexing, albums, artists, genres, playlists, favorites, and locale-aware sorting.
- **Playback**: shuffle, loop modes, seeking, resume across restarts, and a queue that records where every entry came from.
- **Covers**: covers and thumbnails extracted lazily, cached on disk, and pruned by retention.
- **Statistics**: per-day listening history, purgeable on demand.
- **Events**: a single callback for library, player, progress, and cover changes, plus optional MPRIS (Linux), SMTC (Windows) and Now Playing (macOS) desktop integration.
- **Codecs**: MP3, FLAC, Vorbis, AAC, WAV, and Opus out of the box; `codecs-full` adds all codecs [`rodio`](https://github.com/rustaudio/rodio) supports.

Add it to your `Cargo.toml`:

```toml
[dependencies]
chilen_backend = { git = "https://github.com/Chilen-dev/backend" }
```

## OS Support

| System | Compiles | Media Server Support | Supported |
| --- | --- | --- | --- |
| Linux (glibc) | Yes, built and tested in CI | Yes (MPRIS) | Yes |
| Other Linux (musl, uClibc, ...) | Yes | Yes (MPRIS) | No |
| Windows | Yes, built and tested in CI | Yes (SMTC) | Yes |
| macOS | Yes, built and tested in CI | Yes (Now Playing) | Yes |
| Android | Unconfirmed | No | No |
| iOS | Unconfirmed | No | No |

- **Compiles**: whether a build on the system has been confirmed. Linux on glibc, Windows and macOS run in CI, the other rows have not been build-verified.
- **Media Server Support**: whether the system's media server protocol is implemented (eg. MPRIS on Linux, SMTC on Windows, Now Playing on macOS).
- **Supported**: whether the system is officially supported and maintained.

The backend has an unusual memory profile that allocators often don't like. Startup indexing causes a burst of allocations, and the optional cover extraction causes further bursts. On Linux, only allocators providing the glibc-compatible API are currently supported because of this. Others should work, but the backend may use more memory than usual. On Windows and macOS, the backend embeds mimalloc instead.

## Examples

Each snippet compiles as a doctest but does not run, since starting or stopping the backend has real side effects. Start by building a `Config` (its shape follows the feature set, so the reference implementation holds a complete literal), then run the backend and react to its events:

### Start the backend

```rust,no_run
use chilen_backend::{Backend, Event};

# fn main() -> Result<(), Box<dyn std::error::Error>> {
#     // Built from your application's settings; see the reference implementation.
#     let config: chilen_backend::Config = todo!();
let backend = Backend::run(config, |event| match event {
    Event::PlayerStateChanged => println!("the player state changed"),
    Event::LibraryChanged => println!("the library is ready or was modified"),
    Event::LoadProgressChanged(progress) => println!("library load: {progress:?}"),
    _ => {}
})?;
#     Ok(())
# }
```

### Play music

```rust,no_run
use chilen_backend::playback::{Queue, ShuffleState};

# fn main() -> Result<(), Box<dyn std::error::Error>> {
#     let backend: chilen_backend::Backend = todo!();
// Play the whole library, shuffled. With no index the queue starts at the
// first track, or a random one while shuffle is on.
let tracks = backend.library.tracks()?;
backend.player.set_shuffle_state(ShuffleState::On)?;
backend.player.play_new_queue(Queue::Library(tracks), None)?;

// Play the first playlist, starting at its fourth track, keeping the
// current shuffle state. Library items convert into a queue directly.
if let Some(playlist) = backend.library.playlists()?.first() {
    backend.player.play_new_queue(playlist.clone(), Some(3))?;
}
#     Ok(())
# }
```

### Control and read playback

```rust,no_run
# fn main() -> Result<(), Box<dyn std::error::Error>> {
#     let backend: chilen_backend::Backend = todo!();
backend.player.toggle_playing()?; // play or pause
backend.player.skip_next()?; // next track

// The queue in view order, and where the current track sits in it.
let queue = backend.player.track_ids();
let position = backend.player.queue_position(); // Option<usize>

if let Some(track) = backend.player.current_track() {
    println!("now playing: {}", track.title.as_deref().unwrap_or("unknown"));
}
#     Ok(())
# }
```

### Shut down

```rust,no_run
# fn main() -> Result<(), Box<dyn std::error::Error>> {
#     let backend: chilen_backend::Backend = todo!();
// Flushes all state to disk; call before exiting.
backend.shutdown()?;
#     Ok(())
# }
```
