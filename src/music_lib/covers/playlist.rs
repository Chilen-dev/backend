use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::{Cursor, Read},
    path::PathBuf,
    sync::{Arc, LazyLock, RwLock},
};

use image::{
    DynamicImage, ImageBuffer, ImageReader, Rgb,
    imageops::{FilterType, resize},
};
use log::{error, info, trace, warn};

use crate::music_lib::{
    Playlist, Track,
    covers::{
        CoverId, PERMANENT_ERRORS, PLAYLIST_COVER_CACHE_DIR, PLAYLIST_THUMBNAIL_CACHE_DIR,
        TRACK_COVER_LOOKUP_TABLE, Task, TaskKey, config, encode_cover_to_path, needs_resize,
        schedule_task, task_completed, task_failed_transient, task_yield, track_cover_cached,
        track_cover_path,
    },
};

/// Playlists key their covers by **name** - the playlist cover path is name-hash derived.
pub static PLAYLIST_COVER_AVAILABILITY: LazyLock<RwLock<HashSet<String>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

/// Playlists with fewer than 4 distinct member covers mirror a member's cached cover instead of
/// tiling - keyed by name, resolving to that member's content-addressed files. Entries persist
/// until purge.
pub static PLAYLIST_COVER_MIRROR: LazyLock<RwLock<HashMap<String, CoverId>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

// The resolution is embedded in the cover path so that frontends don't show old covers from cache.
// Most UI toolkits do cache images not loaded from memory.
pub fn playlist_cover_path(name: &str) -> Option<PathBuf> {
    let hash = xxhash_rust::xxh3::xxh3_64(name.as_bytes());

    let format = config::cover_format();
    let resolution = config::cover_resolution()
        .maximum_resolution()
        .map(|r| r.to_string())
        .unwrap_or("original".to_string());
    let extension = format.extension();
    let mut cover_path = PLAYLIST_COVER_CACHE_DIR.clone()?;
    cover_path.push(format!("{hash}-{resolution}.{extension}"));
    Some(cover_path)
}

pub fn playlist_thumbnail_path(name: &str) -> Option<PathBuf> {
    let hash = xxhash_rust::xxh3::xxh3_64(name.as_bytes());

    let format = config::cover_format();
    let resolution = config::cover_resolution()
        .maximum_resolution()
        .map(|r| r.to_string())
        .unwrap_or("original".to_string());
    let extension = format.extension();
    let mut thumbnail_path = PLAYLIST_THUMBNAIL_CACHE_DIR.clone()?;
    thumbnail_path.push(format!("{hash}-{resolution}.{extension}"));
    Some(thumbnail_path)
}

fn tile_2x2(tiles: [&ImageBuffer<Rgb<u8>, Vec<u8>>; 4]) -> ImageBuffer<Rgb<u8>, Vec<u8>> {
    let side = tiles[0].width();
    let mut canvas = ImageBuffer::new(side * 2, side * 2);

    for (index, tile) in tiles.iter().enumerate() {
        let x0 = (index as u32 % 2) * side;
        let y0 = (index as u32 / 2) * side;

        for (x, y, pixel) in tile.enumerate_pixels() {
            canvas.put_pixel(x0 + x, y0 + y, *pixel);
        }
    }

    canvas
}

pub fn run_playlist_cover_extraction_thread(playlist: Arc<Playlist>) {
    trace!("Caching cover image for playlist \"{}\"", playlist.name);
    let task_key = TaskKey::Playlist(playlist.name.clone().into_string());

    let cover_path = playlist_cover_path(&playlist.name);
    let thumbnail_path = playlist_thumbnail_path(&playlist.name);

    let (unique_covers, unextracted) = classify_playlist_tracks(&playlist.tracks);

    // The files from a previous tile are only "already present" if the playlist still warrants one:
    // a since-modified playlist must not re-validate its old cover state.
    if unique_covers.len() >= 4
        && let Some(path) = &cover_path
        && path.is_file()
        && let Some(path) = &thumbnail_path
        && path.is_file()
    {
        trace!(
            "The cover images for playlist \"{}\" are already present in the cache",
            playlist.name
        );
        PLAYLIST_COVER_AVAILABILITY
            .write()
            .unwrap()
            .insert(playlist.name.clone().into_string());
        task_completed(task_key);
        return;
    }

    // We need 4 distinct covers to tile. Otherwise:
    // - still-unextracted members are seeded (however few remain) and the task yields its slot
    //   silently; the next frontend refetch re-runs it with a fresh playlist snapshot;
    // - with every member processed (extracted or permanently failed) but fewer than 4 distinct
    //   covers, the playlist mirrors the deterministic lowest extracted cover;
    // - with nothing to serve at all the task yields as well - the playlist is mutable, so a
    //   refetch of its modified form converges later. Going permanent would pin today's member
    //   set until a purge.
    if unique_covers.len() < 4 {
        // A tile entry left over from a larger previous member set is stale now.
        PLAYLIST_COVER_AVAILABILITY
            .write()
            .unwrap()
            .remove(&*playlist.name);

        let remaining = 4usize - unique_covers.len();
        let candidates = select_distinct_candidates(&unextracted, remaining);

        if candidates.is_empty() {
            match unique_covers.iter().min() {
                Some(lowest_cover) => {
                    trace!(
                        "Playlist \"{}\" has < 4 distinct covers - mirroring cover {lowest_cover:?}",
                        playlist.name
                    );
                    PLAYLIST_COVER_AVAILABILITY
                        .write()
                        .unwrap()
                        .remove(&*playlist.name);
                    PLAYLIST_COVER_MIRROR
                        .write()
                        .unwrap()
                        .insert(playlist.name.clone().into_string(), *lowest_cover);
                    task_completed(task_key);
                }
                None => {
                    trace!(
                        "Playlist \"{}\" has no cover to serve yet - re-checking on new extractions",
                        playlist.name
                    );
                    task_yield(Task::Playlist(playlist.clone()));
                }
            }
            return;
        }

        for track in candidates {
            schedule_task(Task::Track(track.clone()));
        }
        task_yield(Task::Playlist(playlist.clone()));
        return;
    }

    let mut image_buffers = Vec::with_capacity(4);
    for cover_id in unique_covers {
        let path = match track_cover_path(cover_id) {
            Some(path) => path,
            None => continue,
        };

        let mut read_handle = match File::open(path) {
            Ok(handle) => handle,
            Err(e) => {
                warn!("Couldn't open the cached cover image for read: {e}");
                continue;
            }
        };

        let mut data = Vec::new();
        if let Err(e) = read_handle.read_to_end(&mut data) {
            warn!("Couldn't read the cached cover image: {e}");
            continue;
        }

        match ImageReader::new(Cursor::new(data)).with_guessed_format() {
            Ok(image) => match image.decode() {
                Ok(i) => image_buffers.push(i),
                Err(e) => {
                    warn!("Couldn't decode image data: {e}");
                    continue;
                }
            },
            Err(e) => {
                warn!("Couldn't guess the image format: {e}");
                continue;
            }
        };

        if image_buffers.len() == 4 {
            break;
        }
    }

    // Source covers vary in resolution and aspect ratio, so normalize every tile to the same square
    // before compositing.
    let tile_side = image_buffers
        .iter()
        .map(|image| image.width().max(image.height()))
        .max()
        .unwrap_or(1);

    let normalized: Vec<ImageBuffer<Rgb<u8>, Vec<u8>>> = image_buffers
        .iter()
        .map(|image| {
            let (width, height) = (image.width(), image.height());
            let square = if width >= height {
                image.crop_imm((width - height) / 2, 0, height, height)
            } else {
                image.crop_imm(0, (height - width) / 2, width, width)
            };
            square
                .resize_exact(tile_side, tile_side, FilterType::Lanczos3)
                .to_rgb8()
        })
        .collect();

    if normalized.len() != 4 {
        info!("Couldn't load 4 unique cover images, aborting");
        task_failed_transient(task_key.clone());
        return;
    }

    let tile = tile_2x2([
        &normalized[0],
        &normalized[1],
        &normalized[2],
        &normalized[3],
    ]);
    let tile = DynamicImage::from(tile);

    let (cover_resolution, thumbnail_resolution, image_filter, image_format) =
        *LazyLock::new(|| {
            (
                config::cover_resolution(),
                config::thumbnail_resolution(),
                config::cover_filter(),
                config::cover_format(),
            )
        });

    let cover = if let Some(res) = cover_resolution.maximum_resolution()
        && needs_resize(&tile, res)
    {
        resize(&tile, res, res, image_filter).into()
    } else {
        tile.clone()
    };

    let thumbnail: DynamicImage = resize(
        &tile,
        thumbnail_resolution.into(),
        thumbnail_resolution.into(),
        image_filter,
    )
    .into();

    let Some(cover_path) = &cover_path else {
        error!("The cover cache dir is unavailable, aborting the playlist cover");
        task_failed_transient(task_key.clone());
        return;
    };
    let Some(thumbnail_path) = &thumbnail_path else {
        error!("The thumbnail cache dir is unavailable, aborting the playlist cover");
        task_failed_transient(task_key.clone());
        return;
    };

    let cover_written = match encode_cover_to_path(&cover, cover_path, image_format) {
        Ok(()) => true,
        Err(e) => {
            warn!("Couldn't write the cover to {cover_path:?}: {e}");
            false
        }
    };

    let thumbnail_written = match encode_cover_to_path(&thumbnail, thumbnail_path, image_format) {
        Ok(()) => true,
        Err(e) => {
            warn!("Couldn't write the thumbnail to {thumbnail_path:?}: {e}");
            false
        }
    };

    if cover_written && thumbnail_written {
        PLAYLIST_COVER_AVAILABILITY
            .write()
            .unwrap()
            .insert(playlist.name.clone().into_string());
        task_completed(task_key);
    } else {
        task_failed_transient(task_key);
    }
}

/// Reads the availability and error tables once, splitting a playlist's tracks into the distinct
/// covers among the extracted ones and the tracks still worth seeding. Lookup entries whose files
/// are missing (e.g. left behind by a purge racing an in-flight extraction) count as unextracted,
/// so the runner re-seeds and re-extracts them instead of tiling phantom covers. Members with a
/// permanent error are skipped entirely: re-seeding them would only be dropped at arrival, and
/// counting them as pending would leave the playlist deferring forever.
fn classify_playlist_tracks<'a>(
    tracks: &'a [Arc<Track>],
) -> (HashSet<CoverId>, Vec<&'a Arc<Track>>) {
    let lookup_table = TRACK_COVER_LOOKUP_TABLE.read().unwrap();
    let permanent_errors = PERMANENT_ERRORS.read().unwrap();
    let mut unique_covers: HashSet<CoverId> = HashSet::new();
    let mut unextracted: Vec<&'a Arc<Track>> = Vec::new();
    for track in tracks {
        if permanent_errors.contains(&TaskKey::Track(track.track_id())) {
            continue;
        }
        match lookup_table.get(&track.track_id()) {
            Some(cover_id) if track_cover_cached(*cover_id) => {
                unique_covers.insert(*cover_id);
            }
            _ => unextracted.push(track),
        }
    }
    (unique_covers, unextracted)
}

/// Picks at most `count` tracks from the unextracted candidates most likely to yield distinct
/// covers: one per unseen album first (cover repeats are most likely within one album), then
/// unseen titles, then anything left in playlist order. Pure in-memory ranking - no tag I/O.
pub fn select_distinct_candidates<'a>(
    candidates: &[&'a Arc<Track>],
    count: usize,
) -> Vec<&'a Arc<Track>> {
    let mut selected: Vec<&'a Arc<Track>> = Vec::with_capacity(count);
    let mut picked_albums: HashSet<Option<Box<str>>> = HashSet::new();
    for track in candidates {
        if selected.len() == count {
            break;
        }
        if picked_albums.insert(track.album.clone()) {
            selected.push(track);
        }
    }
    let mut picked_titles: HashSet<Option<Box<str>>> = HashSet::new();
    for track in candidates {
        if selected.len() == count {
            break;
        }
        if is_unselected(&selected, track) && picked_titles.insert(track.title.clone()) {
            selected.push(track);
        }
    }
    for track in candidates {
        if selected.len() == count {
            break;
        }
        if is_unselected(&selected, track) {
            selected.push(track);
        }
    }
    selected
}

fn is_unselected(selected: &[&Arc<Track>], candidate: &Arc<Track>) -> bool {
    !selected
        .iter()
        .any(|picked| picked.track_id() == candidate.track_id())
}
