mod config;

use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
#[cfg(not(test))]
use std::io::Read;
use std::sync::{Arc, RwLock, mpsc};
#[cfg(not(test))]
use std::{fs::File, io::Cursor};
use std::{fs::create_dir_all, path::PathBuf, sync::LazyLock};

#[cfg(not(test))]
use image::{DynamicImage, ImageBuffer, ImageReader, Rgb, imageops::resize};
use lofty::picture::{Picture, PictureType};
#[cfg(not(test))]
use lofty::tag::Tag;
use log::error;
#[cfg(not(test))]
use log::warn;
use serde::{Deserialize, Serialize};

pub use config::*;

#[cfg(not(test))]
use crate::music_lib::indexer::{self, CacheMode};
use crate::music_lib::{
    CACHE_DIR, Playlist, Track, TrackId, find_playlist_by_name, find_track_by_id,
};

/// Accessor trait for library items that can display cover images.
pub trait CoverAccessor {
    /// Fetches the cover from the backend.
    ///
    /// If the cover isn't registered in the lookup table yet, a new thread is spawned to cache it
    /// for the given item. Once the thread exits, a [`Event::CoverCached`] is emitted, letting the
    /// frontend re-render.
    ///
    /// Consequtive fetches return the [`Cover`] instantly, without the caching step.
    fn fetch_cover(&self) -> Option<CoverHandle>;
}

/// The item for which the cover has to be extracted.
enum ExtractionTask {
    /// Track covers are also used for [albums](Album), [artists](Artist), and [genres](Genre).
    Track(Arc<Track>),
    /// Playlists can have different, tiled covers, so they're separate.
    Playlist(Arc<Playlist>),
}

impl ExtractionTask {
    fn key(&self) -> TaskKey {
        match self {
            ExtractionTask::Track(track) => TaskKey::Track(track.track_id()),
            ExtractionTask::Playlist(playlist) => TaskKey::Playlist(playlist.name.to_string()),
        }
    }
}

enum ExtractionEvent {
    /// Query a new task to perform.
    Task(ExtractionTask),
    /// An extraction thread has finished.
    Finished(TaskKey),
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum TaskKey {
    Track(TrackId),
    Playlist(String),
}

fn run_extraction_thread(task: ExtractionTask) {
    todo!()
}

/// This isn't like the [`PLAYLIST_COVER_AVAILABILITY`] value, where we just store playlist names
/// that have available covers, because tracks can have the same cover images. Those are saved based
/// on the **image hash**, not the [`TrackId`] to avoid duplication.
static TRACK_COVER_LOOKUP_SET: LazyLock<RwLock<HashMap<TrackId, CoverId>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Playlists key their covers by **name** - the playlist cover path is name-hash derived.
static PLAYLIST_COVER_AVAILABILITY: LazyLock<RwLock<HashSet<String>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

static TASK_QUEUE: LazyLock<mpsc::Sender<ExtractionEvent>> = LazyLock::new(|| {
    use std::thread;

    let (sender, receiver) = mpsc::channel::<ExtractionEvent>();

    let _ = thread::Builder::new()
        .name("cover_extractor".to_string())
        .spawn(move || {
            let mut tasks: VecDeque<ExtractionTask> = VecDeque::new();
            let mut active: HashSet<TaskKey> = HashSet::new();
            let mut running_task_count = 0;

            while let Ok(event) = receiver.recv() {
                match event {
                    ExtractionEvent::Task(task) => {
                        if active.insert(task.key()) {
                            tasks.push_back(task);
                        }
                    }
                    ExtractionEvent::Finished(key) => {
                        active.remove(&key);
                        running_task_count -= 1;
                    }
                }

                let max_tasks = config::max_extraction_threads();
                while running_task_count < max_tasks.get()
                    && let Some(task) = tasks.pop_front()
                {
                    run_extraction_thread(task);
                    running_task_count += 1;
                }
            }
        });

    sender
});

fn query_extraction(task: ExtractionTask) {
    let _ = TASK_QUEUE.send(ExtractionEvent::Task(task));
}

/// Clears all of the cached covers and resets the lookup tables in the background.
///
/// Once the cache has been cleared, a [`Event::CoverCacheCleared`] is sent.
pub fn purge_cache() {
    *TRACK_COVER_LOOKUP_SET.write().unwrap() = HashMap::new();
    *PLAYLIST_COVER_AVAILABILITY.write().unwrap() = HashSet::new();

    todo!()
}

/// The ID of a track cover.
///
/// Tracks may share cover IDs when they have the same cover image.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct CoverId(u64);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum FetchSource {
    Track(TrackId),
    Playlist(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CoverHandleValue {
    Track(CoverId),
    Playlist(String),
}

/// Handle to a cover image.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CoverHandle(CoverHandleValue);

impl CoverHandle {
    /// Returns the path to the high resolution cover image.
    ///
    /// Might return `None` if there has been an issue initializing the cover cache.
    pub fn cover(&self) -> Option<PathBuf> {
        match &self.0 {
            CoverHandleValue::Track(id) => track_cover_path(*id),
            CoverHandleValue::Playlist(name) => playlist_cover_path(name),
        }
    }

    /// Returns the path to the low resolution thumbnail image.
    ///
    /// Might return `None` if there has been an issue initializing the thumbnail cache.
    pub fn thumbnail(&self) -> Option<PathBuf> {
        match &self.0 {
            CoverHandleValue::Track(id) => track_thumbnail_path(*id),
            CoverHandleValue::Playlist(name) => playlist_thumbnail_path(name),
        }
    }
}

fn playlist_cover_path(name: &String) -> Option<PathBuf> {
    let mut hasher = DefaultHasher::new();
    name.hash(&mut hasher);
    let hash = hasher.finish();

    let format = config::cover_format();
    let extension = format.extension();
    let mut cover_path = PLAYLIST_COVER_CACHE_DIR.clone().ok()?;
    cover_path.push(format!("{hash}.{extension}"));
    Some(cover_path)
}

fn playlist_thumbnail_path(name: &String) -> Option<PathBuf> {
    let mut hasher = DefaultHasher::new();
    name.hash(&mut hasher);
    let hash = hasher.finish();

    let format = config::cover_format();
    let extension = format.extension();
    let mut thumbnail_path = PLAYLIST_THUMBNAIL_CACHE_DIR.clone().ok()?;
    thumbnail_path.push(format!("{hash}.{extension}"));
    Some(thumbnail_path)
}

fn track_cover_path(id: CoverId) -> Option<PathBuf> {
    let cover_cache = TRACK_COVER_CACHE_DIR.clone().ok()?;
    let format = config::cover_format();
    let extension = format.extension();
    let mut cover_path = cover_cache.clone();
    cover_path.push(format!("{}.{extension}", id.0));
    Some(cover_path)
}

fn track_thumbnail_path(id: CoverId) -> Option<PathBuf> {
    let thumbnail_cache = TRACK_THUMBNAIL_CACHE_DIR.clone().ok()?;
    let format = config::cover_format();
    let extension = format.extension();
    let mut thumbnail_path = thumbnail_cache.clone();
    thumbnail_path.push(format!("{}.{extension}", id.0));
    Some(thumbnail_path)
}

fn fetch_cover(source: FetchSource) -> Option<CoverHandle> {
    match source {
        FetchSource::Track(id) => {
            if let Some(cover_id) = TRACK_COVER_LOOKUP_SET.read().unwrap().get(&id) {
                Some(CoverHandle(CoverHandleValue::Track(*cover_id)))
            } else {
                let track = match find_track_by_id(id) {
                    Ok(result) => {
                        if let Some(track) = result {
                            track
                        } else {
                            error!(
                                "The requested track with ID {id:?} is not registered in the music library"
                            );
                            return None;
                        }
                    }
                    Err(e) => {
                        error!("Could not get the requested track with ID {id:?}: {e}");
                        return None;
                    }
                };

                query_extraction(ExtractionTask::Track(track));

                None
            }
        }
        FetchSource::Playlist(name) => {
            if PLAYLIST_COVER_AVAILABILITY.read().unwrap().contains(&name) {
                Some(CoverHandle(CoverHandleValue::Playlist(name)))
            } else {
                let playlist = match find_playlist_by_name(&name) {
                    Ok(result) => {
                        if let Some(playlist) = result {
                            playlist
                        } else {
                            error!(
                                "The requested playlist \"{name}\" is not registered in the music library"
                            );
                            return None;
                        }
                    }
                    Err(e) => {
                        error!("Could not get the requested playlist \"{name}\": {e}");
                        return None;
                    }
                };

                query_extraction(ExtractionTask::Playlist(playlist));

                None
            }
        }
    }
}

#[cfg_attr(test, derive(Default))]
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Cover {
    hash: u64,
    cover_available: bool,
    thumbnail_available: bool,
    is_playlist: bool,
}

impl Cover {
    pub(crate) fn none() -> Self {
        Self {
            hash: 0,
            cover_available: false,
            thumbnail_available: false,
            is_playlist: false,
        }
    }

    /// Returns the path to the high resolution cover image of the element.
    ///
    /// This method might fail if the cache directory is not accessible, the image file is not
    /// available.
    ///
    /// # Panics
    /// Panics if the backend config isn't initialized.
    pub fn cover(&self) -> Result<PathBuf, CoverError> {
        let mut path = match self.is_playlist {
            true => PLAYLIST_COVER_CACHE_DIR.clone()?,
            false => TRACK_COVER_CACHE_DIR.clone()?,
        };
        let guard = crate::CONFIG.read().unwrap();
        let extension = guard
            .as_ref()
            .unwrap()
            .library
            .indexer
            .covers
            .format
            .extension();

        match self.cover_available {
            true => {
                path.push(format!("{}.{extension}", self.hash));
                Ok(path)
            }
            false => Err(CoverError::ImageUnavailable),
        }
    }

    /// Returns the path to the low resolution thumbnail image of the element.
    ///
    /// This method might fail if the cache directory is not accessible, the image file is not
    /// available.
    ///
    /// # Panics
    /// Panics if the backend config isn't initialized.
    pub fn thumbnail(&self) -> Result<PathBuf, CoverError> {
        let mut path = match self.is_playlist {
            true => PLAYLIST_THUMBNAIL_CACHE_DIR.clone()?,
            false => TRACK_THUMBNAIL_CACHE_DIR.clone()?,
        };
        let guard = crate::CONFIG.read().unwrap();
        let extension = guard
            .as_ref()
            .unwrap()
            .library
            .indexer
            .covers
            .format
            .extension();

        match self.thumbnail_available {
            true => {
                path.push(format!("{}.{extension}", self.hash));
                Ok(path)
            }
            false => Err(CoverError::ImageUnavailable),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CoverError {
    NoPictures,
    NoSuitablePictures,
    CoverWriteError { path: PathBuf, error: String },
    CacheDirError { path: PathBuf, error: String },
    UnknownFileFormat,
    DecodingError,
    Playlist,
    ImageUnavailable,
}

impl std::fmt::Display for CoverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoPictures => write!(f, "Could not find any pictures in the tag"),
            Self::NoSuitablePictures => write!(
                f,
                "The tag contains pictures, but none of them can be used as cover art replacement"
            ),
            Self::CoverWriteError { path, error } => write!(
                f,
                "Could not write the cover image to cache at {path:?}: {error}"
            ),
            Self::CacheDirError { path, error } => {
                write!(
                    f,
                    "Could not create the cache directory at {path:?}: {error}"
                )
            }
            Self::UnknownFileFormat => write!(f, "Could not guess the image format"),
            Self::DecodingError => write!(f, "Could not decode the image data"),
            Self::Playlist => write!(f, "Could not create a playlist cover image"),
            Self::ImageUnavailable => write!(
                f,
                "The cover image does not exist in the cache or is unavailable"
            ),
        }
    }
}

const FRONT_COVER_PRIORITY: [PictureType; 21] = [
    PictureType::CoverFront,
    PictureType::CoverBack,
    PictureType::Illustration,
    PictureType::Leaflet,
    PictureType::Media,
    PictureType::BandLogo,
    PictureType::Other,
    PictureType::Band,
    PictureType::ScreenCapture,
    PictureType::DuringPerformance,
    PictureType::DuringRecording,
    PictureType::RecordingLocation,
    PictureType::BrightFish,
    PictureType::LeadArtist,
    PictureType::Artist,
    PictureType::Composer,
    PictureType::Lyricist,
    PictureType::Conductor,
    PictureType::PublisherLogo,
    PictureType::Icon,
    PictureType::OtherIcon,
];

/// Resolves and creates a cover cache dir below the configured cache dir.
fn cache_dir(segments: &[&str]) -> Result<PathBuf, CoverError> {
    let Some(mut cache) = CACHE_DIR.read().unwrap().clone() else {
        return Err(CoverError::CacheDirError {
            path: PathBuf::new(),
            error: "The cache directory is not configured".to_string(),
        });
    };
    for segment in segments {
        cache.push(segment);
    }
    if !cache.is_dir()
        && let Err(e) = create_dir_all(&cache)
    {
        error!("Could not create directory at {cache:?}!");
        return Err(CoverError::CoverWriteError {
            path: cache,
            error: e.to_string(),
        });
    }
    Ok(cache)
}

pub(crate) static TRACK_COVER_CACHE_DIR: LazyLock<Result<PathBuf, CoverError>> =
    LazyLock::new(|| cache_dir(&["covers", "tracks", "hires"]));

pub(crate) static TRACK_THUMBNAIL_CACHE_DIR: LazyLock<Result<PathBuf, CoverError>> =
    LazyLock::new(|| cache_dir(&["covers", "tracks", "thumbnails"]));

pub(crate) static PLAYLIST_COVER_CACHE_DIR: LazyLock<Result<PathBuf, CoverError>> =
    LazyLock::new(|| cache_dir(&["covers", "playlists", "hires"]));

pub(crate) static PLAYLIST_THUMBNAIL_CACHE_DIR: LazyLock<Result<PathBuf, CoverError>> =
    LazyLock::new(|| cache_dir(&["covers", "playlists", "thumbnails"]));

fn pick_front_cover_or_replacement(pictures: &[Picture]) -> Result<&Picture, CoverError> {
    if pictures.is_empty() {
        return Err(CoverError::NoPictures);
    }

    for pic_type in FRONT_COVER_PRIORITY {
        for pic in pictures {
            if pic.pic_type() == pic_type {
                return Ok(pic);
            }
        }
    }

    Err(CoverError::NoSuitablePictures)
}

#[cfg(not(test))]
fn needs_resize<I: image::GenericImageView>(image: &I, max_resolution: u32) -> bool {
    image.width() > max_resolution || image.height() > max_resolution
}

#[cfg(not(test))]
fn encode_cover<W: std::io::Write + std::io::Seek>(
    image: &DynamicImage,
    w: &mut W,
    format: ImageFormat,
) -> Result<(), image::ImageError> {
    match format {
        // `write_to` refuses color types carrying alpha (Rgba8) for Jpeg; flatten to RGB8
        ImageFormat::Jpeg => image.to_rgb8().write_to(w, image::ImageFormat::Jpeg),
        _ => image.write_to(w, format.into()),
    }
}

#[cfg(not(test))]
pub(crate) fn get_track_cover(
    tag: &Tag,
    config: indexer::Config,
    cache_mode: CacheMode,
    covers_lookup_set: &RwLock<HashSet<PathBuf>>,
) -> Result<Cover, CoverError> {
    let cover_cache = TRACK_COVER_CACHE_DIR.clone()?;
    let thumbnail_cache = TRACK_THUMBNAIL_CACHE_DIR.clone()?;

    let image_buf = pick_front_cover_or_replacement(tag.pictures())?.data();
    let mut hasher = DefaultHasher::new();
    image_buf.hash(&mut hasher);
    let hash = hasher.finish();

    let extension = config.covers.format.extension();
    let mut cover_path = cover_cache.clone();
    cover_path.push(format!("{hash}.{extension}"));
    let mut thumbnail_path = thumbnail_cache.clone();
    thumbnail_path.push(format!("{hash}.{extension}"));

    let image =
        LazyLock::new(
            || match ImageReader::new(Cursor::new(image_buf)).with_guessed_format() {
                Ok(image) => match image.decode() {
                    Ok(i) => Ok(i),
                    Err(e) => {
                        warn!("Couldn't decode image data: {e}");
                        Err(CoverError::DecodingError)
                    }
                },
                Err(e) => {
                    warn!("{e}");
                    Err(CoverError::UnknownFileFormat)
                }
            },
        );

    let cover_available = if cache_mode == CacheMode::UseCache
        && covers_lookup_set.read().unwrap().contains(&cover_path)
    {
        true
    } else if cache_mode == CacheMode::UseCache && cover_path.is_file() {
        covers_lookup_set
            .write()
            .unwrap()
            .insert(cover_path.clone());
        true
    } else {
        let image = match image.as_ref() {
            Ok(image) => image,
            Err(e) => {
                return Err(e.clone());
            }
        };

        let cover: DynamicImage = match config.covers.resolution.maximum_resolution() {
            Some(res) => {
                if needs_resize(image, res) {
                    resize(image, res, res, config.covers.filter).into()
                } else {
                    image.clone()
                }
            }
            None => image.clone(),
        };

        match File::create(&cover_path) {
            Ok(mut file) => match encode_cover(&cover, &mut file, config.covers.format) {
                Ok(_) => {
                    covers_lookup_set
                        .write()
                        .unwrap()
                        .insert(cover_path.clone());
                    true
                }
                Err(e) => {
                    warn!("Couldn't write thumbnail to {cover_path:?}: {e}");
                    // Leave no truncated file behind: it poisons the cache and the
                    // playlist tiler reads these files back.
                    let _ = std::fs::remove_file(&cover_path);
                    false
                }
            },
            Err(e) => {
                warn!("Couldn't write thumbnail to {cover_path:?}: {e}");
                false
            }
        }
    };

    let thumbnail_available = if cache_mode == CacheMode::UseCache
        && covers_lookup_set.read().unwrap().contains(&thumbnail_path)
    {
        true
    } else if cache_mode == CacheMode::UseCache && thumbnail_path.is_file() {
        covers_lookup_set
            .write()
            .unwrap()
            .insert(thumbnail_path.clone());
        true
    } else {
        let image = match &*image {
            Ok(image) => image,
            Err(e) => {
                return Err(e.clone());
            }
        };

        let thumbnail: DynamicImage = resize(
            image,
            config.covers.thumbnail_resolution,
            config.covers.thumbnail_resolution,
            config.covers.filter,
        )
        .into();

        match File::create(&thumbnail_path) {
            Ok(mut file) => match encode_cover(&thumbnail, &mut file, config.covers.format) {
                Ok(_) => {
                    covers_lookup_set
                        .write()
                        .unwrap()
                        .insert(thumbnail_path.clone());
                    true
                }
                Err(e) => {
                    warn!("Couldn't write thumbnail to {thumbnail_path:?}: {e}");
                    let _ = std::fs::remove_file(&thumbnail_path);
                    false
                }
            },
            Err(e) => {
                warn!("Couldn't write thumbnail to {thumbnail_path:?}: {e}");
                false
            }
        }
    };

    Ok(Cover {
        hash,
        cover_available,
        thumbnail_available,
        is_playlist: false,
    })
}

#[cfg(not(test))]
fn get_unique_covers(tracks: &[Arc<Track>]) -> Vec<&Cover> {
    let mut covers: HashSet<&Cover> = HashSet::new();
    for track in tracks {
        covers.insert(&track.cover);
    }
    covers.into_iter().collect()
}

#[cfg(not(test))]
fn tile_2x2(images: [&ImageBuffer<Rgb<u8>, Vec<u8>>; 4]) -> ImageBuffer<Rgb<u8>, Vec<u8>> {
    let w = images.iter().map(|img| img.width()).max().unwrap();
    let h = images.iter().map(|img| img.height()).max().unwrap();

    let mut canvas = ImageBuffer::new(w * 2, h * 2);

    for (i, img) in images.iter().enumerate() {
        let x0 = if i % 2 == 0 { 0 } else { w };
        let y0 = if i / 2 == 0 { 0 } else { h };

        for y in 0..img.height() {
            for x in 0..img.width() {
                canvas.put_pixel(x0 + x, y0 + y, *img.get_pixel(x, y));
            }
        }
    }

    canvas
}

#[cfg(not(test))]
pub(crate) fn get_playlist_cover(
    name: &str,
    config: indexer::Config,
    cache_mode: CacheMode,
    tracks: &[Arc<Track>],
) -> Result<Cover, CoverError> {
    if tracks.is_empty() {
        Ok(Cover::none()) // No covers for empty playlists
    } else if tracks.len() >= 4 {
        let unique_covers = get_unique_covers(tracks);
        if unique_covers.len() >= 4 {
            // And then for playlists with tracks with 4 or more unique covers, a custom cover is used

            let mut hasher = DefaultHasher::new();
            name.hash(&mut hasher);
            let hash = hasher.finish();

            let extension = config.covers.format.extension();
            let mut cover_path = PLAYLIST_COVER_CACHE_DIR.clone()?;
            cover_path.push(format!("{hash}.{extension}"));
            let mut thumbnail_path = PLAYLIST_THUMBNAIL_CACHE_DIR.clone()?;
            thumbnail_path.push(format!("{hash}.{extension}"));

            let image = LazyLock::new(|| {
                let mut image_buffers = Vec::new();
                for cover in &unique_covers {
                    let image_buf = match cover.cover() {
                        Ok(path) => match File::open(&path) {
                            Ok(mut handle) => {
                                let mut buf = Vec::new();
                                if let Err(e) = handle.read_to_end(&mut buf) {
                                    warn!("Couldn't read from file {path:?}: {e}")
                                }
                                buf
                            }
                            Err(e) => {
                                warn!("Couldn't open cover {path:?}: {e}");
                                continue;
                            }
                        },
                        Err(_) => continue,
                    };

                    match ImageReader::new(Cursor::new(image_buf)).with_guessed_format() {
                        Ok(image) => match image.decode() {
                            Ok(i) => image_buffers.push(i),
                            Err(e) => {
                                warn!("Couldn't decode image data: {e}");
                                continue;
                            }
                        },
                        Err(e) => {
                            warn!("{e}");
                            continue;
                        }
                    }

                    if image_buffers.len() == 4 {
                        break;
                    }
                }

                let buffers = if let (Some(a), Some(b), Some(c), Some(d)) = (
                    image_buffers.first(),
                    image_buffers.get(1),
                    image_buffers.get(2),
                    image_buffers.get(3),
                ) {
                    Some([&a.to_rgb8(), &b.to_rgb8(), &c.to_rgb8(), &d.to_rgb8()])
                } else {
                    None
                };

                buffers.map(tile_2x2)
            });

            let cover_available = if cache_mode == CacheMode::UseCache && cover_path.is_file() {
                true
            } else {
                let image = match image.as_ref() {
                    Some(image) => image,
                    None => {
                        return Err(CoverError::Playlist);
                    }
                };

                let cover = match config.covers.resolution.maximum_resolution() {
                    Some(res) => {
                        if needs_resize(image, res) {
                            resize(image, res, res, config.covers.filter)
                        } else {
                            image.clone()
                        }
                    }
                    None => image.clone(),
                };

                match File::create(&cover_path) {
                    Ok(mut file) => match cover.write_to(&mut file, config.covers.format.into()) {
                        Ok(_) => true,
                        Err(e) => {
                            warn!("Couldn't write thumbnail to {cover_path:?}: {e}");
                            false
                        }
                    },
                    Err(e) => {
                        warn!("Couldn't write thumbnail to {cover_path:?}: {e}");
                        false
                    }
                }
            };

            let thumbnail_available =
                if cache_mode == CacheMode::UseCache && thumbnail_path.is_file() {
                    true
                } else {
                    let image = match image.as_ref() {
                        Some(image) => image,
                        None => {
                            return Err(CoverError::Playlist);
                        }
                    };

                    let thumbnail = resize(
                        image,
                        config.covers.thumbnail_resolution,
                        config.covers.thumbnail_resolution,
                        config.covers.filter,
                    );

                    match File::create(&thumbnail_path) {
                        Ok(mut file) => {
                            match thumbnail.write_to(&mut file, config.covers.format.into()) {
                                Ok(_) => true,
                                Err(e) => {
                                    warn!("Couldn't write thumbnail to {thumbnail_path:?}: {e}");
                                    false
                                }
                            }
                        }
                        Err(e) => {
                            warn!("Couldn't write thumbnail to {thumbnail_path:?}: {e}");
                            false
                        }
                    }
                };

            Ok(Cover {
                hash,
                cover_available,
                thumbnail_available,
                is_playlist: true,
            })
        } else {
            Ok(tracks[0].cover.clone())
        }
    } else {
        Ok(tracks[0].cover.clone())
    }
}
