//! Runtime-editable cover config properties (the hot config cells).
//!
//! `init` seeds the cells once ([`seed`]); individual properties may be edited at runtime
//! afterwards — each setter validates and publishes atomically, and rejected values keep the
//! previous one. Unseeded properties resolve to the defaults of [`super::Config`]. Exposed
//! `pub(crate)` until the backend API surface (T2.1-era) grows the consumer-facing setters.
use std::num::NonZero;
use std::sync::RwLock;
use std::thread::available_parallelism;

use log::trace;
use serde::{Deserialize, Serialize};

pub use image::imageops::FilterType as CoverFilter;

static MAX_EXTRACTION_THREADS: RwLock<Option<NonZero<usize>>> = RwLock::new(None);
static COVER_FORMAT: RwLock<Option<ImageFormat>> = RwLock::new(None);
static COVER_FILTER: RwLock<Option<CoverFilter>> = RwLock::new(None);
static THUMBNAIL_RESOLUTION: RwLock<Option<u32>> = RwLock::new(None);
static COVER_RESOLUTION: RwLock<Option<CoverResolution>> = RwLock::new(None);

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ImageFormat {
    #[default]
    Png,
    /// Not recommended: image 0.25's built-in JPEG encoder is much slower than its PNG and WebP
    /// encoders.
    Jpeg,
    WebP,
}

impl From<ImageFormat> for image::ImageFormat {
    fn from(value: ImageFormat) -> Self {
        match value {
            ImageFormat::Png => Self::Png,
            ImageFormat::Jpeg => Self::Jpeg,
            ImageFormat::WebP => Self::WebP,
        }
    }
}

impl ImageFormat {
    pub(crate) fn extension(&self) -> &str {
        match self {
            Self::Png => "png",
            Self::Jpeg => "jpg",
            Self::WebP => "webp",
        }
    }
}

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CoverResolution {
    Low,
    #[default]
    Balanced,
    High,
    Lossless,
    Custom(u32),
}

impl CoverResolution {
    #[cfg(not(test))]
    pub(crate) fn maximum_resolution(self) -> Option<u32> {
        match self {
            CoverResolution::Low => Some(256),
            CoverResolution::Balanced => Some(512),
            CoverResolution::High => Some(1024),
            CoverResolution::Lossless => None,
            CoverResolution::Custom(pixels) => Some(pixels),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Config {
    pub format: ImageFormat,
    pub filter: CoverFilter,
    pub thumbnail_resolution: u32,
    pub resolution: CoverResolution,
    pub max_extraction_threads: NonZero<usize>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            format: ImageFormat::Png,
            filter: CoverFilter::Triangle,
            thumbnail_resolution: 40,
            resolution: CoverResolution::default(),
            max_extraction_threads: available_parallelism().unwrap_or(NonZero::new(1).unwrap()),
        }
    }
}

/// Validation failures for the setters that have one; callers map these onto the public
/// error surface when the config API becomes consumer-facing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ConfigValidationError {
    InvalidThumbnailResolution(u32),
    InvalidResolution(u32),
}

impl std::fmt::Display for ConfigValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidThumbnailResolution(px) => {
                write!(f, "The thumbnail resolution of {px}px must be at least 1px")
            }
            Self::InvalidResolution(px) => {
                write!(
                    f,
                    "The custom cover resolution of {px}px must be at least 1px"
                )
            }
        }
    }
}

/// Seeds every property from the config handed to `init`. Later edits override these.
pub(crate) fn seed(config: Config) {
    *COVER_FORMAT.write().unwrap() = Some(config.format);
    *COVER_FILTER.write().unwrap() = Some(config.filter);
    *THUMBNAIL_RESOLUTION.write().unwrap() = Some(config.thumbnail_resolution);
    *COVER_RESOLUTION.write().unwrap() = Some(config.resolution);
    trace!("Seeded the cover config properties");
}

/// The maximum number of cover extraction threads that can run concurrently, clamped to
/// what the host can supply. Unseeded, the host cap is used.
pub(crate) fn max_extraction_threads() -> NonZero<usize> {
    let cap = available_parallelism().unwrap_or(NonZero::new(1).unwrap());
    MAX_EXTRACTION_THREADS
        .read()
        .unwrap()
        .map(|value| value.min(cap))
        .unwrap_or(cap)
}

/// Sets the maximum number of cover extraction threads, clamped into `[1, host cap]`.
/// A `NonZero` input cannot be zero; anything above the host cap is clamped down.
pub(crate) fn set_max_extraction_threads(count: NonZero<usize>) {
    let one = NonZero::new(1).unwrap();
    let clamped = count.clamp(one, available_parallelism().unwrap_or(one));
    trace!("Setting the maximum number of cover extraction threads to {clamped}");
    *MAX_EXTRACTION_THREADS.write().unwrap() = Some(clamped);
}

pub(crate) fn cover_format() -> ImageFormat {
    COVER_FORMAT.read().unwrap().unwrap_or_default()
}

/// Publishes a new output format. Already-extracted files stay on disk untouched; only new
/// extractions use the format (extraction happens under the config of its own moment).
pub(crate) fn set_cover_format(format: ImageFormat) {
    trace!("Setting the output cover format to {format:?}");
    *COVER_FORMAT.write().unwrap() = Some(format);
}

pub(crate) fn cover_filter() -> CoverFilter {
    COVER_FILTER
        .read()
        .unwrap()
        .unwrap_or_else(|| Config::default().filter)
}

/// Publishes a new resize filter; only future extraction/resizes use it.
pub(crate) fn set_cover_filter(filter: CoverFilter) {
    trace!("Setting the cover filter to {filter:?}");
    *COVER_FILTER.write().unwrap() = Some(filter);
}

pub(crate) fn thumbnail_resolution() -> u32 {
    THUMBNAIL_RESOLUTION
        .read()
        .unwrap()
        .unwrap_or(Config::default().thumbnail_resolution)
}

pub(crate) fn set_thumbnail_resolution(resolution: u32) -> Result<(), ConfigValidationError> {
    validate_thumbnail_resolution(resolution)?;
    trace!("Setting the thumbnail resolution to {resolution}px");
    *THUMBNAIL_RESOLUTION.write().unwrap() = Some(resolution);
    Ok(())
}

pub(crate) fn cover_resolution() -> CoverResolution {
    COVER_RESOLUTION.read().unwrap().unwrap_or_default()
}

pub(crate) fn set_cover_resolution(
    resolution: CoverResolution,
) -> Result<(), ConfigValidationError> {
    validate_resolution(resolution)?;
    trace!("Setting the cover resolution to {resolution:?}");
    *COVER_RESOLUTION.write().unwrap() = Some(resolution);
    Ok(())
}

fn validate_thumbnail_resolution(px: u32) -> Result<(), ConfigValidationError> {
    if px == 0 {
        return Err(ConfigValidationError::InvalidThumbnailResolution(px));
    }
    Ok(())
}

fn validate_resolution(resolution: CoverResolution) -> Result<(), ConfigValidationError> {
    match resolution {
        CoverResolution::Custom(0) => Err(ConfigValidationError::InvalidResolution(0)),
        _ => Ok(()),
    }
}

/// Applies a whole cover config through the individual property cells. Infallible: values
/// outside their valid domain are clamped into it (a `0px` resolution becomes `1px`) instead
/// of rejected — a whole-config apply has no caller able to fix individual fields, and a
/// zero-sized image is nonsensical. Already-extracted files are untouched; only future
/// extractions use the new values. The cells publish one after another (a concurrent
/// multi-property reader may land mid-apply — consumers read properties per job).
pub(crate) fn apply_config(config: Config) {
    let thumbnail_resolution = config.thumbnail_resolution.max(1);
    let resolution = match config.resolution {
        CoverResolution::Custom(0) => CoverResolution::Custom(1),
        resolution => resolution,
    };

    trace!("Applying the cover configuration");
    *COVER_FORMAT.write().unwrap() = Some(config.format);
    *COVER_FILTER.write().unwrap() = Some(config.filter);
    *THUMBNAIL_RESOLUTION.write().unwrap() = Some(thumbnail_resolution);
    *COVER_RESOLUTION.write().unwrap() = Some(resolution);
    *MAX_EXTRACTION_THREADS.write().unwrap() = Some(config.max_extraction_threads);
}

/// Assembles the live properties back into a [`Config`] for snapshotting/persistence.
pub(crate) fn snapshot() -> Config {
    Config {
        format: cover_format(),
        filter: cover_filter(),
        thumbnail_resolution: thumbnail_resolution(),
        resolution: cover_resolution(),
        max_extraction_threads: max_extraction_threads(),
    }
}
