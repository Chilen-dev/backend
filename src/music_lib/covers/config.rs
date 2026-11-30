//! Runtime-editable cover config properties (the hot config cells).
//!
//! `init` seeds the cells once ([`seed`]); individual properties may be edited at runtime
//! afterwards - each setter validates and publishes atomically, and rejected values keep the
//! previous one. Unseeded properties resolve to the defaults of [`super::Config`]. Exposed
//! `pub(crate)` until the backend API surface grows the consumer-facing setters.
use std::num::NonZero;
use std::sync::RwLock;
use std::thread::available_parallelism;

use log::trace;
use serde::{Deserialize, Serialize};

pub use image::imageops::FilterType as CoverFilter;

static MAX_EXTRACTION_THREADS: RwLock<Option<NonZero<usize>>> = RwLock::new(None);
static COVER_FORMAT: RwLock<Option<ImageFormat>> = RwLock::new(None);
static COVER_FILTER: RwLock<Option<CoverFilter>> = RwLock::new(None);
static THUMBNAIL_RESOLUTION: RwLock<Option<NonZero<u32>>> = RwLock::new(None);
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
    Custom(NonZero<u32>),
}

impl CoverResolution {
    pub(crate) fn maximum_resolution(self) -> Option<u32> {
        match self {
            CoverResolution::Low => Some(256),
            CoverResolution::Balanced => Some(512),
            CoverResolution::High => Some(1024),
            CoverResolution::Lossless => None,
            CoverResolution::Custom(pixels) => Some(pixels.into()),
        }
    }
}

/// Initial config set for the cover module.
///
/// This is only passed to the backend at startup, subsequent edits to the runtime configuration
/// must be done with one of the setter methods.
///
/// Note that if you set a property of the cover configuration with a setter method, the changes
/// won't actually be applied until the [cache is purged](super::request_cache_purge).
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Config {
    pub format: ImageFormat,
    pub filter: CoverFilter,
    pub thumbnail_resolution: NonZero<u32>,
    pub cover_resolution: CoverResolution,
    pub max_extraction_threads: NonZero<usize>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            format: ImageFormat::Png,
            filter: CoverFilter::Triangle,
            thumbnail_resolution: NonZero::new(40).unwrap(),
            cover_resolution: CoverResolution::default(),
            max_extraction_threads: available_parallelism().unwrap_or(NonZero::new(1).unwrap()),
        }
    }
}

pub struct ConfigCells {
    format: RwLock<ImageFormat>,
    filter: RwLock<CoverFilter>,
    thumbnail_resolution: RwLock<NonZero<u32>>,
    cover_resolution: RwLock<CoverResolution>,
    max_extraction_threads: RwLock<NonZero<usize>>,
}

impl From<Config> for ConfigCells {
    fn from(value: Config) -> Self {
        Self {
            format: value.format.into(),
            filter: value.filter.into(),
            thumbnail_resolution: value.thumbnail_resolution.into(),
            cover_resolution: value.cover_resolution.into(),
            max_extraction_threads: value
                .max_extraction_threads
                .min(available_parallelism().unwrap_or(NonZero::new(1).unwrap()))
                .into(),
        }
    }
}

impl ConfigCells {
    pub fn format(&self) -> ImageFormat {
        *self.format.read().unwrap()
    }

    pub fn set_format(&self, format: ImageFormat) {
        *self.format.write().unwrap() = format;
    }

    pub fn filter(&self) -> CoverFilter {
        *self.filter.read().unwrap()
    }

    pub fn set_filter(&self, filter: CoverFilter) {
        *self.filter.write().unwrap() = filter;
    }

    pub fn thumbnail_resolution(&self) -> NonZero<u32> {
        *self.thumbnail_resolution.read().unwrap()
    }

    pub fn set_thumbnail_resolution(&self, resolution: NonZero<u32>) {
        *self.thumbnail_resolution.write().unwrap() = resolution;
    }

    pub fn cover_resolution(&self) -> CoverResolution {
        *self.cover_resolution.read().unwrap()
    }

    pub fn set_cover_resolution(&self, resolution: CoverResolution) {
        *self.cover_resolution.write().unwrap() = resolution;
    }

    pub fn max_extraction_threads(&self) -> NonZero<usize> {
        *self.max_extraction_threads.read().unwrap()
    }

    pub fn set_max_extraction_threads(&self, threads: NonZero<usize>) {
        *self.max_extraction_threads.write().unwrap() =
            threads.min(available_parallelism().unwrap_or(NonZero::new(1).unwrap()));
    }
}

/// Seeds every property from the config handed to `init`. Individual editable properties may
/// be changed at runtime afterwards.
pub(crate) fn seed(config: Config) {
    apply_config(config);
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
pub fn set_max_extraction_threads(count: NonZero<usize>) {
    let one = NonZero::new(1).unwrap();
    let clamped = count.clamp(one, available_parallelism().unwrap_or(one));
    trace!("Setting the maximum number of cover extraction threads to {clamped}");
    *MAX_EXTRACTION_THREADS.write().unwrap() = Some(clamped);
}

pub(crate) fn cover_format() -> ImageFormat {
    COVER_FORMAT.read().unwrap().unwrap_or_default()
}

/// Sets a new output format.
pub fn set_cover_format(format: ImageFormat) {
    trace!("Setting the output cover format to {format:?}");
    *COVER_FORMAT.write().unwrap() = Some(format);
}

pub(crate) fn cover_filter() -> CoverFilter {
    COVER_FILTER
        .read()
        .unwrap()
        .unwrap_or_else(|| Config::default().filter)
}

/// Sets a new resize filter.
pub fn set_cover_filter(filter: CoverFilter) {
    trace!("Setting the cover filter to {filter:?}");
    *COVER_FILTER.write().unwrap() = Some(filter);
}

pub(crate) fn thumbnail_resolution() -> NonZero<u32> {
    THUMBNAIL_RESOLUTION
        .read()
        .unwrap()
        .unwrap_or(Config::default().thumbnail_resolution)
}

/// Sets a new thumbnail resolution.
pub fn set_thumbnail_resolution(resolution: NonZero<u32>) {
    trace!("Setting the thumbnail resolution to {resolution}px");
    *THUMBNAIL_RESOLUTION.write().unwrap() = Some(resolution);
}

pub(crate) fn cover_resolution() -> CoverResolution {
    COVER_RESOLUTION.read().unwrap().unwrap_or_default()
}

/// Sets a new cover resolution.
pub fn set_cover_resolution(resolution: CoverResolution) {
    trace!("Setting the cover resolution to {resolution:?}");
    *COVER_RESOLUTION.write().unwrap() = Some(resolution);
}

/// Applies a whole cover config through the individual property cells.
pub(crate) fn apply_config(config: Config) {
    trace!("Applying the cover configuration");
    *COVER_FORMAT.write().unwrap() = Some(config.format);
    *COVER_FILTER.write().unwrap() = Some(config.filter);
    *THUMBNAIL_RESOLUTION.write().unwrap() = Some(config.thumbnail_resolution);
    *COVER_RESOLUTION.write().unwrap() = Some(config.cover_resolution);
    *MAX_EXTRACTION_THREADS.write().unwrap() = Some(config.max_extraction_threads);
}
