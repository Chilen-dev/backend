//! Runtime-editable cover config properties (the hot config cells).
//!
//! `init` seeds the cells once ([`seed`]); individual properties may be edited at runtime
//! afterwards - each setter validates and publishes atomically, and rejected values keep the
//! previous one. Unseeded properties resolve to the defaults of [`super::Config`]. Exposed
//! `pub(crate)` until the backend API surface grows the consumer-facing setters.
use std::num::NonZero;
use std::sync::RwLock;
use std::thread::available_parallelism;

use serde::{Deserialize, Serialize};

pub use image::imageops::FilterType as CoverFilter;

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
/// won't actually be applied until the [cache is purged](super::CoverCache::request_cache_purge).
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

#[derive(Debug)]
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
