//! Runtime-editable cover config properties.
//!
//! The settings are initialized at stratup, individual properties may be edited at runtime
//! afterwards.
//!
//! Changing output settings never purges cover files that are already on disk: settings
//! can also change while the backend isn't running, so purge timing belongs to the frontend, which
//! should call [`CoverCache::request_purge`](super::CoverCache::request_purge) where appropriate.

use std::num::NonZero;
use std::sync::RwLock;
use std::thread::available_parallelism;

use serde::{Deserialize, Serialize};

/// The image filter used when resizing covers.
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
/// This is only passed to the backend at startup; later edits go through the setter methods.
/// Changed settings apply to subsequent extractions and renders.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Config {
    /// The image format covers are encoded to.
    pub format: ImageFormat,
    /// The scaling filter used when resizing covers.
    pub filter: CoverFilter,
    /// The maximum edge length of a thumbnail, in pixels.
    pub thumbnail_resolution: NonZero<u32>,
    /// The quality preset (or exact edge length) for full covers.
    pub cover_resolution: CoverResolution,
    /// The maximum number of concurrent extractions.
    pub max_extraction_threads: NonZero<usize>,
}

/// The default extraction concurrency: at most 4 threads, so one burst does not spread
/// decoded buffers across an arena per core.
fn default_extraction_threads() -> NonZero<usize> {
    NonZero::new(4)
        .unwrap()
        .min(available_parallelism().unwrap_or(NonZero::new(1).unwrap()))
}

impl Default for Config {
    fn default() -> Self {
        Self {
            format: ImageFormat::Png,
            filter: CoverFilter::Triangle,
            thumbnail_resolution: NonZero::new(40).unwrap(),
            cover_resolution: CoverResolution::default(),
            max_extraction_threads: default_extraction_threads(),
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

impl ConfigCells {
    pub(crate) fn new(config: Config) -> Self {
        Self {
            format: config.format.into(),
            filter: config.filter.into(),
            thumbnail_resolution: config.thumbnail_resolution.into(),
            cover_resolution: config.cover_resolution.into(),
            max_extraction_threads: config
                .max_extraction_threads
                .min(available_parallelism().unwrap_or(NonZero::new(1).unwrap()))
                .into(),
        }
    }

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
