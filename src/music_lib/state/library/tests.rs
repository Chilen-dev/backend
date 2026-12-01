use std::sync::Arc;

use icu::collator::{Collator, options::CollatorOptions};

use crate::{
    event_pipeline::EventPipeline,
    music_lib::{
        MusicLibrary, TrackId,
        sorting::{COLLATOR, sort_tracks_in_album},
        state::{LibraryItemStored, MusicLibraryStored, Track},
    },
    testing_config,
};

#[test]
fn favorites_are_parked_on_narrowing_and_remapped_on_widening() {
    // Regression: unresolved favorites were dropped silently by `load()`.
    let tracks = Track::unique_tracks(2);
    let (kept, dropped) = (tracks[0].clone(), tracks[1].clone());

    // Narrowed scope: only `kept` exists as a track. Two of the three favorites park.
    let narrowed = MusicLibraryStored {
        playlists: Vec::new(),
        favorites: vec![
            LibraryItemStored::Track(TrackId(999_999)),
            LibraryItemStored::Track(kept.track_id()),
            LibraryItemStored::Track(dropped.track_id()),
        ],
    };
    let lib = MusicLibrary::load(narrowed, vec![kept.clone()], EventPipeline::mock());
    assert_eq!(lib.favorites.len(), 1);
    assert_eq!(lib.unavailable_favorite_count(), 2);

    // Widened scope: `dropped` is back in the index, so its parked favorite remaps.
    let widened = MusicLibraryStored {
        playlists: Vec::new(),
        favorites: vec![
            LibraryItemStored::Track(TrackId(999_999)),
            LibraryItemStored::Track(kept.track_id()),
            LibraryItemStored::Track(dropped.track_id()),
        ],
    };
    let mut lib = MusicLibrary::load(widened, vec![kept, dropped], EventPipeline::mock());
    assert_eq!(lib.favorites.len(), 2);
    assert_eq!(lib.unavailable_favorite_count(), 1);

    // Purging removes the parked favorites and leaves the resolved ones untouched.
    assert_eq!(lib.purge_unavailable_favorites(), 1);
    assert_eq!(lib.unavailable_favorite_count(), 0);
    assert_eq!(lib.favorites.len(), 2);
}

#[test]
fn album_track_sorting() {
    let mut tracks = Track::unique_tracks(5);
    tracks[0].track = Some(4);
    tracks[1].track = Some(1);
    tracks[2].title = Some("aaa".to_string().into());
    tracks[3].track = Some(2);
    tracks[4].title = Some("bbb".to_string().into());
    let mut tracks: Vec<_> = tracks.into_iter().map(Arc::new).collect();
    let tracks_unsorted = tracks.clone();

    let config = testing_config();
    let collator = Arc::new(
        Collator::try_new(config.locale.clone().into(), CollatorOptions::default()).unwrap(),
    );
    *COLLATOR.write().unwrap() = Some(collator);

    sort_tracks_in_album(&mut tracks);
    assert_eq!(
        &tracks,
        &[
            tracks_unsorted[1].clone(),
            tracks_unsorted[3].clone(),
            tracks_unsorted[0].clone(),
            tracks_unsorted[2].clone(),
            tracks_unsorted[4].clone()
        ]
    )
}

#[test]
fn genre_without_album_or_artist_does_not_panic() {
    let mut track = Track::unique_tracks(1).remove(0);
    track.genres = Some(["Rock".to_string().into()].into());
    track.artists = Some(["Someone".to_string().into()].into());
    let lib = MusicLibrary::new_testing(vec![track]);
    assert_eq!(lib.genres.len(), 1);
    assert!(lib.genres[0].albums.is_empty());

    let mut track = Track::unique_tracks(1).remove(0);
    track.genres = Some(["Rock".to_string().into()].into());
    track.album = Some("Album".into());
    let lib = MusicLibrary::new_testing(vec![track]);
    assert_eq!(lib.genres.len(), 1);
    assert!(lib.genres[0].artists.is_empty());
}
