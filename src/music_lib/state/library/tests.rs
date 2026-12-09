use std::{sync::Arc, time::Duration};

use crate::{
    event_pipeline::EventPipeline,
    music_lib::{
        LibraryState, TrackId,
        sorting::Sorter,
        state::{LibraryItemStored, LibraryStateStored, Track},
    },
};

#[test]
fn favorites_are_parked_on_narrowing_and_remapped_on_widening() {
    // Regression: unresolved favorites were dropped silently by `load()`.
    let tracks = Track::unique_tracks(2);
    let (kept, dropped) = (tracks[0].clone(), tracks[1].clone());

    // Narrowed scope: only `kept` exists as a track. Two of the three favorites park.
    let narrowed = LibraryStateStored {
        playlists: Vec::new(),
        favorites: vec![
            LibraryItemStored::Track(TrackId(999_999)),
            LibraryItemStored::Track(kept.track_id()),
            LibraryItemStored::Track(dropped.track_id()),
        ],
    };
    let lib = LibraryState::load(
        narrowed,
        vec![kept.clone()],
        EventPipeline::mock(),
        Sorter::none(),
    );
    assert_eq!(lib.favorites.len(), 1);
    assert_eq!(lib.unavailable_favorite_count(), 2);

    // Widened scope: `dropped` is back in the index, so its parked favorite remaps.
    let widened = LibraryStateStored {
        playlists: Vec::new(),
        favorites: vec![
            LibraryItemStored::Track(TrackId(999_999)),
            LibraryItemStored::Track(kept.track_id()),
            LibraryItemStored::Track(dropped.track_id()),
        ],
    };
    let mut lib = LibraryState::load(
        widened,
        vec![kept, dropped],
        EventPipeline::mock(),
        Sorter::none(),
    );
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

    let sorter = Sorter::new("en-US".parse().unwrap());

    sorter.sort_tracks_in_album(&mut tracks);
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
    let lib = LibraryState::new_testing(vec![track]);
    assert_eq!(lib.genres.len(), 1);
    assert!(lib.genres[0].albums.is_empty());

    let mut track = Track::unique_tracks(1).remove(0);
    track.genres = Some(["Rock".to_string().into()].into());
    track.album = Some("Album".into());
    let lib = LibraryState::new_testing(vec![track]);
    assert_eq!(lib.genres.len(), 1);
    assert!(lib.genres[0].artists.is_empty());
}

#[test]
fn renaming_a_playlist_to_its_own_name_is_a_no_op() {
    // Regression: rename-to-self hit the "already exists" check and errored.
    let mut lib = LibraryState::new_testing(Track::unique_tracks(1));
    lib.create_playlist("Mix", None)
        .expect("Couldn't create the playlist");

    lib.rename_playlist("Mix", "Mix")
        .expect("Renaming to the same name must succeed");
    lib.rename_playlist("Mix", " Mix ")
        .expect("Renaming to the same trimmed name must succeed");

    assert_eq!(lib.playlists.len(), 1);
    assert_eq!(lib.playlists[0].name.as_ref(), "Mix");
}

#[test]
fn playlist_duration_follows_add_and_remove() {
    // Regression: `duration` was computed only at creation/load, so mutations left it stale.
    let tracks = Track::unique_tracks(4); // 0s, 1s, 2s, 3s
    let ids: Vec<TrackId> = tracks.iter().map(|t| t.track_id()).collect();
    let mut lib = LibraryState::new_testing(tracks);

    lib.create_playlist("Mix", Some(ids[..2].to_vec()))
        .expect("Couldn't create the playlist");
    assert_eq!(lib.playlists[0].duration, Duration::from_secs(1)); // 0s + 1s

    lib.add_tracks("Mix", &ids[2..3])
        .expect("Couldn't add tracks");
    assert_eq!(lib.playlists[0].duration, Duration::from_secs(3)); // + 2s

    lib.remove_tracks("Mix", vec![1])
        .expect("Couldn't remove tracks");
    assert_eq!(lib.playlists[0].duration, Duration::from_secs(2)); // 0s + 2s
}

#[test]
fn playlist_ids_survive_a_save_and_reload() {
    let mut lib = LibraryState::new_testing(Vec::new());
    lib.create_playlist("keeper", None)
        .expect("Couldn't create");
    let original = lib.find_playlist_by_name("keeper").expect("missing").id;

    let bytes = serde_json::to_vec(&LibraryStateStored::from(lib)).expect("serialize");
    let reparsed: LibraryStateStored = serde_json::from_slice(&bytes).expect("deserialize");
    let lib = LibraryState::load(reparsed, Vec::new(), EventPipeline::mock(), Sorter::none());

    assert_eq!(
        lib.find_playlist_by_name("keeper").expect("missing").id,
        original,
        "the id must not change across a save and reload"
    );
}

#[test]
fn legacy_playlists_without_ids_mint_once_and_stick() {
    // Written before ids were persisted: no `id` field at all.
    let legacy = br#"{"playlists":[{"name":"old","track_ids":[]}],"favorites":[]}"#;
    let stored: LibraryStateStored = serde_json::from_slice(legacy).expect("legacy parses");
    let lib = LibraryState::load(stored, Vec::new(), EventPipeline::mock(), Sorter::none());
    let id = lib.find_playlist_by_name("old").expect("missing").id;

    let bytes = serde_json::to_vec(&LibraryStateStored::from(lib)).expect("serialize");
    let reparsed: LibraryStateStored = serde_json::from_slice(&bytes).expect("deserialize");
    assert!(
        String::from_utf8_lossy(&bytes).contains("\"id\":"),
        "the minted id is written back"
    );
    let lib = LibraryState::load(reparsed, Vec::new(), EventPipeline::mock(), Sorter::none());
    assert_eq!(lib.find_playlist_by_name("old").expect("missing").id, id);
}

#[test]
fn renaming_keeps_the_playlist_id() {
    let mut lib = LibraryState::new_testing(Vec::new());
    lib.create_playlist("before", None)
        .expect("Couldn't create");
    let original = lib.find_playlist_by_name("before").expect("missing").id;

    lib.rename_playlist("before", "after")
        .expect("Couldn't rename");

    assert_eq!(
        lib.find_playlist_by_name("after").expect("missing").id,
        original,
        "a rename must not disturb the durable id"
    );

    // Regression: a rename frees the old name. A fresh playlist reusing it must get
    // its own id, or it would shadow the renamed one in the by-id map.
    lib.create_playlist("before", None)
        .expect("Couldn't recreate");
    let reused = lib
        .find_playlist_by_name("before")
        .expect("missing")
        .playlist_id();
    assert_ne!(
        reused, original,
        "a reused name must not inherit the renamed playlist's id"
    );
}
