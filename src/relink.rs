//! Follows Spotify's track redirects ("relinking").
//!
//! Playlists often reference track IDs that have since been superseded. Spotify keeps the
//! metadata of the old ID, but without any audio files, and lists the IDs that replace it.
//!
//! librespot follows these on its own in some cases, but it gives up if the original is
//! restricted, and it requests the decryption key using the original ID. Resolving the ID
//! before handing it to the player avoids both problems.

use anyhow::Result;
use librespot::core::Session;
use librespot::core::SpotifyUri;
use librespot::metadata::audio::AudioItem;

use crate::track::Track;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolution {
    /// The requested ID can be played as is.
    Original,
    /// The requested ID has no playable audio, but Spotify redirects it to this one.
    Relinked(SpotifyUri),
    /// Neither the requested ID nor any of its alternatives can be played.
    Unavailable,
}

/// Returns the track that should be streamed for `track`, or `None` if there isn't any.
pub async fn resolve(track: &Track, session: &Session) -> Option<Track> {
    let resolution = resolve_with(&track.id, async |uri| {
        Ok(AudioItem::get_file(session, uri).await?)
    })
    .await;

    match resolution {
        Ok(Resolution::Original) => Some(track.clone()),
        Ok(Resolution::Relinked(uri)) => {
            tracing::info!("Track {:?} was relinked to {:?}", track.id, uri);
            Some(Track::from_id(uri))
        }
        // Restrictions can't be evaluated until Spotify has told us the user's country.
        Ok(Resolution::Unavailable) if !session.country().is_empty() => None,
        Ok(Resolution::Unavailable) => Some(track.clone()),
        Err(e) => {
            // Likely a temporary failure, let the player try (and retry) the original.
            tracing::warn!("Could not check availability of {:?}: {}", track.id, e);
            Some(track.clone())
        }
    }
}

async fn resolve_with(
    uri: &SpotifyUri,
    lookup: impl AsyncFn(SpotifyUri) -> Result<AudioItem>,
) -> Result<Resolution> {
    let item = lookup(uri.clone()).await?;
    if is_playable(&item) {
        return Ok(Resolution::Original);
    }

    let mut lookup_error = None;
    for alternative in item.alternatives.iter().flat_map(|tracks| tracks.iter()) {
        match lookup(alternative.clone()).await {
            Ok(item) if is_playable(&item) => {
                return Ok(Resolution::Relinked(alternative.clone()));
            }
            Ok(_) => {}
            Err(e) => lookup_error = Some(e),
        }
    }

    // Only report the track as unavailable if every alternative was actually checked.
    match lookup_error {
        Some(e) => Err(e),
        None => Ok(Resolution::Unavailable),
    }
}

fn is_playable(item: &AudioItem) -> bool {
    item.availability.is_ok() && !item.files.is_empty()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use librespot::core::FileId;
    use librespot::core::SpotifyId;
    use librespot::metadata::audio::{AudioFileFormat, AudioFiles, UniqueFields};
    use librespot::metadata::availability::UnavailabilityReason;
    use librespot::metadata::track::Tracks;

    use super::*;

    fn uri(id: u128) -> SpotifyUri {
        SpotifyUri::Track {
            id: SpotifyId { id },
        }
    }

    fn item(id: u128, has_files: bool, alternatives: &[u128]) -> AudioItem {
        let mut files = HashMap::new();
        if has_files {
            files.insert(AudioFileFormat::OGG_VORBIS_320, FileId([0; 20]));
        }
        AudioItem {
            track_id: uri(id),
            uri: String::new(),
            files: AudioFiles(files),
            name: String::new(),
            covers: vec![],
            language: vec![],
            duration_ms: 1000,
            is_explicit: false,
            availability: Ok(()),
            alternatives: (!alternatives.is_empty())
                .then(|| Tracks(alternatives.iter().map(|id| uri(*id)).collect())),
            unique_fields: UniqueFields::Track {
                artists: Default::default(),
                album: String::new(),
                album_artists: vec![],
                popularity: 0,
                number: 1,
                disc_number: 1,
            },
        }
    }

    fn restricted(mut item: AudioItem) -> AudioItem {
        item.availability = Err(UnavailabilityReason::NotWhitelisted);
        item
    }

    /// Resolves track 1. Looking up a track that is not in `items` fails.
    async fn resolve_first(items: Vec<AudioItem>) -> Result<Resolution> {
        resolve_with(&uri(1), async |uri| {
            items
                .iter()
                .find(|item| item.track_id == uri)
                .cloned()
                .ok_or(anyhow::anyhow!("lookup failed"))
        })
        .await
    }

    #[tokio::test]
    async fn keeps_playable_track() {
        let items = vec![item(1, true, &[2]), item(2, true, &[])];
        assert_eq!(resolve_first(items).await.unwrap(), Resolution::Original);
    }

    #[tokio::test]
    async fn follows_redirect_when_track_has_no_files() {
        let items = vec![item(1, false, &[2]), item(2, true, &[])];
        assert_eq!(
            resolve_first(items).await.unwrap(),
            Resolution::Relinked(uri(2))
        );
    }

    #[tokio::test]
    async fn follows_redirect_when_track_is_restricted() {
        let items = vec![restricted(item(1, true, &[2])), item(2, true, &[])];
        assert_eq!(
            resolve_first(items).await.unwrap(),
            Resolution::Relinked(uri(2))
        );
    }

    #[tokio::test]
    async fn skips_unplayable_and_failing_alternatives() {
        // 2 has no files, 3 is restricted and 4 can't be looked up
        let items = vec![
            item(1, false, &[2, 3, 4, 5]),
            item(2, false, &[]),
            restricted(item(3, true, &[])),
            item(5, true, &[]),
        ];
        assert_eq!(
            resolve_first(items).await.unwrap(),
            Resolution::Relinked(uri(5))
        );
    }

    #[tokio::test]
    async fn unavailable_without_playable_alternatives() {
        let items = vec![item(1, false, &[2]), item(2, false, &[])];
        assert_eq!(resolve_first(items).await.unwrap(), Resolution::Unavailable);
        let items = vec![item(1, false, &[])];
        assert_eq!(resolve_first(items).await.unwrap(), Resolution::Unavailable);
    }

    #[tokio::test]
    async fn lookup_failures_are_not_reported_as_unavailable() {
        assert!(resolve_first(vec![]).await.is_err());
        assert!(resolve_first(vec![item(1, false, &[2])]).await.is_err());
    }
}
