//! Holes between a market's segment files, for a venue whose replay must not
//! carry a book across one (Phoenix).
//!
//! A recorder names each finalized segment `<start>_<stop>.avro` for the
//! span it covers. Rotation ends one segment where the next begins, so a
//! segment whose stop no other segment starts at, while a later one exists,
//! ends a recording: the recorder stopped, and whatever the book did until
//! the next recording began is unknown. Two rules follow, both read from the
//! file names alone, so a fresh replay, a continuous one and every chunk of
//! it decide alike:
//!
//! - A replay seeds only from a snapshot in segments that run without a
//!   hole up to its start. A start inside a hole, or past a hole from the
//!   newest snapshot, starts unseeded.
//! - A replay crossing a hole unseeds the book where the earlier segment
//!   stops, with an empty snapshot, so depth from before the hole is never
//!   current inside it or after it; the next recording's first image seeds
//!   it again.
//!
//! A segment no later segment follows (the newest, or one still being
//! written) ends nothing yet.

use crate::avro_files::{
    AvroFileWindow, DAY_NS, discover_avro_files, discover_avro_files_at_or_before,
    parse_avro_file_name,
};
use anyhow::Result;
use std::path::{Path, PathBuf};

/// Whether a replay unseeds its book at holes between segments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RecordingGaps {
    /// Read across holes as if the recording were continuous.
    Ignored,
    /// Unseed at each hole, and seed only from a snapshot no hole separates
    /// from the start.
    Unseeded,
}

/// The newest of `paths` (sorted by start, as discovery returns them) that
/// reach `start_ns` without a hole: the segment holding the start, and
/// those before it whose stop is at or past the next one's start. Empty when
/// the start is in a hole or past the newest segment's stop.
pub(super) fn reaching_start(paths: &[PathBuf], start_ns: i64) -> Vec<PathBuf> {
    let windows: Vec<AvroFileWindow> = paths
        .iter()
        .filter_map(|path| parse_avro_file_name(path))
        .filter(|window| window.start_ns <= start_ns)
        .collect();
    let mut kept = Vec::new();
    let mut later_start: Option<i64> = None;
    for window in windows.iter().rev() {
        let reaches = match later_start {
            None => window.stop_ns.is_none_or(|stop| stop > start_ns),
            Some(later) => window.stop_ns.is_some_and(|stop| stop >= later),
        };
        if !reaches {
            break;
        }
        kept.push(window.path.clone());
        later_start = Some(window.start_ns);
    }
    kept.reverse();
    kept
}

/// Where the book is unseeded after the segment at `path`: its stop, when
/// a later segment exists and none starts at or before that stop. A
/// segment left unfinalized (no stop) that a later one follows ends where
/// the later one starts.
pub(super) fn unseed_after(partition_root: &Path, path: &Path) -> Result<Option<i64>> {
    let Some(window) = parse_avro_file_name(path) else {
        return Ok(None);
    };
    let next = next_start(partition_root, &window)?;
    Ok(match (window.stop_ns, next) {
        (_, None) => None,
        (Some(stop), Some(next)) if next <= stop => None,
        (Some(stop), Some(_)) => Some(stop),
        (None, Some(next)) => Some(next),
    })
}

/// The start of the first segment after `window`'s start. Looks a day past
/// its stop first; only when nothing starts there (the end of the
/// recording, or a hole of over a day) is the whole partition read.
fn next_start(partition_root: &Path, window: &AvroFileWindow) -> Result<Option<i64>> {
    let later = |paths: &[PathBuf]| {
        paths
            .iter()
            .filter_map(|path| parse_avro_file_name(path))
            .filter(|other| other.start_ns > window.start_ns)
            .map(|other| other.start_ns)
            .min()
    };
    let from = window.stop_ns.unwrap_or(window.start_ns);
    let near = discover_avro_files(partition_root, from, from.saturating_add(DAY_NS))?;
    if let Some(next) = later(&near) {
        return Ok(Some(next));
    }
    Ok(later(&discover_avro_files_at_or_before(
        partition_root,
        i64::MAX,
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(paths: &[PathBuf]) -> Vec<String> {
        paths
            .iter()
            .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
            .collect()
    }

    fn paths(names: &[&str]) -> Vec<PathBuf> {
        names.iter().map(|name| PathBuf::from(*name)).collect()
    }

    #[test]
    fn only_segments_without_a_hole_reach_the_start() {
        let files = paths(&["100_200.avro", "200_300.avro", "350_400.avro", "400.avro"]);
        // Inside the open segment, contiguous back to 350.
        assert_eq!(
            names(&reaching_start(&files, 450)),
            ["350_400.avro", "400.avro"]
        );
        // Inside a finalized one: back across the rotation at 200.
        assert_eq!(
            names(&reaching_start(&files, 250)),
            ["100_200.avro", "200_300.avro"]
        );
        // In the hole from 300 to 350, and at its first instant.
        assert!(reaching_start(&files, 320).is_empty());
        assert!(reaching_start(&files, 300).is_empty());
        // Past the newest finalized segment.
        let done = paths(&["100_200.avro", "200_300.avro"]);
        assert!(reaching_start(&done, 301).is_empty());
        // An unfinalized segment a later one follows was a recording that
        // ended without its stop.
        let crashed = paths(&["100.avro", "200_300.avro"]);
        assert_eq!(names(&reaching_start(&crashed, 250)), ["200_300.avro"]);
    }

    #[test]
    fn a_hole_unseeds_where_the_earlier_segment_stops() {
        let root =
            std::env::temp_dir().join(format!("monte-recording-gaps-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let day = |ns: i64| crate::avro_files::dated_partition_dir(&root, ns).unwrap();
        let file = |name: &str, ns: i64| {
            std::fs::create_dir_all(day(ns)).unwrap();
            let path = day(ns).join(name);
            std::fs::write(&path, b"").unwrap();
            path
        };
        let base = 1_797_000_000_000_000_000;
        let ns = |offset: i64| base + offset;
        let a = file(&format!("{}_{}.avro", ns(0), ns(100)), ns(0));
        let b = file(&format!("{}_{}.avro", ns(100), ns(200)), ns(100));
        let c = file(&format!("{}_{}.avro", ns(500), ns(600)), ns(500));
        // Two days later, after a long outage.
        let d = file(&format!("{}.avro", ns(2 * DAY_NS)), ns(2 * DAY_NS));
        assert_eq!(unseed_after(&root, &a).unwrap(), None, "rotation");
        assert_eq!(unseed_after(&root, &b).unwrap(), Some(ns(200)));
        assert_eq!(unseed_after(&root, &c).unwrap(), Some(ns(600)));
        assert_eq!(unseed_after(&root, &d).unwrap(), None, "the newest");
        std::fs::remove_file(&d).unwrap();
        assert_eq!(unseed_after(&root, &c).unwrap(), None, "now the newest");
        let _ = std::fs::remove_dir_all(&root);
    }
}
