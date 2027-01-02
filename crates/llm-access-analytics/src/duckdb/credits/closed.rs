//! Only reuse closed-day aggregates whose complete source is a set of
//! unchanged, immutable files. Never retain events or receipt payloads.
use std::{collections::HashMap, fmt, fs, path::Path, time::UNIX_EPOCH};

use sha2::{Digest, Sha256};

use super::{super::ArchivedUsageSegment, KiroCreditDay, DAY, OFFSET};

type Generation = [u8; 32];

#[derive(Default)]
pub(in crate::duckdb) struct ClosedDays {
    entries: HashMap<i64, (Generation, KiroCreditDay)>,
    #[cfg(test)]
    pub(in crate::duckdb) hits: usize,
}

impl fmt::Debug for ClosedDays {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClosedDays")
            .field("days", &self.entries.len())
            .finish()
    }
}

impl ClosedDays {
    pub(super) fn get(
        &mut self,
        day: &KiroCreditDay,
        current: Option<Generation>,
    ) -> Option<KiroCreditDay> {
        let today = (day.as_of_ms + OFFSET).div_euclid(DAY) * DAY - OFFSET;
        self.entries.retain(|start, (version, _)| {
            (today - 6 * DAY..today).contains(start)
                && (*start != day.start_ms || Some(*version) == current)
        });
        let (_, report) = self.entries.get(&day.start_ms)?;
        #[cfg(test)]
        {
            self.hits += 1;
        }
        let mut report = report.clone();
        report.as_of_ms = day.as_of_ms;
        Some(report)
    }

    pub(super) fn put(&mut self, day: &KiroCreditDay, version: Generation) {
        // Six calendar days at most. The normal query limits still apply
        // even when a result is too large to retain here.
        if day.end_ms > day.as_of_ms
            || (self.entries.len() >= 6 && !self.entries.contains_key(&day.start_ms))
            || day.keys.len() > 512
            || day.archive.recovered_segments != 0
            || day.archive.unavailable_segments != 0
            || day
                .keys
                .iter()
                .map(|k| k.key_id.len() + k.key_name.len())
                .sum::<usize>()
                > 256 * 1024
        {
            return;
        }
        self.entries.insert(day.start_ms, (version, day.clone()));
    }
}

/// Revalidate the ordered catalog and the actual files on every read.
/// A missing or mutable file requires the normal scan and recovery path.
/// I/O here must always happen outside the writer's state lock.
pub(in crate::duckdb) fn generation(segments: &[ArchivedUsageSegment]) -> Option<Generation> {
    if segments.is_empty() || segments.len() > 1024 {
        return None;
    }
    let mut hash = Sha256::new();
    for segment in segments {
        let file = &segment.archive_path;
        let mut wal = file.as_os_str().to_owned();
        wal.push(".wal");
        if Path::new(&wal).try_exists().ok()? || !file.symlink_metadata().ok()?.is_file() {
            return None;
        }
        let meta = fs::File::open(file).ok()?.metadata().ok()?;
        let path = file.as_os_str().as_encoded_bytes();
        hash.update(path.len().to_le_bytes());
        hash.update(path);
        for bound in [segment.start_ms, segment.end_ms] {
            hash.update([u8::from(bound.is_some())]);
            hash.update(bound.unwrap_or_default().to_le_bytes());
        }
        hash.update(meta.len().to_le_bytes());
        hash.update(
            meta.modified()
                .ok()?
                .duration_since(UNIX_EPOCH)
                .ok()?
                .as_nanos()
                .to_le_bytes(),
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            hash.update(meta.dev().to_le_bytes());
            hash.update(meta.ino().to_le_bytes());
            hash.update(meta.ctime().to_le_bytes());
            hash.update(meta.ctime_nsec().to_le_bytes());
        }
    }
    Some(hash.finalize().into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::duckdb::credits::{Accumulator, KeySpend};

    #[test]
    fn only_six_complete_bounded_daily_aggregates_are_reusable() -> anyhow::Result<()> {
        let mut cache = ClosedDays::default();
        let version = [3; 32];
        for day in 10..24 {
            let d = Accumulator::new(day * DAY, 1)?.day;
            assert!(cache.get(&d, Some(version)).is_none());
            cache.put(&d, version);
            assert!(cache.get(&d, Some(version)).is_some());
        }
        assert_eq!(cache.entries.len(), 6);
        // A scan racing the day boundary must not insert a seventh day.
        cache.put(&Accumulator::new(24 * DAY, 1)?.day, version);
        assert_eq!(cache.entries.len(), 6);
        let mut d = Accumulator::new(23 * DAY, 1)?.day;
        assert!(cache.get(&d, Some([4; 32])).is_none());
        assert!(cache.get(&d, Some(version)).is_none());
        d.archive.recovered_segments = 1;
        cache.put(&d, version);
        assert!(cache.get(&d, Some(version)).is_none());
        d.archive.recovered_segments = 0;
        d.keys = vec![KeySpend::default(); 513];
        cache.put(&d, version);
        assert!(cache.get(&d, Some(version)).is_none());
        d.keys.truncate(300);
        for key in &mut d.keys {
            key.key_name = "x".repeat(1024);
        }
        cache.put(&d, version);
        assert!(cache.get(&d, Some(version)).is_none());
        Ok(())
    }
}
