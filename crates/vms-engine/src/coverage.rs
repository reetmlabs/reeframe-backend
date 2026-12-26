//! Precomputed daily recording coverage. `StatMonitor` runs this
//! periodically so the API can serve per-day summaries without the frontend
//! re-bucketing raw chunks on every request.
//!
//! [`compute_day_coverage`] ports the Qt frontend's
//! `RecordingModel::sessions()`/`dailySummaries()` merge loop
//! (`ReeframeFrontend/src/models/RecordingModel.cpp`): same 5-second gap
//! tolerance, an open chunk always ends a session, an unknown size makes the
//! total unknown, and an open session contributes zero coverage. Input chunks
//! are already scoped to one calendar day (via
//! `RecordingRepo::list_starting_in_range_for_camera`), so the frontend's
//! "a new day starts a new session" rule holds without extra handling.
//!
//! Unlike the frontend, day boundaries follow the camera's configured
//! timezone (`Camera::timezone`, then `[recordings] timezone`, then UTC)
//! instead of the viewer's local timezone, since viewers may be in different
//! zones and a recording belongs to where its camera is.

use chrono::{DateTime, FixedOffset};
use serde::Serialize;

use vms_db::entities::recording;

/// A chunk starting at most this many seconds after the running session's
/// end joins that session. Matches the frontend's `RecordingsPanel`
/// `sessions(5)` call so precomputed and on-demand values agree.
const GAP_TOLERANCE_SECS: i64 = 5;

/// Chunks of one recording abut, so [`merge_intervals`] joins only gaps up
/// to this, which older chunks' start times can be off by. A camera that was
/// gone for a few seconds shows as a gap.
const INTERVAL_GAP_TOLERANCE_MS: i64 = 1_000;

#[derive(Serialize)]
pub struct SessionRange {
    pub start: DateTime<FixedOffset>,
    /// `None` marks the session that's still being recorded.
    pub end: Option<DateTime<FixedOffset>>,
    pub chunk_count: i32,
    /// `None` if any chunk in this session has an unknown size.
    pub size_bytes: Option<i64>,
}

pub struct DailyCoverageResult {
    /// Sum of merged session spans. An in-progress session contributes 0
    /// until it closes, matching the frontend's `totalCoverageSecs`.
    pub coverage_seconds: i64,
    pub session_ranges: serde_json::Value,
    /// Raw chunk count for the day (sessions merge chunks; this doesn't).
    pub chunk_count: i32,
    /// `None` if any chunk that day has an unknown size.
    pub total_size_bytes: Option<i64>,
}

/// Merge `chunks` (already scoped to one calendar day, oldest first; see
/// [`vms_db::repos::RecordingRepo::list_starting_in_range_for_camera`])
/// into sessions and summarize them for that day.
pub fn compute_day_coverage(chunks: &[recording::Model]) -> DailyCoverageResult {
    if chunks.is_empty() {
        return DailyCoverageResult {
            coverage_seconds: 0,
            session_ranges: serde_json::Value::Array(vec![]),
            chunk_count: 0,
            total_size_bytes: None,
        };
    }

    let mut sessions: Vec<SessionRange> = Vec::new();
    let mut session_start = chunks[0].start_time;
    let mut session_end = chunks[0].end_time;
    let mut session_size = chunks[0].size_bytes;
    let mut session_chunk_count = 1i32;

    let flush = |sessions: &mut Vec<SessionRange>,
                 start: DateTime<FixedOffset>,
                 end: Option<DateTime<FixedOffset>>,
                 size_bytes: Option<i64>,
                 chunk_count: i32| {
        sessions.push(SessionRange {
            start,
            end,
            chunk_count,
            size_bytes,
        });
    };

    for chunk in &chunks[1..] {
        // An open chunk (still being written) always ends the running
        // session. Otherwise the chunk is contiguous if the gap since the
        // session's end is within tolerance; overlap (a negative gap) counts.
        let contiguous = session_end
            .is_some_and(|end| (chunk.start_time - end).num_seconds() <= GAP_TOLERANCE_SECS);

        if contiguous {
            session_end = chunk.end_time;
            session_size = match (session_size, chunk.size_bytes) {
                (Some(a), Some(b)) => Some(a + b),
                _ => None,
            };
            session_chunk_count += 1;
        } else {
            flush(
                &mut sessions,
                session_start,
                session_end,
                session_size,
                session_chunk_count,
            );
            session_start = chunk.start_time;
            session_end = chunk.end_time;
            session_size = chunk.size_bytes;
            session_chunk_count = 1;
        }
    }
    flush(
        &mut sessions,
        session_start,
        session_end,
        session_size,
        session_chunk_count,
    );

    let coverage_seconds = sessions
        .iter()
        .filter_map(|s| s.end.map(|end| (end - s.start).num_seconds()))
        .sum();

    let total_size_bytes = chunks
        .iter()
        .try_fold(0i64, |acc, c| Some(acc + c.size_bytes?));

    DailyCoverageResult {
        coverage_seconds,
        session_ranges: serde_json::to_value(&sessions)
            .expect("SessionRange is plain data, serialization cannot fail"),
        chunk_count: chunks.len() as i32,
        total_size_bytes,
    }
}

/// One merged stretch of recording, clipped to the requested window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RecordedInterval {
    pub start: DateTime<FixedOffset>,
    pub end: DateTime<FixedOffset>,
    /// The chunk at the end is still being written, so `end` is now.
    pub open: bool,
}

/// Merge one camera's chunks (oldest first) into intervals within
/// `[from, to)`, joining gaps up to [`INTERVAL_GAP_TOLERANCE_MS`]. An open chunk
/// counts up to `now` while the camera records and is left out otherwise,
/// like playback, because its file can't be served.
pub fn merge_intervals(
    spans: impl IntoIterator<Item = (DateTime<FixedOffset>, Option<DateTime<FixedOffset>>)>,
    from: DateTime<FixedOffset>,
    to: DateTime<FixedOffset>,
    now: DateTime<FixedOffset>,
    recording: bool,
) -> Vec<RecordedInterval> {
    let mut out: Vec<RecordedInterval> = Vec::new();
    for (start, end) in spans {
        let (end, open) = match end {
            Some(end) => (end, false),
            None if recording => (now.max(start), true),
            None => continue,
        };
        let (start, end) = (start.max(from), end.min(to));
        if start >= end {
            continue;
        }
        match out.last_mut() {
            Some(last) if (start - last.end).num_milliseconds() <= INTERVAL_GAP_TOLERANCE_MS => {
                if end >= last.end {
                    last.end = end;
                    last.open = open;
                }
            }
            _ => out.push(RecordedInterval { start, end, open }),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    #[test]
    fn intervals_merge_small_gaps_clip_to_the_window_and_extend_open_chunks_to_now() {
        let spans = vec![
            (at(0), Some(at(300))),
            (at(300), Some(at(600))),
            (at(1000), Some(at(1300))),
            (at(1300), None),
        ];
        let got = merge_intervals(spans.clone(), at(100), at(2000), at(1500), true);
        assert_eq!(
            got,
            vec![
                RecordedInterval {
                    start: at(100),
                    end: at(600),
                    open: false
                },
                RecordedInterval {
                    start: at(1000),
                    end: at(1500),
                    open: true
                },
            ]
        );

        let idle = merge_intervals(spans.clone(), at(100), at(2000), at(1500), false);
        assert_eq!(idle.last().unwrap().end, at(1300));
        assert!(!idle.last().unwrap().open);

        let clipped = merge_intervals(spans, at(100), at(1200), at(1500), true);
        assert_eq!(clipped.last().unwrap().end, at(1200));
        assert!(merge_intervals(vec![], at(0), at(10), at(5), true).is_empty());
    }

    #[test]
    fn intervals_show_a_gap_of_a_few_seconds_and_join_up_to_a_second() {
        let ms = |t: i64| at(0) + Duration::milliseconds(t);
        let spans = vec![
            (ms(0), Some(ms(300_000))),
            (ms(300_800), Some(ms(600_000))),
            (ms(603_000), Some(ms(900_000))),
        ];
        let got = merge_intervals(spans, at(0), at(1000), at(1000), false);
        assert_eq!(
            got.iter().map(|i| (i.start, i.end)).collect::<Vec<_>>(),
            vec![(ms(0), ms(600_000)), (ms(603_000), ms(900_000))]
        );
    }
    use uuid::Uuid;

    fn chunk(
        start: DateTime<FixedOffset>,
        end: Option<DateTime<FixedOffset>>,
        size_bytes: Option<i64>,
    ) -> recording::Model {
        recording::Model {
            id: Uuid::new_v4(),
            camera_id: Uuid::new_v4(),
            file_path: "chunk.mp4".into(),
            chunk_index: 0,
            start_time: start,
            end_time: end,
            size_bytes,
            codec: Some("H264".into()),
            created_at: start,
        }
    }

    fn at(secs_from_epoch: i64) -> DateTime<FixedOffset> {
        DateTime::from_timestamp(secs_from_epoch, 0)
            .unwrap()
            .fixed_offset()
    }

    #[test]
    fn empty_input_yields_zeroed_result() {
        let result = compute_day_coverage(&[]);
        assert_eq!(result.coverage_seconds, 0);
        assert_eq!(result.chunk_count, 0);
        assert_eq!(result.total_size_bytes, None);
        assert_eq!(result.session_ranges, serde_json::json!([]));
    }

    #[test]
    fn adjacent_chunks_merge_into_one_session() {
        // Back-to-back, zero gap.
        let chunks = vec![
            chunk(at(0), Some(at(600)), Some(1000)),
            chunk(at(600), Some(at(1200)), Some(2000)),
        ];
        let result = compute_day_coverage(&chunks);
        assert_eq!(result.coverage_seconds, 1200);
        assert_eq!(result.chunk_count, 2);
        assert_eq!(result.total_size_bytes, Some(3000));
        let sessions = result.session_ranges.as_array().unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0]["chunk_count"], 2);
    }

    #[test]
    fn gap_bigger_than_tolerance_starts_new_session() {
        let chunks = vec![
            chunk(at(0), Some(at(600)), Some(1000)),
            chunk(
                at(600) + Duration::hours(1),
                Some(at(600) + Duration::hours(1) + Duration::seconds(600)),
                Some(1000),
            ),
        ];
        let result = compute_day_coverage(&chunks);
        let sessions = result.session_ranges.as_array().unwrap();
        assert_eq!(sessions.len(), 2);
        // Coverage only counts each session's own span, not the gap between them.
        assert_eq!(result.coverage_seconds, 1200);
    }

    #[test]
    fn still_open_chunk_contributes_no_coverage_and_has_null_end() {
        let chunks = vec![chunk(at(0), None, None)];
        let result = compute_day_coverage(&chunks);
        assert_eq!(result.coverage_seconds, 0);
        let sessions = result.session_ranges.as_array().unwrap();
        assert_eq!(sessions.len(), 1);
        assert!(sessions[0]["end"].is_null());
    }

    #[test]
    fn open_chunk_mid_stream_still_forces_a_new_session_after_it() {
        // A closed chunk following an open one can't be contiguous with it:
        // the open chunk has no end to measure the gap from.
        let chunks = vec![
            chunk(at(0), None, Some(1000)),
            chunk(at(600), Some(at(1200)), Some(1000)),
        ];
        let result = compute_day_coverage(&chunks);
        let sessions = result.session_ranges.as_array().unwrap();
        assert_eq!(sessions.len(), 2);
    }

    #[test]
    fn unknown_size_poisons_session_and_day_total() {
        let chunks = vec![
            chunk(at(0), Some(at(600)), Some(1000)),
            chunk(at(600), Some(at(1200)), None),
        ];
        let result = compute_day_coverage(&chunks);
        assert_eq!(result.total_size_bytes, None);
        let sessions = result.session_ranges.as_array().unwrap();
        assert!(sessions[0]["size_bytes"].is_null());
    }
}
