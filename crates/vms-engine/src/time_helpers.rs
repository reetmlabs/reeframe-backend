//! Time-related helpers shared across the engine.

use crate::tz::Zone;

/// Normalise a cron expression to the 6-field format required by `croner`
/// (the parser used by `tokio-cron-scheduler`).
///
/// Standard 5-field cron (`min hour dom month dow`) is promoted to 6-field
/// by prepending a `0` seconds field. Expressions that already have 6+ fields
/// are returned unchanged.
pub fn normalize_cron(expr: &str) -> String {
    if expr.split_whitespace().count() == 5 {
        format!("0 {expr}")
    } else {
        expr.to_string()
    }
}

/// The zone a camera's recording days are counted in: its own `timezone`,
/// else `default`. An unknown name means UTC, as in the daily coverage.
pub fn camera_zone(camera_timezone: Option<&str>, default: &str) -> Zone {
    Zone::get(camera_zone_name(camera_timezone, default)).unwrap_or(Zone::UTC)
}

/// The camera's own zone name, or `default` when it has none or a blank one.
pub fn camera_zone_name<'a>(camera_timezone: Option<&'a str>, default: &'a str) -> &'a str {
    camera_timezone
        .map(str::trim)
        .filter(|zone| !zone.is_empty())
        .unwrap_or(default)
}

/// Parse an IANA timezone string (e.g. `"America/New_York"`).
///
/// Returns `Zone::UTC` and logs a warning if the string is not recognised.
pub fn parse_iana_tz(timezone: &str) -> Zone {
    Zone::get(timezone).unwrap_or_else(|| {
        tracing::warn!(timezone, "Unknown IANA timezone, falling back to UTC");
        Zone::UTC
    })
}

/// Convert a naive local date/time in `tz` to its UTC instant, resolving
/// DST transitions conservatively: an ambiguous (clocks-back) time picks
/// the earlier of its two instants; a nonexistent (clocks-forward) time is
/// nudged an hour later before retrying, falling back to treating it as
/// already UTC if that still doesn't resolve.
pub fn local_to_utc(tz: &Zone, naive: chrono::NaiveDateTime) -> chrono::DateTime<chrono::Utc> {
    use chrono::TimeZone;
    match tz.from_local_datetime(&naive) {
        chrono::LocalResult::Single(dt) => dt.with_timezone(&chrono::Utc),
        chrono::LocalResult::Ambiguous(earlier, _later) => earlier.with_timezone(&chrono::Utc),
        chrono::LocalResult::None => tz
            .from_local_datetime(&(naive + chrono::Duration::hours(1)))
            .single()
            .map(|dt| dt.with_timezone(&chrono::Utc))
            .unwrap_or_else(|| chrono::Utc.from_utc_datetime(&naive)),
    }
}

// -- Tests --

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_cron_promotes_five_field() {
        assert_eq!(normalize_cron("0 2 * * *"), "0 0 2 * * *");
    }

    #[test]
    fn normalize_cron_keeps_six_field() {
        assert_eq!(normalize_cron("0 0 2 * * *"), "0 0 2 * * *");
    }

    #[test]
    fn a_camera_zone_is_its_own_then_the_default_and_unknown_names_are_utc() {
        assert_eq!(
            camera_zone(Some("Asia/Tokyo"), "Europe/Berlin").name(),
            "Asia/Tokyo"
        );
        assert_eq!(camera_zone(None, "Europe/Berlin").name(), "Europe/Berlin");
        assert_eq!(
            camera_zone(Some("Mars/Base"), "Europe/Berlin").name(),
            "UTC"
        );
        assert_eq!(camera_zone(None, "nowhere").name(), "UTC");
        assert_eq!(camera_zone(Some(""), "Asia/Kolkata").name(), "Asia/Kolkata");
    }

    #[test]
    fn parse_iana_tz_known() {
        let tz = parse_iana_tz("America/New_York");
        assert_eq!(tz.name(), "America/New_York");
    }

    #[test]
    fn parse_iana_tz_unknown_falls_back_to_utc() {
        let tz = parse_iana_tz("Not/A/Timezone");
        assert_eq!(tz.name(), "UTC");
    }

    #[test]
    fn local_to_utc_converts_a_positive_offset() {
        // Tehran is UTC+03:30 with no DST. Local midnight is the previous
        // UTC day, 20:30.
        let midnight = chrono::NaiveDate::from_ymd_opt(2026, 9, 22)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap();
        let utc = local_to_utc(&Zone::get("Asia/Tehran").unwrap(), midnight);
        assert_eq!(utc.to_string(), "2026-09-21 20:30:00 UTC");
    }

    #[test]
    fn local_to_utc_resolves_an_ambiguous_dst_fallback_time() {
        // 2026-11-01 01:30 America/New_York occurs twice (DST ends at 2am).
        // Must resolve to a valid instant rather than panicking.
        let ambiguous = chrono::NaiveDate::from_ymd_opt(2026, 11, 1)
            .unwrap()
            .and_hms_opt(1, 30, 0)
            .unwrap();
        let utc = local_to_utc(&Zone::get("America/New_York").unwrap(), ambiguous);
        assert!(utc.to_string().starts_with("2026-11-01"));
    }
}
