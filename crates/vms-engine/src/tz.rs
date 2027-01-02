//! IANA time zones from jiff, usable as a chrono `TimeZone` so the cron
//! scheduler and the chrono date math keep working. jiff reads the system
//! tzdata and falls back to the copy bundled with it, so zone rules follow
//! the OS's tzdata updates.

use std::fmt;

use chrono::{
    Datelike, FixedOffset, MappedLocalTime, NaiveDate, NaiveDateTime, NaiveTime, Timelike,
};
use jiff::tz::{AmbiguousOffset, TimeZone};

/// An IANA time zone.
#[derive(Clone)]
pub struct Zone(TimeZone);

impl Zone {
    pub const UTC: Zone = Zone(TimeZone::UTC);

    /// The zone named `name` (e.g. `"Europe/Berlin"`), if the time zone database has it.
    pub fn get(name: &str) -> Option<Zone> {
        TimeZone::get(name).ok().map(Zone)
    }

    /// The IANA name, or `UTC`.
    pub fn name(&self) -> &str {
        self.0.iana_name().unwrap_or("UTC")
    }

    fn offset(&self, offset: jiff::tz::Offset) -> ZoneOffset {
        ZoneOffset {
            zone: self.clone(),
            fixed: FixedOffset::east_opt(offset.seconds())
                .unwrap_or(FixedOffset::east_opt(0).unwrap()),
        }
    }
}

impl fmt::Debug for Zone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The host's time zone as an IANA name, from `TZ`, then the `/etc/localtime`
/// link, then `/etc/timezone`; `UTC` when none names a known zone.
pub fn host_zone_name() -> String {
    resolve_timezone(
        std::env::var("TZ").ok().as_deref(),
        std::fs::read_link("/etc/localtime").ok().as_deref(),
        std::fs::read_to_string("/etc/timezone").ok().as_deref(),
    )
}

/// The first source that names a known IANA zone, or `UTC`.
fn resolve_timezone(
    tz_env: Option<&str>,
    localtime_link: Option<&std::path::Path>,
    etc_timezone: Option<&str>,
) -> String {
    // `TZ` may be `Europe/Berlin`, `:Europe/Berlin` or a path into zoneinfo.
    let from_env = tz_env.map(|tz| zone_from_path(tz.trim().trim_start_matches(':')));
    let from_link = localtime_link.and_then(|p| p.to_str()).map(zone_from_path);
    let from_file = etc_timezone.and_then(|s| s.lines().next()).map(str::trim);
    [from_env, from_link, from_file]
        .into_iter()
        .flatten()
        .find(|name| TimeZone::get(name).is_ok())
        .filter(|name| !UTC_ALIASES.contains(name))
        .map_or_else(|| "UTC".to_owned(), str::to_owned)
}

/// IANA names of UTC itself, reported as `UTC`.
const UTC_ALIASES: [&str; 7] = [
    "Etc/UTC",
    "Etc/UCT",
    "Etc/Universal",
    "Etc/Zulu",
    "UCT",
    "Universal",
    "Zulu",
];

/// `Europe/Berlin` out of `/usr/share/zoneinfo/Europe/Berlin` (also the
/// `posix/` and `right/` trees); anything else unchanged.
fn zone_from_path(path: &str) -> &str {
    let zone = path.rsplit_once("zoneinfo/").map_or(path, |(_, zone)| zone);
    zone.strip_prefix("posix/")
        .or_else(|| zone.strip_prefix("right/"))
        .unwrap_or(zone)
}

/// The offset of a `Zone` at one instant. It keeps the zone because chrono
/// rebuilds the time zone from an offset.
#[derive(Clone)]
pub struct ZoneOffset {
    zone: Zone,
    fixed: FixedOffset,
}

impl chrono::Offset for ZoneOffset {
    fn fix(&self) -> FixedOffset {
        self.fixed
    }
}

impl fmt::Debug for ZoneOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.fixed)
    }
}

impl fmt::Display for ZoneOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.fixed)
    }
}

impl chrono::TimeZone for Zone {
    type Offset = ZoneOffset;

    fn from_offset(offset: &ZoneOffset) -> Self {
        offset.zone.clone()
    }

    fn offset_from_local_date(&self, local: &NaiveDate) -> MappedLocalTime<ZoneOffset> {
        self.offset_from_local_datetime(&local.and_time(NaiveTime::MIN))
    }

    fn offset_from_local_datetime(&self, local: &NaiveDateTime) -> MappedLocalTime<ZoneOffset> {
        let Some(civil) = to_civil(local) else {
            return MappedLocalTime::None;
        };
        match self.0.to_ambiguous_timestamp(civil).offset() {
            AmbiguousOffset::Unambiguous { offset } => MappedLocalTime::Single(self.offset(offset)),
            // Clocks went back: `before` gives the earlier instant, as chrono expects first.
            AmbiguousOffset::Fold { before, after } => {
                MappedLocalTime::Ambiguous(self.offset(before), self.offset(after))
            }
            AmbiguousOffset::Gap { .. } => MappedLocalTime::None,
        }
    }

    fn offset_from_utc_date(&self, utc: &NaiveDate) -> ZoneOffset {
        self.offset_from_utc_datetime(&utc.and_time(NaiveTime::MIN))
    }

    fn offset_from_utc_datetime(&self, utc: &NaiveDateTime) -> ZoneOffset {
        // Outside jiff's range (years -9999 to 9999) the epoch's offset is used.
        let timestamp = jiff::Timestamp::new(utc.and_utc().timestamp(), 0)
            .unwrap_or(jiff::Timestamp::UNIX_EPOCH);
        self.offset(self.0.to_offset(timestamp))
    }
}

/// Sub-second precision is dropped: no zone changes its offset mid-second.
fn to_civil(local: &NaiveDateTime) -> Option<jiff::civil::DateTime> {
    jiff::civil::DateTime::new(
        i16::try_from(local.year()).ok()?,
        local.month() as i8,
        local.day() as i8,
        local.hour() as i8,
        local.minute() as i8,
        local.second() as i8,
        0,
    )
    .ok()
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveDate, TimeZone, Utc};

    use super::*;
    use std::path::Path;

    #[test]
    fn timezone_comes_from_tz_then_localtime_then_etc_timezone() {
        let link = Path::new("../usr/share/zoneinfo/America/New_York");
        assert_eq!(
            resolve_timezone(Some("Europe/Berlin"), Some(link), Some("Asia/Tokyo\n")),
            "Europe/Berlin"
        );
        assert_eq!(
            resolve_timezone(Some(":/usr/share/zoneinfo/Europe/Paris"), None, None),
            "Europe/Paris"
        );
        // A POSIX rule or an unknown name is skipped.
        assert_eq!(
            resolve_timezone(Some("CET-1CEST"), Some(link), None),
            "America/New_York"
        );
        assert_eq!(
            resolve_timezone(
                None,
                Some(Path::new("/usr/share/zoneinfo/posix/Asia/Tehran")),
                None
            ),
            "Asia/Tehran"
        );
        assert_eq!(
            resolve_timezone(None, Some(Path::new("/etc/foo")), Some("Asia/Tokyo\n")),
            "Asia/Tokyo"
        );
        assert_eq!(resolve_timezone(None, None, Some("nowhere\n")), "UTC");
        assert_eq!(resolve_timezone(None, None, None), "UTC");
        for alias in UTC_ALIASES {
            assert_eq!(resolve_timezone(Some(alias), None, None), "UTC", "{alias}");
        }
        assert_eq!(
            resolve_timezone(None, Some(Path::new("/usr/share/zoneinfo/Etc/UTC")), None),
            "UTC"
        );
    }

    #[test]
    fn host_zone_name_is_a_known_zone() {
        assert!(jiff::tz::TimeZone::get(&host_zone_name()).is_ok());
    }

    fn at(y: i32, m: u32, d: u32, h: u32, min: u32) -> NaiveDateTime {
        NaiveDate::from_ymd_opt(y, m, d)
            .unwrap()
            .and_hms_opt(h, min, 0)
            .unwrap()
    }

    #[test]
    fn offsets_follow_daylight_saving_time() {
        let ny = Zone::get("America/New_York").unwrap();
        let summer = Utc
            .from_utc_datetime(&at(2026, 7, 1, 12, 0))
            .with_timezone(&ny);
        let winter = Utc
            .from_utc_datetime(&at(2026, 1, 1, 12, 0))
            .with_timezone(&ny);
        assert_eq!(summer.offset().to_string(), "-04:00");
        assert_eq!(winter.offset().to_string(), "-05:00");
    }

    #[test]
    fn a_skipped_local_time_has_no_offset_and_a_repeated_one_has_two() {
        let ny = Zone::get("America/New_York").unwrap();
        assert!(matches!(
            ny.from_local_datetime(&at(2026, 3, 8, 2, 30)),
            MappedLocalTime::None
        ));
        let MappedLocalTime::Ambiguous(earlier, later) =
            ny.from_local_datetime(&at(2026, 11, 1, 1, 30))
        else {
            panic!("01:30 on the fall-back day must be ambiguous");
        };
        assert!(earlier < later);
        assert_eq!(
            earlier.with_timezone(&Utc).to_string(),
            "2026-11-01 05:30:00 UTC"
        );
    }

    #[test]
    fn unknown_names_are_refused() {
        assert!(Zone::get("Not/A/Timezone").is_none());
        assert_eq!(Zone::get("Asia/Tehran").unwrap().name(), "Asia/Tehran");
    }

    #[tokio::test]
    async fn a_cron_job_runs_at_local_time_in_its_zone() {
        let mut scheduler = tokio_cron_scheduler::JobScheduler::new().await.unwrap();
        let tehran = Zone::get("Asia/Tehran").unwrap();
        let job = tokio_cron_scheduler::Job::new_tz("0 0 2 * * *", tehran, |_, _| {}).unwrap();
        let id = scheduler.add(job).await.unwrap();
        let next = scheduler.next_tick_for_job(id).await.unwrap().unwrap();
        // 02:00 in Tehran (UTC+03:30, no DST) is 22:30 UTC.
        assert_eq!(next.format("%H:%M").to_string(), "22:30");
        scheduler.shutdown().await.unwrap();
    }
}
