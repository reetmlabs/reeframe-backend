//! Slows down password guessing: too many failed sign-ins lock the user name,
//! and separately the client address, for a while.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Failures counted within this window, and how long a lock lasts.
const WINDOW: Duration = Duration::from_secs(15 * 60);
/// Failed sign-ins for one user name before it is locked.
const USER_LIMIT: u32 = 5;
/// Failed sign-ins from one address, for any user names, before it is locked.
const ADDR_LIMIT: u32 = 20;
/// Entries kept before old ones are dropped.
const MAX_ENTRIES: usize = 10_000;

#[derive(Clone, Copy)]
struct Failures {
    count: u32,
    first: Instant,
    locked_until: Option<Instant>,
}

#[derive(Default)]
pub struct LoginThrottle {
    users: Mutex<HashMap<String, Failures>>,
    addrs: Mutex<HashMap<String, Failures>>,
}

impl LoginThrottle {
    /// How long until `username` from `addr` may try again, if locked.
    pub fn locked(&self, username: &str, addr: Option<&str>) -> Option<Duration> {
        let now = Instant::now();
        let user = remaining(&self.users, &key(username), now);
        let addr = addr.and_then(|a| remaining(&self.addrs, a, now));
        user.max(addr)
    }

    /// Counts a failed sign-in.
    pub fn failed(&self, username: &str, addr: Option<&str>) {
        let now = Instant::now();
        record(&self.users, key(username), USER_LIMIT, now);
        if let Some(addr) = addr {
            record(&self.addrs, addr.to_string(), ADDR_LIMIT, now);
        }
    }

    /// Forgets the user name's failures after a successful sign-in.
    pub fn succeeded(&self, username: &str) {
        self.users.lock().unwrap().remove(&key(username));
    }
}

fn key(username: &str) -> String {
    username.trim().to_lowercase()
}

fn remaining(map: &Mutex<HashMap<String, Failures>>, key: &str, now: Instant) -> Option<Duration> {
    let until = map.lock().unwrap().get(key)?.locked_until?;
    until.checked_duration_since(now).filter(|d| !d.is_zero())
}

fn record(map: &Mutex<HashMap<String, Failures>>, key: String, limit: u32, now: Instant) {
    let mut map = map.lock().unwrap();
    if map.len() >= MAX_ENTRIES {
        map.retain(|_, f| {
            now.duration_since(f.first) < WINDOW || f.locked_until.is_some_and(|u| u > now)
        });
    }
    let entry = map.entry(key).or_insert(Failures {
        count: 0,
        first: now,
        locked_until: None,
    });
    let lock_over = entry.locked_until.is_some_and(|u| u <= now);
    if lock_over || (entry.locked_until.is_none() && now.duration_since(entry.first) >= WINDOW) {
        *entry = Failures {
            count: 0,
            first: now,
            locked_until: None,
        };
    }
    entry.count += 1;
    if entry.count >= limit && entry.locked_until.is_none() {
        entry.locked_until = Some(now + WINDOW);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_user_name_locks_after_five_failures_whatever_its_case() {
        let t = LoginThrottle::default();
        for _ in 0..USER_LIMIT - 1 {
            t.failed("Admin", Some("10.0.0.1"));
            assert!(t.locked("admin", Some("10.0.0.2")).is_none());
        }
        t.failed("admin ", Some("10.0.0.3"));
        let left = t.locked("ADMIN", Some("10.0.0.4")).unwrap();
        assert!(left > WINDOW - Duration::from_secs(5));
        assert!(t.locked("other", Some("10.0.0.4")).is_none());
    }

    #[test]
    fn an_address_locks_after_twenty_failures_across_user_names() {
        let t = LoginThrottle::default();
        for i in 0..ADDR_LIMIT {
            t.failed(&format!("user{i}"), Some("10.0.0.9"));
        }
        assert!(t.locked("fresh", Some("10.0.0.9")).is_some());
        assert!(t.locked("fresh", Some("10.0.0.8")).is_none());
    }

    #[test]
    fn a_successful_sign_in_clears_the_user_count() {
        let t = LoginThrottle::default();
        for _ in 0..USER_LIMIT - 1 {
            t.failed("admin", None);
        }
        t.succeeded("admin");
        t.failed("admin", None);
        assert!(t.locked("admin", None).is_none());
    }
}
