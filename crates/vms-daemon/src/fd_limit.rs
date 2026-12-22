//! Raises the soft open-file limit at startup: 64 cameras with 4 viewers each
//! need about 1043 fds, past the usual soft limit of 1024.

/// The soft limit the daemon asks for, capped by the hard limit.
pub const WANTED: u64 = 65536;

/// Raises the soft `RLIMIT_NOFILE` towards [`WANTED`], never above the hard
/// limit and never lower than it already is. Returns the (old, new) soft limit.
pub fn raise() -> std::io::Result<(u64, u64)> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes only into the struct we pass.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let old: u64 = limit.rlim_cur;
    let new = target(old, limit.rlim_max);
    if new > old {
        limit.rlim_cur = new;
        // SAFETY: setrlimit only reads the struct we pass.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok((old, new))
}

fn target(soft: u64, hard: u64) -> u64 {
    soft.max(WANTED.min(hard))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_soft_limit_rises_to_the_wanted_value_within_the_hard_limit() {
        assert_eq!(target(1024, 524_288), WANTED);
        assert_eq!(target(1024, 4096), 4096);
        assert_eq!(target(1_048_576, 1_048_576), 1_048_576);
        assert_eq!(target(1024, 1024), 1024);
    }

    #[test]
    fn raising_leaves_the_soft_limit_at_least_where_it_was() {
        let (old, new) = raise().unwrap();
        assert!(new >= old);
    }
}
