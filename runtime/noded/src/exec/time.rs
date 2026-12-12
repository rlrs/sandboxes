//! `datetime.now(timezone.utc).isoformat()`.

use std::time::{SystemTime, UNIX_EPOCH};

use jiff::Timestamp;

/// `2026-10-06T12:00:01.000250+00:00`; the fraction is omitted when the
/// microseconds are zero, and time is floored to the microsecond, as CPython does.
pub fn isoformat(at: SystemTime) -> String {
    let since = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    let ns = (since.as_secs() as i128) * 1_000_000_000 + i128::from(since.subsec_nanos());
    format_utc_ns(ns.min(i128::from(i64::MAX)) as i64)
}

/// Format UTC epoch nanoseconds identically to Python's
/// `datetime.fromtimestamp(ns / 1_000_000_000, tz=timezone.utc).isoformat()`.
pub fn format_utc_ns(ns: i64) -> String {
    let total_us = ns.div_euclid(1_000);
    let secs = total_us.div_euclid(1_000_000);
    let micros = total_us.rem_euclid(1_000_000) as u32;
    let ts = Timestamp::new(secs, 0).unwrap_or(Timestamp::UNIX_EPOCH);
    let base = ts.strftime("%Y-%m-%dT%H:%M:%S");
    if micros == 0 {
        format!("{base}+00:00")
    } else {
        format!("{base}.{micros:06}+00:00")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn formats_like_python() {
        let at = UNIX_EPOCH + Duration::new(1_791_288_001, 250_999);
        assert_eq!(isoformat(at), "2026-10-06T12:00:01.000250+00:00");
        assert_eq!(isoformat(UNIX_EPOCH + Duration::from_secs(951_782_400)), "2000-02-29T00:00:00+00:00");
        assert_eq!(isoformat(UNIX_EPOCH), "1970-01-01T00:00:00+00:00");
    }
}
