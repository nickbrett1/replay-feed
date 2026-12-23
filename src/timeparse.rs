//! Minimal UTC timestamp parsing (no extra dependencies).
//!
//! Accepts ISO-8601 / RFC 3339 style UTC timestamps:
//! - `YYYY-MM-DD`
//! - `YYYY-MM-DDTHH:MM[:SS[.fraction]]` with an optional `Z` or `±HH:MM`
//!   offset (no suffix means UTC).
//!
//! Returns nanoseconds since the Unix epoch.

fn is_leap_year(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(y) => 29,
        2 => 28,
        _ => 0,
    }
}

/// Days since 1970-01-01 for a proleptic Gregorian date (Howard Hinnant).
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if m > 2 { m as i64 - 3 } else { m as i64 + 9 };
    let doy = (153 * mp + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn parse_digits(bytes: &[u8], range: std::ops::Range<usize>, what: &str) -> Result<u32, String> {
    if range.end > bytes.len() || bytes[range.clone()].iter().any(|b| !b.is_ascii_digit()) {
        return Err(format!("invalid {what}"));
    }
    let s = std::str::from_utf8(&bytes[range]).map_err(|_| format!("invalid {what}"))?;
    s.parse::<u32>().map_err(|_| format!("invalid {what}"))
}

/// Parse an ISO-8601 UTC timestamp into Unix nanoseconds.
pub fn parse_utc_ns(raw: &str) -> Result<u64, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("timestamp is empty".to_string());
    }
    // Split off a trailing timezone designator, if any.
    let (body, offset_secs): (&str, i64) =
        if let Some(stripped) = s.strip_suffix('Z').or_else(|| s.strip_suffix('z')) {
            (stripped, 0)
        } else if let Some(idx) = s
            .char_indices()
            .skip(10)
            .find(|&(_, c)| c == '+' || c == '-')
            .map(|(i, _)| i)
        {
            let (b, tz) = s.split_at(idx);
            let tz_bytes = tz.as_bytes();
            if tz_bytes.len() != 6 || tz_bytes[3] != b':' {
                return Err("timezone offset must be ±HH:MM".to_string());
            }
            let sign = if tz_bytes[0] == b'+' { 1 } else { -1 };
            let hh = parse_digits(tz_bytes, 1..3, "timezone hour")?;
            let mm = parse_digits(tz_bytes, 4..6, "timezone minute")?;
            if hh > 23 || mm > 59 {
                return Err("timezone offset out of range".to_string());
            }
            (b, sign * (hh as i64 * 3600 + mm as i64 * 60))
        } else {
            (s, 0)
        };

    // Date and optional time separated by T/t/space.
    let (date_part, time_part) = match body.find(['T', 't', ' ']) {
        Some(idx) => (&body[..idx], Some(&body[idx + 1..])),
        None => (body, None),
    };
    let db = date_part.as_bytes();
    if db.len() != 10 || db[4] != b'-' || db[7] != b'-' {
        return Err("expected YYYY-MM-DD[THH:MM[:SS[.frac]]][Z|±HH:MM]".to_string());
    }
    let year = parse_digits(db, 0..4, "year")? as i64;
    let month = parse_digits(db, 5..7, "month")?;
    let day = parse_digits(db, 8..10, "day")?;
    if !(1..=12).contains(&month) {
        return Err("month must be 01-12".to_string());
    }
    let dim = days_in_month(year, month);
    if day == 0 || day > dim {
        return Err(format!("day must be 01-{dim:02} for that month"));
    }

    let (mut hour, mut minute, mut second, mut frac_ns) = (0u32, 0u32, 0u32, 0u32);
    if let Some(t) = time_part {
        let tb = t.as_bytes();
        if tb.len() < 5 || tb[2] != b':' {
            return Err("time must be HH:MM[:SS[.frac]]".to_string());
        }
        hour = parse_digits(tb, 0..2, "hour")?;
        minute = parse_digits(tb, 3..5, "minute")?;
        if tb.len() > 5 {
            if tb[5] != b':' {
                return Err("time must be HH:MM[:SS[.frac]]".to_string());
            }
            second = parse_digits(tb, 6..8, "second")?;
            if tb.len() > 8 {
                if tb[8] != b'.' {
                    return Err("fractional seconds must start with '.'".to_string());
                }
                let digits = &tb[9..];
                if digits.is_empty()
                    || digits.len() > 9
                    || digits.iter().any(|b| !b.is_ascii_digit())
                {
                    return Err("fractional seconds must be 1-9 digits".to_string());
                }
                let mut ns = 0u32;
                for &b in digits {
                    ns = ns * 10 + (b - b'0') as u32;
                }
                for _ in digits.len()..9 {
                    ns *= 10;
                }
                frac_ns = ns;
            }
        }
        if hour > 23 || minute > 59 || second > 59 {
            return Err("time of day out of range".to_string());
        }
    }

    let days = days_from_civil(year, month, day);
    let secs = days
        .checked_mul(86_400)
        .and_then(|v| v.checked_add(hour as i64 * 3600 + minute as i64 * 60 + second as i64))
        .and_then(|v| v.checked_sub(offset_secs))
        .ok_or_else(|| "timestamp out of range".to_string())?;
    if secs < 0 {
        return Err("timestamp is before the Unix epoch".to_string());
    }
    (secs as u64)
        .checked_mul(1_000_000_000)
        .and_then(|v| v.checked_add(frac_ns as u64))
        .ok_or_else(|| "timestamp out of range".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_common_utc_forms() {
        assert_eq!(parse_utc_ns("1970-01-01").unwrap(), 0);
        assert_eq!(parse_utc_ns("1970-01-01T00:00:01Z").unwrap(), 1_000_000_000);
        assert_eq!(
            parse_utc_ns("2024-08-05T13:30:00.123Z").unwrap(),
            1_722_864_600_123_000_000
        );
        // Offset form is converted to UTC.
        assert_eq!(
            parse_utc_ns("2024-08-05T15:30:00+02:00").unwrap(),
            parse_utc_ns("2024-08-05T13:30:00Z").unwrap()
        );
        // Date-only and time-without-seconds agree at midnight.
        assert_eq!(
            parse_utc_ns("2024-08-05").unwrap(),
            parse_utc_ns("2024-08-05T00:00Z").unwrap()
        );
    }

    #[test]
    fn rejects_invalid_timestamps() {
        assert!(parse_utc_ns("").is_err());
        assert!(parse_utc_ns("2024-02-30").is_err());
        assert!(parse_utc_ns("2024-13-01").is_err());
        assert!(parse_utc_ns("2024-08-05T24:00:00Z").is_err());
        assert!(parse_utc_ns("1969-12-31T23:59:59Z").is_err());
        assert!(parse_utc_ns("not-a-date").is_err());
    }
}
