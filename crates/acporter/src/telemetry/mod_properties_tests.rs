use super::*;
use ephyra::{Config, Source, check};

/// Days from 1970-01-01 for a civil date (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let yoe = (year - era * 400) as u64;
    let mp = (month + 9) % 12;
    let doy = (153 * u64::from(mp) + 2) / 5 + u64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + i64::try_from(doe).expect("day of era fits") - 719_468
}

/// Half the inputs lie in 1970 to 2065, half anywhere in `u64` seconds.
fn seconds(g: &mut Source) -> u64 {
    if g.bool() {
        g.int(0u64..=3_000_000_000)
    } else {
        g.int(0u64..=u64::MAX)
    }
}

/// The civil date and time of a second invert to that same second.
#[test]
fn civil_time_inverts_to_the_same_second() {
    let report = check(&Config::default().tests(300), seconds, |secs| {
        let (year, month, day, hour, minute, second) = civil_from_unix(secs);
        assert!((1..=12).contains(&month), "month {month}");
        assert!((1..=31).contains(&day), "day {day}");
        assert!(
            hour < 24 && minute < 60 && second < 60,
            "{hour}:{minute}:{second}"
        );
        let back = i128::from(days_from_civil(year, month, day)) * 86_400
            + i128::from(hour) * 3600
            + i128::from(minute) * 60
            + i128::from(second);
        assert_eq!(back, i128::from(secs));
    });
    report.assert_passed();
}
