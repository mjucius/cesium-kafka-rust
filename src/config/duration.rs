//! ISO-8601 durations as `java.time.Duration` reads them: days, hours, minutes and seconds.

/// Parses to whole milliseconds, dropping any finer part.
pub fn parse_ms(text: &str) -> Option<i64> {
    let text = text.trim();
    let (negative, rest) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let rest = rest.strip_prefix(['P', 'p'])?;
    let (days, time) = match rest.find(['T', 't']) {
        Some(at) => (&rest[..at], Some(&rest[at + 1..])),
        None => (rest, None),
    };
    if time == Some("") || (days.is_empty() && time.is_none()) {
        return None;
    }
    let mut nanos = component(&mut { days }, 'D', 86_400, days)?;
    if let Some(mut t) = time {
        for (unit, seconds) in [('H', 3_600), ('M', 60), ('S', 1)] {
            let whole = t;
            nanos = nanos.checked_add(component(&mut t, unit, seconds, whole)?)?;
        }
        if !t.is_empty() {
            return None;
        }
    }
    let nanos = if negative { -nanos } else { nanos };
    i64::try_from(nanos.div_euclid(1_000_000)).ok()
}

/// Reads `<number><unit>` off the front of `text` if that is the next unit there.
fn component(text: &mut &str, unit: char, seconds: i128, whole: &str) -> Option<i128> {
    let Some(at) = text.find(|c: char| c.is_ascii_alphabetic()) else {
        return text.is_empty().then_some(0);
    };
    if !text[at..].starts_with([unit, unit.to_ascii_lowercase()]) {
        return if unit == 'D' { None } else { Some(0) };
    }
    let number = &text[..at];
    *text = &text[at + 1..];
    if unit == 'D' && whole.len() != at + 1 {
        return None;
    }
    let (negative, digits) = match number.as_bytes().first()? {
        b'-' => (true, &number[1..]),
        b'+' => (false, &number[1..]),
        _ => (false, number),
    };
    let (int, frac) = match digits.split_once(['.', ',']) {
        Some((i, f)) if unit == 'S' && f.len() <= 9 && f.bytes().all(|b| b.is_ascii_digit()) => (i, f),
        Some(_) => return None,
        None => (digits, ""),
    };
    if int.is_empty() || int.len() > 18 || !int.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let frac: i128 = format!("{frac:0<9}").parse().ok()?;
    let nanos = int.parse::<i128>().ok()? * seconds * 1_000_000_000 + frac;
    Some(if negative { -nanos } else { nanos })
}

#[cfg(test)]
mod tests {
    use super::parse_ms;

    #[test]
    fn accepts_what_java_accepts() {
        for (text, ms) in [
            ("PT30S", 30_000),
            ("PT1M", 60_000),
            ("P1D", 86_400_000),
            ("P1DT2H3M4.5S", 93_784_500),
            ("PT0.05S", 50),
            ("PT0.001S", 1),
            ("PT0.0009S", 0),
            ("pt90m", 5_400_000),
            ("PT-6H+3M", -21_420_000),
            ("-PT1S", -1_000),
            (" PT5S ", 5_000),
        ] {
            assert_eq!(parse_ms(text), Some(ms), "{text}");
        }
    }

    #[test]
    fn rejects_everything_else() {
        for text in [
            "", "P", "PT", "30s", "30000", "P1DT", "P1Y", "P1W", "PT1.5M", "PT1S1M", "P1D2D", "PTS", "PT1", "P1H",
            "PT99999999999999999999S", "PT1.0000000001S", "é", "Pé",
        ] {
            assert_eq!(parse_ms(text), None, "{text}");
        }
    }
}
