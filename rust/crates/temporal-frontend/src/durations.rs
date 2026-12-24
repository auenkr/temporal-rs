//! `CheckValid` of Go's `durationpb`.

use prost_types::Duration;

/// Why the duration is invalid. Go randomly separates the words of these messages with one or two
/// spaces.
pub fn check_valid(duration: &Duration) -> Result<(), String> {
    const MAX_SECONDS: i64 = 315_576_000_000;

    let (seconds, nanos) = (duration.seconds, duration.nanos);
    let problem = if seconds < -MAX_SECONDS {
        "exceeds -10000 years"
    } else if seconds > MAX_SECONDS {
        "exceeds +10000 years"
    } else if !(-999_999_999..=999_999_999).contains(&nanos) {
        "has out-of-range nanos"
    } else if (seconds > 0 && nanos < 0) || (seconds < 0 && nanos > 0) {
        "has seconds and nanos with different signs"
    } else {
        return Ok(());
    };
    let mut fields = Vec::new();
    if seconds != 0 {
        fields.push(format!("seconds:{seconds}"));
    }
    if nanos != 0 {
        fields.push(format!("nanos:{nanos}"));
    }
    let fields = fields.join(" ");
    Err(format!("proto: duration ({fields}) {problem}"))
}
