//! An 8-bit floating point encoding with 12 mantissa values per exponent. Port of
//! `go/common/number/compact8.go`.

const OFFSET: u32 = 4;

pub const fn decode(b: u8) -> i64 {
    let (e, m) = ((b / 12) as u32, (b % 12) as i64);
    if e == 0 {
        m << (OFFSET + 1)
    } else {
        (12 + m) << (e + OFFSET)
    }
}

/// The nearest code of a value that is not greater. `temporal-matching` has a faster one.
#[cfg(test)]
pub fn encode(value: i64) -> u8 {
    (0..=u8::MAX)
        .rev()
        .find(|code| decode(*code) <= value)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_values() {
        for (code, value) in [
            (0, 0),
            (1, 32),
            (2, 64),
            (11, 352),
            (12, 384),
            (23, 736),
            (24, 768),
            (35, 1472),
            (255, 503_316_480),
        ] {
            assert_eq!(decode(code), value, "code {code}");
            assert_eq!(encode(value), code, "value {value}");
        }
    }
}
