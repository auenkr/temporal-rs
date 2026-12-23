//! An 8-bit floating point encoding with 12 mantissa values per exponent, used for the partition
//! statistics that nodes exchange. Port of `go/common/number/compact8.go`.

const OFFSET: u32 = 4;

pub fn decode(b: u8) -> i64 {
    let (e, m) = (u32::from(b / 12), i64::from(b % 12));
    if e == 0 {
        m << (OFFSET + 1)
    } else {
        (12 + m) << (e + OFFSET)
    }
}

/// Rounds down to the nearest representable value. Values out of range go to 0 or 255.
pub fn encode(value: i64) -> u8 {
    if value <= 0 {
        return 0;
    }
    let value = value as u64;
    // Find the shift that brings the significand into 12..=23.
    let mut shift = (64 - value.leading_zeros()).saturating_sub(5);
    if value >> shift >= 24 {
        shift += 1;
    }
    if shift > OFFSET {
        let code = u64::from(shift - OFFSET) * 12 + (value >> shift) - 12;
        u8::try_from(code).unwrap_or(u8::MAX)
    } else {
        (value >> (OFFSET + 1)).min(11) as u8
    }
}

/// Encodes `value`, but keeps `previous` unless the new code is clearly closer, so that a value
/// moving around a boundary does not make the code alternate.
pub fn update(value: i64, previous: u8) -> u8 {
    let code = encode(value);
    if code == previous {
        return previous;
    }
    let new_distance = value - decode(code);
    let old_distance = decode(previous).wrapping_sub(value).wrapping_abs();
    let e = u32::from(previous / 12).min(u32::from(code / 12)).max(1);
    let margin = 1_i64 << (e + OFFSET - 1);
    if new_distance < old_distance.wrapping_sub(margin) {
        code
    } else {
        previous
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_known_values() {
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
        }
    }

    #[test]
    fn encode_known_values() {
        for (value, code) in [
            (0, 0),
            (-1, 0),
            (31, 0),
            (32, 1),
            (50, 1),
            (64, 2),
            (384, 12),
            (400, 12),
            (415, 12),
            (768, 24),
            (1_000_000_000_000_000, 255),
            (i64::MAX, 255),
        ] {
            assert_eq!(encode(value), code, "value {value}");
        }
    }

    #[test]
    fn round_trip_and_increasing() {
        let mut previous = -1;
        for code in 0..=255 {
            let value = decode(code);
            assert_eq!(encode(value), code);
            assert!(value > previous);
            previous = value;
        }
    }

    #[test]
    fn rounds_down() {
        for code in 0..255 {
            let (low, high) = (decode(code), decode(code + 1));
            assert_eq!(encode(low + (high - low) / 2), code);
        }
    }

    #[test]
    fn update_same_bucket() {
        let code = encode(768);
        for value in [768, 800, 831] {
            assert_eq!(update(value, code), code);
        }
    }

    #[test]
    fn update_hysteresis() {
        let (high, low) = (encode(768), encode(736));
        assert_eq!(update(750, high), high);
        assert_eq!(update(744, high), high);
        assert_eq!(update(743, high), low);
        assert_eq!(update(736, high), low);
        assert_eq!(update(767, low), low);
        assert_eq!(update(750, low), low);
        assert_eq!(update(768, low), high);
    }

    #[test]
    fn update_large_jump_and_zero() {
        assert_eq!(update(100_000, encode(736)), encode(100_000));
        assert_eq!(update(768, 0), encode(768));
        assert_eq!(update(0, encode(768)), 0);
    }
}
