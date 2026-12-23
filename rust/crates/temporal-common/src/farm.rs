//! FarmHash with the functions the server persists or shares between hosts. `tests/reference.rs`
//! compares them with the Go module over random keys.
//!
//! The `farmhash` crate reads the bytes of keys of up to four bytes as unsigned, unlike Go and the
//! C++ library where `char` is signed. That matters for short keys that are not ASCII, so those are
//! hashed here.

pub use farmhash::fingerprint64;

const C1: u32 = 0xcc9e_2d51;
const C2: u32 = 0x1b87_3593;

/// Go's `Fingerprint32`.
pub fn fingerprint32(key: &[u8]) -> u32 {
    if key.len() <= 4 {
        return short(key);
    }
    farmhash::fingerprint32(key)
}

/// Go's `Hash32`, which has the same results.
pub fn hash32(key: &[u8]) -> u32 {
    fingerprint32(key)
}

fn short(key: &[u8]) -> u32 {
    let mut b = 0_u32;
    let mut c = 9_u32;
    for byte in key {
        b = b
            .wrapping_mul(C1)
            .wrapping_add_signed(i32::from(byte.cast_signed()));
        c ^= b;
    }
    mix(murmur(b, murmur(key.len() as u32, c)))
}

fn murmur(a: u32, h: u32) -> u32 {
    let a = a.wrapping_mul(C1).rotate_right(17).wrapping_mul(C2);
    (h ^ a)
        .rotate_right(19)
        .wrapping_mul(5)
        .wrapping_add(0xe654_6b64)
}

fn mix(mut h: u32) -> u32 {
    h ^= h >> 16;
    h = h.wrapping_mul(0x85eb_ca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2_ae35);
    h ^ (h >> 16)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Values from the Go module.
    #[test]
    fn short_keys_have_signed_bytes() {
        assert_eq!(fingerprint32(&[0xad]), 450_642_025);
        assert_eq!(fingerprint32(&[0xff]), 495_582_926);
        // The crate is right about these.
        for key in ["", "a", "ab", "abc", "abcd"] {
            let key = key.as_bytes();
            assert_eq!(fingerprint32(key), farmhash::fingerprint32(key));
        }
    }
}
