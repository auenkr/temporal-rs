//! FarmHash with the functions the server persists or shares between hosts, ported from
//! dgryski/go-farm. `tests/reference.rs` compares them with the Go module.
//!
//! The crate `farmhash` 1.1.5 is no replacement: it reads short keys as unsigned bytes in
//! `fingerprint32`, returns other values than Go from `fingerprint64` for keys of 128, 192, 256, ...
//! bytes, and overflows without wrapping, which panics in debug builds.

const K0: u64 = 0xc3a5_c85c_97cb_3127;
const K1: u64 = 0xb492_b66f_be98_f273;
const K2: u64 = 0x9ae1_6a3b_2f90_404f;
const C1: u32 = 0xcc9e_2d51;
const C2: u32 = 0x1b87_3593;

fn read32(s: &[u8], at: usize) -> u32 {
    let mut bytes = [0; 4];
    bytes.copy_from_slice(&s[at..at + 4]);
    u32::from_le_bytes(bytes)
}

fn read64(s: &[u8], at: usize) -> u64 {
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&s[at..at + 8]);
    u64::from_le_bytes(bytes)
}

fn fmix(mut h: u32) -> u32 {
    h ^= h >> 16;
    h = h.wrapping_mul(0x85eb_ca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2_ae35);
    h ^ (h >> 16)
}

fn mix5(h: u32) -> u32 {
    h.wrapping_mul(5).wrapping_add(0xe654_6b64)
}

fn mur(a: u32, h: u32) -> u32 {
    let a = a.wrapping_mul(C1).rotate_right(17).wrapping_mul(C2);
    mix5((h ^ a).rotate_right(19))
}

fn hash32_len_0_to_4(s: &[u8]) -> u32 {
    let mut b = 0u32;
    let mut c = 9u32;
    for &byte in s {
        // Bytes are signed here.
        b = b
            .wrapping_mul(C1)
            .wrapping_add(i32::from(byte as i8) as u32);
        c ^= b;
    }
    fmix(mur(b, mur(s.len() as u32, c)))
}

fn hash32_len_5_to_12(s: &[u8]) -> u32 {
    let len = s.len();
    let a = (len as u32).wrapping_add(read32(s, 0));
    let d = len as u32 * 5;
    let b = d.wrapping_add(read32(s, len - 4));
    let c = 9u32.wrapping_add(read32(s, (len >> 1) & 4));
    fmix(mur(c, mur(b, mur(a, d))))
}

fn hash32_len_13_to_24(s: &[u8]) -> u32 {
    let len = s.len();
    let a = read32(s, (len >> 1) - 4);
    let b = read32(s, 4);
    let c = read32(s, len - 8);
    let d = read32(s, len >> 1);
    let e = read32(s, 0);
    let f = read32(s, len - 4);
    let h = d.wrapping_mul(C1).wrapping_add(len as u32);
    let a = a.rotate_right(12).wrapping_add(f);
    let h = mur(c, h).wrapping_add(a);
    let a = a.rotate_right(3).wrapping_add(c);
    let h = mur(e, h).wrapping_add(a);
    let a = a.wrapping_add(f).rotate_right(12).wrapping_add(d);
    let h = mur(b, h).wrapping_add(a);
    fmix(h)
}

/// `Fingerprint32`, the mk variant.
pub fn fingerprint32(mut s: &[u8]) -> u32 {
    let len = s.len();
    match len {
        0..=4 => return hash32_len_0_to_4(s),
        5..=12 => return hash32_len_5_to_12(s),
        13..=24 => return hash32_len_13_to_24(s),
        _ => {}
    }
    let tail = |back| {
        read32(s, len - back)
            .wrapping_mul(C1)
            .rotate_right(17)
            .wrapping_mul(C2)
    };
    let step = |h: u32, a: u32| mix5((h ^ a).rotate_right(19));
    let mut h = step(step(len as u32, tail(4)), tail(16));
    let seed = C1.wrapping_mul(len as u32);
    let mut g = step(step(seed, tail(8)), tail(12));
    let mut f = seed
        .wrapping_add(tail(20))
        .rotate_right(19)
        .wrapping_add(113);
    while s.len() > 20 {
        let [a, b, c, d, e] = [0, 4, 8, 12, 16].map(|at| read32(s, at));
        h = h.wrapping_add(a);
        g = g.wrapping_add(b);
        f = f.wrapping_add(c);
        h = mur(d, h).wrapping_add(e);
        g = mur(c, g).wrapping_add(a);
        f = mur(b.wrapping_add(e.wrapping_mul(C1)), f).wrapping_add(d);
        f = f.wrapping_add(g);
        g = g.wrapping_add(f);
        s = &s[20..];
    }
    let squeeze = |x: u32| {
        x.rotate_right(11)
            .wrapping_mul(C1)
            .rotate_right(17)
            .wrapping_mul(C1)
    };
    g = squeeze(g);
    f = squeeze(f);
    for x in [g, f] {
        h = mix5(h.wrapping_add(x).rotate_right(19))
            .rotate_right(17)
            .wrapping_mul(C1);
    }
    h
}

fn shift_mix(value: u64) -> u64 {
    value ^ (value >> 47)
}

fn hash_len_16(u: u64, v: u64, mul: u64) -> u64 {
    let a = shift_mix((u ^ v).wrapping_mul(mul));
    shift_mix((v ^ a).wrapping_mul(mul)).wrapping_mul(mul)
}

fn hash_len_0_to_16(s: &[u8]) -> u64 {
    let len = s.len();
    let mul = K2.wrapping_add(len as u64 * 2);
    if len >= 8 {
        let a = read64(s, 0).wrapping_add(K2);
        let b = read64(s, len - 8);
        let c = b.rotate_right(37).wrapping_mul(mul).wrapping_add(a);
        let d = a.rotate_right(25).wrapping_add(b).wrapping_mul(mul);
        return hash_len_16(c, d, mul);
    }
    if len >= 4 {
        let a = u64::from(read32(s, 0));
        let b = u64::from(read32(s, len - 4));
        return hash_len_16(len as u64 + (a << 3), b, mul);
    }
    if len > 0 {
        let y = u32::from(s[0]) + (u32::from(s[len >> 1]) << 8);
        let z = len as u32 + (u32::from(s[len - 1]) << 2);
        let mixed = u64::from(y).wrapping_mul(K2) ^ u64::from(z).wrapping_mul(K0);
        return shift_mix(mixed).wrapping_mul(K2);
    }
    K2
}

/// The mixing shared by the 17..=32 byte hash and both halves of the 33..=64 byte hash.
fn mix_abcd(a: u64, b: u64, c: u64, d: u64, k: u64) -> (u64, u64) {
    (
        a.wrapping_add(b)
            .rotate_right(43)
            .wrapping_add(c.rotate_right(30))
            .wrapping_add(d),
        a.wrapping_add(b.wrapping_add(k).rotate_right(18))
            .wrapping_add(c),
    )
}

fn hash_len_17_to_32(s: &[u8]) -> u64 {
    let len = s.len();
    let mul = K2.wrapping_add(len as u64 * 2);
    let a = read64(s, 0).wrapping_mul(K1);
    let b = read64(s, 8);
    let c = read64(s, len - 8).wrapping_mul(mul);
    let d = read64(s, len - 16).wrapping_mul(K2);
    let (u, v) = mix_abcd(a, b, c, d, K2);
    hash_len_16(u, v, mul)
}

fn hash_len_33_to_64(s: &[u8]) -> u64 {
    let len = s.len();
    let mul = K2.wrapping_add(len as u64 * 2);
    let a = read64(s, 0).wrapping_mul(K2);
    let b = read64(s, 8);
    let c = read64(s, len - 8).wrapping_mul(mul);
    let d = read64(s, len - 16).wrapping_mul(K2);
    let (y, v) = mix_abcd(a, b, c, d, K2);
    let z = hash_len_16(y, v, mul);
    let e = read64(s, 16).wrapping_mul(mul);
    let f = read64(s, 24);
    let g = y.wrapping_add(read64(s, len - 32)).wrapping_mul(mul);
    let h = z.wrapping_add(read64(s, len - 24)).wrapping_mul(mul);
    let (u, v) = mix_abcd(e, f, g, h, a);
    hash_len_16(u, v, mul)
}

fn weak_hash_len_32(s: &[u8], a: u64, b: u64) -> (u64, u64) {
    let [w, x, y, z] = [0, 8, 16, 24].map(|at| read64(s, at));
    let a = a.wrapping_add(w);
    let b = b.wrapping_add(a).wrapping_add(z).rotate_right(21);
    let c = a;
    let a = a.wrapping_add(x).wrapping_add(y);
    let b = b.wrapping_add(a.rotate_right(44));
    (a.wrapping_add(z), b.wrapping_add(c))
}

/// `Fingerprint64`, the na variant.
pub fn fingerprint64(s: &[u8]) -> u64 {
    let len = s.len();
    match len {
        0..=16 => return hash_len_0_to_16(s),
        17..=32 => return hash_len_17_to_32(s),
        33..=64 => return hash_len_33_to_64(s),
        _ => {}
    }
    const SEED: u64 = 81;
    let mut v = (0u64, 0u64);
    let mut w = (0u64, 0u64);
    let mut x = SEED.wrapping_mul(K2).wrapping_add(read64(s, 0));
    let mut y = SEED.wrapping_mul(K1).wrapping_add(113);
    let mut z = shift_mix(y.wrapping_mul(K2).wrapping_add(113)).wrapping_mul(K2);
    // Whole blocks, leaving 1 to 64 bytes. The last round covers the final 64 bytes, overlapping these.
    for s in s[..(len - 1) / 64 * 64].as_chunks::<64>().0 {
        x = x
            .wrapping_add(y)
            .wrapping_add(v.0)
            .wrapping_add(read64(s, 8))
            .rotate_right(37)
            .wrapping_mul(K1);
        y = y
            .wrapping_add(v.1)
            .wrapping_add(read64(s, 48))
            .rotate_right(42)
            .wrapping_mul(K1);
        x ^= w.1;
        y = y.wrapping_add(v.0).wrapping_add(read64(s, 40));
        z = z.wrapping_add(w.0).rotate_right(33).wrapping_mul(K1);
        v = weak_hash_len_32(s, v.1.wrapping_mul(K1), x.wrapping_add(w.0));
        w = weak_hash_len_32(&s[32..], z.wrapping_add(w.1), y.wrapping_add(read64(s, 16)));
        (x, z) = (z, x);
    }
    let mul = K1.wrapping_add((z & 0xff) << 1);
    let s = &s[len - 64..];
    w.0 = w.0.wrapping_add((len as u64 - 1) & 63);
    v.0 = v.0.wrapping_add(w.0);
    w.0 = w.0.wrapping_add(v.0);
    x = x
        .wrapping_add(y)
        .wrapping_add(v.0)
        .wrapping_add(read64(s, 8))
        .rotate_right(37)
        .wrapping_mul(mul);
    y = y
        .wrapping_add(v.1)
        .wrapping_add(read64(s, 48))
        .rotate_right(42)
        .wrapping_mul(mul);
    x ^= w.1.wrapping_mul(9);
    y = y
        .wrapping_add(v.0.wrapping_mul(9))
        .wrapping_add(read64(s, 40));
    z = z.wrapping_add(w.0).rotate_right(33).wrapping_mul(mul);
    v = weak_hash_len_32(s, v.1.wrapping_mul(mul), x.wrapping_add(w.0));
    w = weak_hash_len_32(&s[32..], z.wrapping_add(w.1), y.wrapping_add(read64(s, 16)));
    (x, z) = (z, x);
    hash_len_16(
        hash_len_16(v.0, w.0, mul)
            .wrapping_add(shift_mix(y).wrapping_mul(K0))
            .wrapping_add(z),
        hash_len_16(v.1, w.1, mul).wrapping_add(x),
        mul,
    )
}

/// `Hash32`, which has the same results as `Fingerprint32`.
pub fn hash32(key: &[u8]) -> u32 {
    fingerprint32(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Values from the Go module.
    #[test]
    fn short_keys_have_signed_bytes() {
        assert_eq!(fingerprint32(&[0xad]), 450_642_025);
        assert_eq!(fingerprint32(&[0xff]), 495_582_926);
        assert_eq!(fingerprint64(&[0xad]), 15_534_775_978_643_156_397);
    }
}
