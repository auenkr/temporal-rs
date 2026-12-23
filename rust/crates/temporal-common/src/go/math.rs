//! Floating-point functions whose last bit differs between Go and the C library.

/// `math.Frexp`: `f == fraction * 2^exponent` with a fraction in `[0.5, 1)`.
fn frexp(f: f64) -> (f64, i64) {
    if f == 0.0 || !f.is_finite() {
        return (f, 0);
    }
    let (f, shift) = if f.abs() < f64::MIN_POSITIVE {
        (f * (1u64 << 52) as f64, 52)
    } else {
        (f, 0)
    };
    let bits = f.to_bits();
    let exponent = ((bits >> 52) & 0x7ff) as i64 - 1022;
    let fraction = f64::from_bits((bits & !(0x7ff << 52)) | (1022 << 52));
    (fraction, exponent - shift)
}

/// `math.Ldexp`: `fraction * 2^exponent`.
fn ldexp(mut fraction: f64, mut exponent: i64) -> f64 {
    let power = |e: i64| f64::from_bits(((e + 1023) as u64) << 52);
    exponent = exponent.clamp(-5000, 5000);
    while exponent > 1023 {
        fraction *= power(1023);
        exponent -= 1023;
    }
    while exponent < -1022 {
        // Stay clear of subnormal intermediate results.
        fraction *= power(-969);
        exponent += 969;
    }
    fraction * power(exponent)
}

/// `math.Pow` for whole exponents.
pub fn powi(x: f64, y: i64) -> f64 {
    if y == 0 || x == 1.0 {
        return 1.0;
    }
    if y == 1 || x.is_nan() {
        return x;
    }
    if x == 0.0 || x.is_infinite() {
        return x.powf(y as f64);
    }
    let mut result = 1.0;
    let mut result_exponent = 0i64;
    let (mut fraction, mut exponent) = frexp(x);
    let mut i = y.unsigned_abs();
    while i != 0 {
        if !(-(1 << 12)..=1 << 12).contains(&exponent) {
            // Overflow or underflow in either case.
            result_exponent += exponent;
            break;
        }
        if i & 1 == 1 {
            result *= fraction;
            result_exponent += exponent;
        }
        fraction *= fraction;
        exponent <<= 1;
        if fraction < 0.5 {
            fraction += fraction;
            exponent -= 1;
        }
        i >>= 1;
    }
    if y < 0 {
        result = 1.0 / result;
        result_exponent = -result_exponent;
    }
    ldexp(result, result_exponent)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn powers() {
        assert_eq!(powi(2.0, 10), 1024.0);
        assert_eq!(powi(2.0, -2), 0.25);
        assert_eq!(powi(-3.0, 3), -27.0);
        assert_eq!(powi(1.5, 2), 2.25);
        assert_eq!(powi(2.0, 5000), f64::INFINITY);
        assert_eq!(powi(2.0, -5000), 0.0);
        assert_eq!(powi(10.0, 22), 1e22);
    }
}
