//! grpc-gateway runtime.Bytes tries padded standard and then padded URL base64.
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig, STANDARD};
use base64::{Engine, alphabet};

const CONFIG: GeneralPurposeConfig =
    GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true);
const STD: GeneralPurpose = GeneralPurpose::new(&alphabet::STANDARD, CONFIG);
const URL: GeneralPurpose = GeneralPurpose::new(&alphabet::URL_SAFE, CONFIG);

pub(super) fn canonical(raw: &str) -> Result<String, String> {
    let compact = raw.replace(['\r', '\n'], "");
    let bytes = STD
        .decode(&compact)
        .or_else(|_| URL.decode(&compact))
        .map_err(|_| {
            let at = error_offset(raw);
            format!("illegal base64 data at input byte {at}")
        })?;
    Ok(STANDARD.encode(bytes))
}

// Go reports the final (URL alphabet) decoder's offset in the original input,
// including skipped CR/LF bytes. A short final group points to its start.
fn error_offset(raw: &str) -> usize {
    let mut input = raw
        .bytes()
        .enumerate()
        .filter(|(_, b)| !matches!(*b, b'\r' | b'\n'));
    let mut digits = 0;
    while let Some((at, byte)) = input.next() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_') {
            digits = (digits + 1) % 4;
            continue;
        }
        if byte != b'=' || digits < 2 {
            return at;
        }
        if digits == 2 {
            match input.next() {
                Some((_, b'=')) => {}
                Some((next, _)) => return next - 1,
                None => return raw.len(),
            }
        }
        return input.next().map_or(raw.len(), |(next, _)| next);
    }
    raw.len() - digits
}

#[test]
fn query_bytes_use_go_padding_and_alphabets() {
    for raw in ["+/8=", "-_8=", "-_9=", "-\r\n_8="] {
        assert_eq!(canonical(raw).unwrap(), "+/8=");
    }
    assert_eq!(canonical("").unwrap(), "");
    assert_eq!(canonical("AQID").unwrap(), "AQID");
    for (raw, at) in [("AA=", 3), ("AA", 0), ("AA==\n!", 5), ("+/8!", 0)] {
        let error = format!("illegal base64 data at input byte {at}");
        assert_eq!(canonical(raw), Err(error));
    }
}
