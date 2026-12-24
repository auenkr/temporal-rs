//! Names of system search attributes and the encoding of strings and string lists
//! (`go/common/searchattribute/sadefs`).
// TODO(shared): replace with the `temporal-searchattribute` crate (M1).

use serde::{Serialize, de::DeserializeOwned};
use temporal_common::payload;
use temporal_proto::temporal::api::common::v1::Payload;

use crate::error::{Error, Result};

pub(crate) const BINARY_CHECKSUMS: &str = "BinaryChecksums";
pub(crate) const BUILD_IDS: &str = "BuildIds";
pub(crate) const PAUSE_INFO: &str = "TemporalPauseInfo";
pub(crate) const REPORTED_PROBLEMS: &str = "TemporalReportedProblems";
pub(crate) const USED_WORKER_DEPLOYMENT_VERSIONS: &str = "TemporalUsedWorkerDeploymentVersions";
pub(crate) const VERSIONING_BEHAVIOR: &str = "TemporalWorkflowVersioningBehavior";
pub(crate) const WORKER_DEPLOYMENT: &str = "TemporalWorkerDeployment";
pub(crate) const WORKER_DEPLOYMENT_VERSION: &str = "TemporalWorkerDeploymentVersion";

pub(crate) fn encode_keyword(value: &str) -> Result<Payload> {
    encode(value, "Keyword")
}

pub(crate) fn encode_keyword_list(values: &[String]) -> Result<Payload> {
    encode(values, "KeywordList")
}

fn encode<T: Serialize + ?Sized>(value: &T, value_type: &'static str) -> Result<Payload> {
    let mut payload = payload::encode(value).map_err(|e| Error::internal(e.to_string()))?;
    payload
        .metadata
        .insert("type".to_owned(), value_type.into());
    Ok(payload)
}

/// A string, or a list with one string. `None` stands for null and the empty list.
pub(crate) fn decode_keyword(payload: &Payload) -> Result<Option<String>> {
    if let Ok(value) = decode::<Option<String>>(payload) {
        return Ok(value);
    }
    let mut values = decode::<Option<Vec<String>>>(payload)?.unwrap_or_default();
    match values.len() {
        0 => Ok(None),
        1 => Ok(values.pop()),
        _ => Err(Error::internal(
            "unable to decode: list of values not allowed for type string",
        )),
    }
}

pub(crate) fn decode_keyword_list(payload: &Payload) -> Result<Vec<String>> {
    Ok(decode::<Option<Vec<String>>>(payload)?.unwrap_or_default())
}

fn decode<T: DeserializeOwned + Default>(payload: &Payload) -> Result<T> {
    payload::decode(payload).map_err(|e| Error::internal(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keywords() {
        let payload = encode_keyword("a<b>&\"\u{2028}").unwrap();
        assert_eq!(payload.data, &br#""a\u003cb\u003e\u0026\"\u2028""#[..]);
        assert_eq!(payload.metadata["type"], "Keyword");
        assert_eq!(
            decode_keyword(&payload).unwrap().unwrap(),
            "a<b>&\"\u{2028}"
        );
    }

    #[test]
    fn keyword_lists() {
        let list = |values: &[&str]| -> Vec<String> {
            values.iter().map(|value| (*value).to_owned()).collect()
        };
        let one = encode_keyword_list(&list(&["a"])).unwrap();
        assert_eq!(one.data, &br#"["a"]"#[..]);
        assert_eq!(decode_keyword_list(&one).unwrap(), ["a"]);
        assert_eq!(decode_keyword(&one).unwrap().unwrap(), "a");

        let empty = encode_keyword_list(&[]).unwrap();
        assert_eq!(empty.data, "[]");
        assert_eq!(decode_keyword(&empty).unwrap(), None);

        let two = encode_keyword_list(&list(&["a", "b"])).unwrap();
        assert!(decode_keyword(&two).is_err());
        assert!(decode_keyword_list(&Payload::default()).is_err());
    }
}
