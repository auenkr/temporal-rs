use serde::{Deserialize, Serialize};
use temporal_persistence::{
    PersistenceError, Result,
    time::{self, Time},
};

/// 9999-12-31T23:59:59Z
const MAX_CLOSE_TIME: Time = match Time::from_timestamp(253_402_300_799, 0) {
    Some(time) => time,
    None => panic!("the largest datetime is out of range"),
};

/// The last row of a page. Go servers read and write the same JSON.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct PageToken {
    /// The largest datetime for open executions.
    #[serde(alias = "closeTime", serialize_with = "serialize")]
    pub close_time: Time,
    #[serde(alias = "startTime", serialize_with = "serialize")]
    pub start_time: Time,
    #[serde(rename = "RunID", alias = "runID", alias = "runId")]
    pub run_id: String,
    /// What `NOW()` means on all pages. Older servers do not set it.
    #[serde(alias = "queryTime", serialize_with = "serialize_option")]
    pub query_time: Option<Time>,
}

impl Default for PageToken {
    fn default() -> Self {
        Self {
            close_time: time::zero(),
            start_time: time::zero(),
            run_id: String::new(),
            query_time: None,
        }
    }
}

impl PageToken {
    /// Sorts open executions before all others.
    pub fn max_close_time() -> Time {
        MAX_CLOSE_TIME
    }

    pub fn parse(data: &[u8]) -> Result<Option<Self>> {
        if data.is_empty() {
            return Ok(None);
        }
        serde_json::from_slice(data).map_err(|e| PersistenceError::Other(e.to_string()))
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a page token has no values that JSON cannot represent")
    }
}

fn serialize<S: serde::Serializer>(time: &Time, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&time::to_rfc3339_nano(*time))
}

fn serialize_option<S: serde::Serializer>(
    time: &Option<Time>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    time.map(time::to_rfc3339_nano).serialize(serializer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_and_writes_tokens_of_go() {
        assert_eq!(PageToken::parse(b""), Ok(None));
        assert_eq!(PageToken::parse(b"null"), Ok(None));
        assert!(PageToken::parse(b"{").is_err());

        for query_time in ["\"2023-03-21T14:00:32.5Z\"", "null"] {
            let json = format!(
                "{{\"CloseTime\":\"9999-12-31T23:59:59Z\",\"StartTime\":\"2023-03-21T14:10:32Z\",\
                 \"RunID\":\"test-run-id\",\"QueryTime\":{query_time}}}"
            );
            let token = PageToken::parse(json.as_bytes()).unwrap().unwrap();
            assert_eq!(token.close_time, PageToken::max_close_time());
            assert_eq!(token.run_id, "test-run-id");
            assert_eq!(token.query_time.is_some(), query_time != "null");
            assert_eq!(token.to_bytes(), json.as_bytes());
        }
    }
}
