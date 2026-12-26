use std::{io::ErrorKind, path::Path};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{error::ServiceError, farm::fingerprint64};

const MISSING: &str = "requested workflow history does not exist";
const CORRUPT: &str = "next page token is corrupted";

pub struct HistoryRequest<'a> {
    pub namespace_id: &'a str,
    pub workflow_id: &'a str,
    pub run_id: &'a str,
    pub close_failover_version: Option<i64>,
    pub next_page_token: Option<&'a [u8]>,
    pub page_size: i64,
}

#[derive(Debug)]
pub struct HistoryPage {
    pub jsonpb_batches: Vec<Value>,
    pub next_page_token: Option<Vec<u8>>,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Token {
    close_failover_version: i64,
    next_batch_idx: usize,
}

fn internal(error: impl ToString) -> ServiceError {
    ServiceError::internal(error.to_string())
}

fn highest_version(directory: &Path, prefix: &str) -> Result<i64, ServiceError> {
    let mut highest = None;
    for entry in directory.read_dir().map_err(internal)? {
        let name = entry.map_err(internal)?.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with(prefix) {
            continue;
        }
        let mut parts = name.split(['_', '.']).filter(|part| !part.is_empty());
        if let (Some(_), Some(version), Some(_), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
            && let Ok(version) = version.parse::<i64>()
        {
            highest = highest.max(Some(version));
        }
    }
    highest.ok_or_else(|| ServiceError::internal(MISSING))
}

pub fn read_history_page(
    directory: &Path,
    request: &HistoryRequest<'_>,
) -> Result<HistoryPage, ServiceError> {
    if directory.as_os_str().is_empty() || directory.exists() && !directory.is_dir() {
        return Err(ServiceError::invalid_argument("URI is invalid"));
    }
    let ids = [request.namespace_id, request.workflow_id, request.run_id];
    if ids.contains(&"") || request.page_size == 0 {
        return Err(ServiceError::invalid_argument(
            "get archived history request is invalid",
        ));
    }
    if !directory.try_exists().map_err(internal)? {
        return Err(ServiceError::not_found(MISSING));
    }
    let prefix: String = ids
        .map(|id| fingerprint64(id.as_bytes()).to_string())
        .concat();
    let mut token = match request.next_page_token {
        Some(bytes) => serde_json::from_slice::<Token>(bytes)
            .map_err(|_| ServiceError::invalid_argument(CORRUPT))?,
        None => Token {
            close_failover_version: match request.close_failover_version {
                Some(version) => version,
                None => highest_version(directory, &prefix)?,
            },
            next_batch_idx: 0,
        },
    };
    let path = directory.join(format!("{prefix}_{}.history", token.close_failover_version));
    let bytes = std::fs::read(path).map_err(|error| match error.kind() {
        ErrorKind::NotFound => ServiceError::not_found(MISSING),
        _ => internal(error),
    })?;
    let batches: Vec<Value> = serde_json::from_slice(&bytes).map_err(internal)?;
    let total = batches.len();
    if token.next_batch_idx > total {
        return Err(ServiceError::invalid_argument(CORRUPT));
    }
    let mut jsonpb_batches = Vec::new();
    let mut remaining = request.page_size;
    for batch in batches.into_iter().skip(token.next_batch_idx) {
        let Some(fields) = batch.as_object() else {
            return Err(internal("invalid history batch"));
        };
        match fields.get("events") {
            Some(Value::Array(events)) => remaining = remaining.saturating_sub(events.len() as i64),
            None | Some(Value::Null) => (),
            _ => return Err(internal("invalid history events")),
        }
        jsonpb_batches.push(batch);
        token.next_batch_idx += 1;
        if remaining <= 0 {
            break;
        }
    }
    Ok(HistoryPage {
        jsonpb_batches,
        next_page_token: (token.next_batch_idx < total)
            .then(|| serde_json::to_vec(&token))
            .transpose()
            .map_err(internal)?,
    })
}
