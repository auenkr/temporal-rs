use std::path::{Path, PathBuf};
use std::{io::ErrorKind, sync::LazyLock};

use prost::{Message, Name};
use prost_reflect::{DescriptorPool, DeserializeOptions, DynamicMessage, MessageDescriptor};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use temporal_proto::temporal::api::history::v1::History;
use temporal_proto::temporal::server::api::archiver::v1::VisibilityRecord;

use crate::{error::ServiceError, farm::fingerprint64};

mod query;
mod s3_query;
pub use s3_query::{gcs_filter, visibility_prefix};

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
    pub batches: Vec<History>,
    pub next_page_token: Option<Vec<u8>>,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Token {
    #[serde(alias = "closeFailoverVersion")]
    close_failover_version: i64,
    #[serde(alias = "nextBatchIdx", deserialize_with = "batch_index")]
    next_batch_idx: usize,
}

// Go's encoding/json leaves a zero-initialized integer unchanged on null.
fn batch_index<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<usize, D::Error> {
    let index = Option::<usize>::deserialize(deserializer)?;
    Ok(index.unwrap_or_default())
}

fn internal(error: impl ToString) -> ServiceError {
    ServiceError::internal(error.to_string())
}

static POOL: LazyLock<DescriptorPool> = LazyLock::new(|| {
    DescriptorPool::decode(temporal_proto::FILE_DESCRIPTOR_SET).expect("valid embedded descriptors")
});

static HISTORY: LazyLock<MessageDescriptor> = LazyLock::new(|| {
    POOL.get_message_by_name(&History::full_name())
        .expect("history descriptor")
});

pub fn prefix(ids: [&str; 3]) -> String {
    ids.map(|id| fingerprint64(id.as_bytes()).to_string())
        .concat()
}

pub fn decode_history(value: Value) -> Result<History, ServiceError> {
    let options = DeserializeOptions::new().deny_unknown_fields(false);
    let message = DynamicMessage::deserialize_with_options(HISTORY.clone(), value, &options)
        .map_err(internal)?;
    History::decode(message.encode_to_vec().as_slice()).map_err(internal)
}

pub struct ArchiveRequest<'a> {
    pub namespace: &'a str,
    pub namespace_id: &'a str,
    pub workflow_id: &'a str,
    pub run_id: &'a str,
    pub close_failover_version: i64,
    pub next_event_id: i64,
}

pub fn write_history(
    directory: &Path,
    request: &ArchiveRequest<'_>,
    batches: &[History],
) -> Result<(), ServiceError> {
    write_with_modes(directory, request, batches, 0o600, 0o777)
}

pub fn write_with_modes(
    directory: &Path,
    request: &ArchiveRequest<'_>,
    batches: &[History],
    file_mode: u32,
    dir_mode: u32,
) -> Result<(), ServiceError> {
    let ids = [request.namespace_id, request.workflow_id, request.run_id];
    if directory.as_os_str().is_empty() || ids.contains(&"") || request.next_event_id == 0 {
        return Err(ServiceError::invalid_argument("invalid archive request"));
    }
    let version = request.close_failover_version;
    let last = batches.last().and_then(|batch| batch.events.last());
    if !last.is_some_and(|event| {
        event.version == version && event.event_id.checked_add(1) == Some(request.next_event_id)
    }) {
        return Err(ServiceError::invalid_argument("history was mutated"));
    }
    let messages = batches
        .iter()
        .map(|batch| DynamicMessage::decode(HISTORY.clone(), batch.encode_to_vec().as_slice()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(internal)?;
    let name = format!("{}_{version}.history", prefix(ids));
    publish(directory, directory, name, &messages, file_mode, dir_mode)
}

static VISIBILITY: LazyLock<MessageDescriptor> = LazyLock::new(|| {
    POOL.get_message_by_name(&VisibilityRecord::full_name())
        .expect("visibility descriptor")
});

pub fn encode_archive<T: Message + Name>(record: &T) -> Result<Vec<u8>, ServiceError> {
    let descriptor = POOL
        .get_message_by_name(&T::full_name())
        .ok_or_else(|| internal("missing archive descriptor"))?;
    let bytes = record.encode_to_vec();
    let message = DynamicMessage::decode(descriptor, bytes.as_slice()).map_err(internal)?;
    serde_json::to_vec(&message).map_err(internal)
}

pub fn write_visibility(
    directory: &Path,
    record: &VisibilityRecord,
    file_mode: u32,
    dir_mode: u32,
) -> Result<(), ServiceError> {
    let invalid = || ServiceError::invalid_argument("invalid visibility archive request");
    let namespace = &record.namespace_id;
    let start = record.start_time.ok_or_else(invalid)?;
    let close = record.close_time.ok_or_else(invalid)?;
    if directory.as_os_str().is_empty()
        || !valid_namespace(namespace)
        || record.namespace.is_empty()
        || record.workflow_id.is_empty()
        || record.workflow_type_name.is_empty()
        || record.run_id.is_empty()
        || [start, close]
            .iter()
            .any(|time| time.seconds == -62_135_596_800 && time.nanos == 0)
    {
        return Err(invalid());
    }
    let nanos = close
        .seconds
        .wrapping_mul(1_000_000_000)
        .wrapping_add(i64::from(close.nanos));
    let hash = fingerprint64(record.run_id.as_bytes());
    let name = format!("{nanos}_{hash}.visibility");
    let message = DynamicMessage::decode(VISIBILITY.clone(), record.encode_to_vec().as_slice())
        .map_err(internal)?;
    publish(
        directory,
        &directory.join(namespace),
        name,
        &message,
        file_mode,
        dir_mode,
    )
}

fn publish(
    staging: &Path,
    directory: &Path,
    name: String,
    messages: &impl Serialize,
    file_mode: u32,
    dir_mode: u32,
) -> Result<(), ServiceError> {
    let mut directories = std::fs::DirBuilder::new();
    let mut files = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        directories.mode(dir_mode);
        files.permissions(std::fs::Permissions::from_mode(file_mode));
    }
    directories
        .recursive(true)
        .create(directory)
        .map_err(internal)?;
    let mut file = files.tempfile_in(staging).map_err(internal)?;
    serde_json::to_writer(&mut file, &messages).map_err(internal)?;
    file.as_file().sync_all().map_err(internal)?;
    file.persist(directory.join(name)).map_err(internal)?;
    #[cfg(unix)]
    std::fs::File::open(directory)
        .and_then(|dir| dir.sync_all())
        .map_err(internal)?;
    #[cfg(unix)]
    if staging != directory {
        std::fs::File::open(staging)
            .and_then(|dir| dir.sync_all())
            .map_err(internal)?;
    }
    Ok(())
}

pub fn file_directory(uri: &str) -> Result<PathBuf, ServiceError> {
    let invalid = || ServiceError::invalid_argument("URI is invalid");
    let url = url::Url::parse(uri).map_err(|_| invalid())?;
    if !uri.starts_with("file:///") || url.query().is_some() || url.fragment().is_some() {
        return Err(invalid());
    }
    let path = url.to_file_path().map_err(|_| invalid())?;
    match path.metadata() {
        Ok(info) if info.is_dir() => Ok(path),
        Ok(_) => Err(ServiceError::unknown("a path to a directory was expected")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(path),
        Err(_) => Err(invalid()),
    }
}

pub fn read_visibility(path: &Path) -> Result<VisibilityRecord, ServiceError> {
    let data = std::fs::read(path).map_err(internal)?;
    decode_archive(&data)
}

pub fn decode_archive<Record: Message + Name + Default>(
    data: &[u8],
) -> Result<Record, ServiceError> {
    let descriptor = POOL
        .get_message_by_name(&Record::full_name())
        .ok_or_else(|| internal("missing archive descriptor"))?;
    let value: Value = serde_json::from_slice(data).map_err(internal)?;
    let options = DeserializeOptions::new().deny_unknown_fields(false);
    let message =
        DynamicMessage::deserialize_with_options(descriptor, value, &options).map_err(internal)?;
    Record::decode(message.encode_to_vec().as_slice()).map_err(internal)
}

fn valid_namespace(namespace: &str) -> bool {
    !namespace.is_empty() && !namespace.contains(['/', '\\']) && !matches!(namespace, "." | "..")
}

#[derive(Serialize, Deserialize)]
struct VisibilityToken {
    #[serde(rename = "LastCloseTime", alias = "lastCloseTime")]
    close: String,
    #[serde(rename = "LastRunID", alias = "lastRunID", alias = "lastRunId")]
    run_id: String,
}

#[derive(Debug, Default)]
pub struct VisibilityPage {
    pub records: Vec<VisibilityRecord>,
    pub next_page_token: Vec<u8>,
}

pub fn read_visibility_page(
    directory: &Path,
    namespace: &str,
    page_size: usize,
    token: &[u8],
) -> Result<VisibilityPage, ServiceError> {
    query_visibility_page(directory, namespace, page_size, token, "")
}

pub fn query_visibility_page(
    directory: &Path,
    namespace: &str,
    page_size: usize,
    token: &[u8],
    query: &str,
) -> Result<VisibilityPage, ServiceError> {
    if !valid_namespace(namespace) || page_size == 0 {
        return Err(ServiceError::invalid_argument("invalid visibility request"));
    }
    let filter = query::Filter::parse(query).map_err(ServiceError::invalid_argument)?;
    if filter.empty {
        return Ok(VisibilityPage::default());
    }
    let cursor = if token.is_empty() {
        None
    } else {
        let invalid = || ServiceError::invalid_argument(CORRUPT);
        let token: VisibilityToken = serde_json::from_slice(token).map_err(|_| invalid())?;
        let nanos = chrono::DateTime::parse_from_rfc3339(&token.close)
            .map_err(|_| invalid())?
            .timestamp_nanos_opt()
            .ok_or_else(invalid)?;
        Some((nanos, fingerprint64(token.run_id.as_bytes()).to_string()))
    };
    let mut page = VisibilityPage::default();
    let entries = match std::fs::read_dir(directory.join(namespace)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(page),
        Err(error) => return Err(internal(error)),
    };
    let mut files = Vec::new();
    for entry in entries {
        let entry = entry.map_err(internal)?;
        let name = entry.file_name();
        let (time, hash) = name
            .to_str()
            .and_then(|name| name.strip_suffix(".visibility"))
            .and_then(|name| name.split_once('_'))
            .ok_or_else(|| internal("invalid visibility filename"))?;
        let key = (time.parse::<i64>().map_err(internal)?, hash.to_owned());
        if cursor.as_ref().is_none_or(|last| &key < last) {
            files.push((key, entry.path()));
        }
    }
    files.sort_unstable_by(|left, right| right.0.cmp(&left.0));
    for (_, path) in files {
        let record = read_visibility(&path)?;
        if record.namespace_id != namespace {
            return Err(internal("visibility namespace mismatch"));
        }
        let close = crate::timestamp::from_proto_timestamp(record.close_time.as_ref());
        if close < filter.earliest {
            break;
        }
        if close > filter.latest || !filter.matches(&record) {
            continue;
        }
        if page.records.len() + 1 == page_size {
            let stamp = close.format("%Y-%m-%dT%H:%M:%S%.9f").to_string();
            let token = VisibilityToken {
                close: format!("{}Z", stamp.trim_end_matches('0').trim_end_matches('.')),
                run_id: record.run_id.clone(),
            };
            page.next_page_token = serde_json::to_vec(&token).map_err(internal)?;
            page.records.push(record);
            break;
        }
        page.records.push(record);
    }
    Ok(page)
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
    let prefix = prefix(ids);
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
    let batches = serde_json::from_slice::<Vec<Value>>(&bytes)
        .map_err(internal)?
        .into_iter()
        .map(decode_history)
        .collect::<Result<Vec<_>, _>>()?;
    let total = batches.len();
    if token.next_batch_idx > total {
        return Err(ServiceError::invalid_argument(CORRUPT));
    }
    let mut page = Vec::new();
    let mut remaining = request.page_size;
    for batch in batches.into_iter().skip(token.next_batch_idx) {
        remaining = remaining.saturating_sub(batch.events.len() as i64);
        page.push(batch);
        token.next_batch_idx += 1;
        if remaining <= 0 {
            break;
        }
    }
    Ok(HistoryPage {
        batches: page,
        next_page_token: (token.next_batch_idx < total)
            .then(|| serde_json::to_vec(&token))
            .transpose()
            .map_err(internal)?,
    })
}
