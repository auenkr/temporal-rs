//! Read-only handoff check for isolated SQL and a loopback S3 fixture.
//! Use --live NAME UUID or a trusted live export on stdin. Any nonzero exit refuses handoff.
#[path = "archive_preflight/live.rs"]
mod live;
use std::collections::{BTreeMap, BTreeSet};
use std::{env, io, process::ExitCode, time::Duration};

use aws_sdk_s3::config::{Credentials, Region, retry::RetryConfig};
use aws_sdk_s3::{Client, Config};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message;
use serde::Deserialize;
use sqlx::mysql::{MySqlConnectOptions, MySqlSslMode};
use sqlx::postgres::{PgConnectOptions, PgSslMode};
use sqlx::{Connection, PgConnection};
use temporal_common::archival::decode_archive;
use temporal_proto::temporal::api::{enums::v1::EventType, history::v1::History};
use temporal_proto::temporal::server::api::{
    archiver::v1::{HistoryBlob, HistoryBlobHeader},
    enums::v1::TaskType,
    persistence::v1::ArchivalTaskInfo,
};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Export {
    namespace: String,
    namespace_id: String,
    runs: Vec<Evidence>,
}

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Evidence {
    shard: i32,
    task: String,
    history: String,
}

#[derive(PartialEq)]
struct Run {
    shard: i32,
    task: ArchivalTaskInfo,
    history: History,
}

type Inventory = BTreeMap<String, Run>;

fn trusted(input: &Export) -> Result<Inventory> {
    let mut runs = Inventory::new();
    if input.namespace.is_empty() || input.runs.is_empty() {
        return Err("empty inventory".into());
    }
    for row in &input.runs {
        let task = ArchivalTaskInfo::decode(STANDARD.decode(&row.task)?.as_slice())?;
        let history = History::decode(STANDARD.decode(&row.history)?.as_slice())?;
        let last = history.events.last().ok_or("incomplete live history")?;
        if task.namespace_id != input.namespace_id
            || task.task_type() != TaskType::ArchivalArchiveExecution
            || task.workflow_id.is_empty()
            || !task
                .workflow_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            || task.run_id != Uuid::parse_str(&task.run_id)?.to_string()
            || task.version != last.version
            || last.event_type() != EventType::WorkflowExecutionTerminated
            || history
                .events
                .iter()
                .enumerate()
                .any(|(i, e)| e.event_id != i as i64 + 1)
        {
            return Err("invalid live evidence".into());
        }
        let prefix = format!(
            "archive/{}/history/{}/{}/{}/",
            task.namespace_id, task.workflow_id, task.run_id, task.version
        );
        if runs
            .insert(
                prefix,
                Run {
                    shard: row.shard,
                    task,
                    history,
                },
            )
            .is_some()
        {
            return Err("duplicate evidence".into());
        }
    }
    Ok(runs)
}

// A second independent transaction narrows the observation window. There is
// no atomic snapshot spanning PostgreSQL, the object store and owner startup.
async fn check_sql(db: &mut PgConnection, namespace: Uuid, runs: &Inventory) -> Result<()> {
    let mut tx = db.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let mut seen = BTreeSet::new();
    let rows = sqlx::query_as::<_, (i32, i64, String, Vec<u8>)>(
        "SELECT shard_id,task_id,data_encoding,data FROM history_scheduled_tasks WHERE category_id=5",
    ).fetch_all(&mut *tx).await?;
    for (shard, id, encoding, bytes) in rows {
        if !encoding.eq_ignore_ascii_case("proto3") {
            return Err("unsupported task encoding".into());
        }
        let task = ArchivalTaskInfo::decode(bytes.as_slice())?;
        if Uuid::parse_str(&task.namespace_id)? != namespace {
            continue;
        }
        let key = format!(
            "archive/{}/history/{}/{}/{}/",
            task.namespace_id, task.workflow_id, task.run_id, task.version
        );
        let run = runs.get(&key).ok_or("pending task missing from export")?;
        if run.task != task || run.shard != shard || task.task_id != id || !seen.insert(key) {
            return Err("changed or duplicate task".into());
        }
        let rid = Uuid::parse_str(&task.run_id)?;
        let next = sqlx::query_scalar::<_, i64>(
            "SELECT next_event_id FROM executions WHERE shard_id=$1 AND namespace_id=$2 AND workflow_id=$3 AND run_id=$4",
        ).bind(shard).bind(namespace.as_bytes().as_slice()).bind(&task.workflow_id)
            .bind(rid.as_bytes().as_slice()).fetch_optional(&mut *tx).await?;
        if next != Some(run.history.events.len() as i64 + 1) {
            return Err("missing or incomplete exact execution".into());
        }
    }
    if seen.len() != runs.len() {
        return Err("missing scheduled task".into());
    }
    tx.rollback().await?;
    Ok(())
}

async fn check_store(client: &Client, input: &Export, runs: &Inventory) -> Result<usize> {
    let mut tokens = BTreeSet::new();
    let mut token = None;
    let mut listed = BTreeSet::new();
    let max: usize = runs.values().map(|run| run.history.events.len()).sum();
    loop {
        let page = client
            .list_objects_v2()
            .bucket("fixture")
            .prefix(format!("archive/{}/history/", input.namespace_id))
            .max_keys(1)
            .set_continuation_token(token)
            .send()
            .await?;
        if page.contents().len() != 1 || !page.common_prefixes().is_empty() {
            return Err("incomplete listing".into());
        }
        let key = page.contents()[0].key().ok_or("missing key")?.to_owned();
        if listed.len() >= max || !listed.insert(key) {
            return Err("duplicate or excess key".into());
        }
        match (page.is_truncated(), page.next_continuation_token()) {
            (Some(false), None) => break,
            (Some(true), Some(next)) if !next.is_empty() && tokens.insert(next.to_owned()) => {
                token = Some(next.to_owned());
            }
            _ => return Err("incomplete pagination".into()),
        }
    }
    let count = listed.len();
    for (prefix, run) in runs {
        let events = &run.history.events;
        let mut start = 0;
        let mut index = 0;
        while start < events.len() {
            let key = format!("{prefix}{index}");
            if !listed.remove(&key) {
                return Err("missing run or part".into());
            }
            let response = client
                .get_object()
                .bucket("fixture")
                .key(key)
                .send()
                .await?;
            let bytes = response.body.collect().await?.into_bytes();
            let part: HistoryBlob = decode_archive(&bytes)?;
            let mut end = start;
            for batch in part.body {
                if batch.events.is_empty() {
                    return Err("empty batch".into());
                }
                for event in batch.events {
                    if events.get(end) != Some(&event) {
                        return Err("event mismatch".into());
                    }
                    end += 1;
                }
            }
            if end == start {
                return Err("empty part".into());
            }
            let expected = HistoryBlobHeader {
                namespace: input.namespace.clone(),
                namespace_id: input.namespace_id.clone(),
                workflow_id: run.task.workflow_id.clone(),
                run_id: run.task.run_id.clone(),
                first_failover_version: events[start].version,
                last_failover_version: events[end - 1].version,
                first_event_id: start as i64 + 1,
                last_event_id: end as i64,
                event_count: (end - start) as i64,
                is_last: end == events.len(),
            };
            if part.header != Some(expected) {
                return Err("archive header mismatch".into());
            }
            start = end;
            index += 1;
        }
    }
    if !listed.is_empty() {
        return Err("unexpected generation or trailing part".into());
    }
    Ok(count)
}

async fn check() -> Result<()> {
    let port: u16 = env::args()
        .nth(1)
        .ok_or("usage: archive_preflight <loopback-port> < export.json")?
        .parse()?;
    let database = env::var("DBNAME")?;
    if !database.starts_with("archive_restart_") || port == 0 {
        return Err("requires isolated fixture".into());
    }
    let mut args: Vec<_> = env::args().skip(2).collect();
    let mut db = if args.first().is_some_and(|arg| arg == "--mysql") {
        args.remove(0);
        let options = MySqlConnectOptions::new()
            .host("127.0.0.1")
            .port(33306)
            .username("temporal")
            .password(&env::var("SQL_PASSWORD")?)
            .database(&database)
            .ssl_mode(MySqlSslMode::Disabled);
        live::Database::Mysql(sqlx::MySqlConnection::connect_with(&options).await?)
    } else {
        let options = PgConnectOptions::new()
            .host("127.0.0.1")
            .port(5432)
            .username("temporal")
            .password(&env::var("SQL_PASSWORD")?)
            .database(&database)
            .ssl_mode(PgSslMode::Disable);
        live::Database::Postgres(PgConnection::connect_with(&options).await?)
    };
    let snapshot = match args.as_slice() {
        [] => None,
        [mode, name, id] if mode == "--live" => {
            Some(live::read(&mut db, name, Uuid::parse_str(id)?).await?)
        }
        _ => return Err("expected <port> [--mysql] [--live NAME UUID]".into()),
    };
    let exported;
    let input = if let Some(before) = &snapshot {
        &before.export
    } else {
        exported = serde_json::from_reader::<_, Export>(io::stdin().lock())?;
        &exported
    };
    let namespace = Uuid::parse_str(&input.namespace_id)?;
    let runs = trusted(input)?;
    let mysql_export = if snapshot.is_none() {
        match &mut db {
            live::Database::Postgres(conn) => {
                check_sql(conn, namespace, &runs).await?;
                None
            }
            live::Database::Mysql(_) => {
                let actual = live::read(&mut db, &input.namespace, namespace).await?;
                if trusted(&actual.export)? != runs {
                    return Err("export differs from MySQL history".into());
                }
                Some(actual)
            }
        }
    } else {
        None
    };
    let config = Config::builder()
        .behavior_version_latest()
        .endpoint_url(format!("http://127.0.0.1:{port}"))
        .region(Region::new("us-east-1"))
        .force_path_style(true)
        .credentials_provider(Credentials::new(
            "fixture", "fixture", None, None, "fixture",
        ))
        .retry_config(RetryConfig::disabled())
        .build();
    let count = check_store(&Client::from_conf(config), input, &runs).await?;
    if let Some(before) = snapshot.as_ref().or(mysql_export.as_ref()) {
        if &live::read(&mut db, &input.namespace, namespace).await? != before {
            return Err("live evidence changed during comparison".into());
        }
    } else if let live::Database::Postgres(conn) = &mut db {
        check_sql(conn, namespace, &runs).await?;
    } else {
        return Err("missing initial snapshot".into());
    }
    println!("verified {} runs, {count} parts", runs.len());
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match tokio::time::timeout(Duration::from_secs(30), check()).await {
        Ok(Ok(())) => ExitCode::SUCCESS,
        Ok(Err(err)) => {
            eprintln!("refused: {err}");
            ExitCode::FAILURE
        }
        Err(_) => {
            eprintln!("refused: timeout");
            ExitCode::FAILURE
        }
    }
}
