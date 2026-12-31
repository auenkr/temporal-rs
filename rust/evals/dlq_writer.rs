//! Actions-only helper for the disposable TestMixedWriterFloor databases.
use temporal_config::Sql;
use temporal_persistence::{DataBlob, sql::SqlFactory, store::DataStoreFactory};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    let dir = std::env::current_dir().unwrap();
    assert!(dir.starts_with(std::env::temp_dir()));
    assert!(dir.to_string_lossy().contains("TestMixedWriterFloor"));
    let cfg = if dir.join("fixture.pg").is_file() {
        assert!(dir.to_string_lossy().contains("TestMixedWriterFloorPostgres"));
        Sql {
            plugin_name: "postgres12".into(),
            database_name: "dlq_fixture".into(),
            user: "dlq_fixture".into(),
            password: "disposable".into(),
            connect_addr: "127.0.0.1:55432".into(),
            connect_protocol: "tcp".into(),
            ..Sql::default()
        }
    } else {
        let path = dir.join("fixture.db");
        assert_eq!(path.canonicalize().unwrap(), path);
        Sql {
            plugin_name: "sqlite".into(),
            database_name: path.to_str().unwrap().into(),
            connect_attributes: [("mode".into(), "rw".into())].into(),
            ..Sql::default()
        }
    };
    let factory = SqlFactory::new(&cfg, "fixture").await.unwrap();
    let queue = factory.new_queue(1).unwrap();
    let label = std::env::args().nth(1).unwrap();
    if let Some(payload) = label.strip_prefix("returning-") {
        assert_eq!(cfg.plugin_name, "postgres12");
        match committed_id(payload).await {
            Ok(id) => println!("committed={id}"),
            Err(error) => {
                assert!(error.to_string().contains("deferred fixture failure"));
                println!("commit rejected");
            }
        }
        return;
    }
    if label == "burst" {
        use std::io::{self, Write};
        use std::time::{Duration, SystemTime, UNIX_EPOCH};

        let now = || {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        };
        println!("ready");
        io::stdout().flush().unwrap();
        let mut start = String::new();
        io::stdin().read_line(&mut start).unwrap();
        let trial: usize = start.trim().parse().unwrap();
        assert!(trial < 8);
        for index in 0..12 {
            let data = DataBlob::proto3(format!("R-{trial}-{index}").into_bytes());
            let begin = now();
            queue.enqueue_message_to_dlq(&data).await.unwrap();
            let end = now();
            println!("{begin} {end}");
            if trial >= 4 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        return;
    }
    let result = queue
        .enqueue_message_to_dlq(&DataBlob::proto3(label.as_bytes()))
        .await;
    if label == "fail" {
        assert!(result.unwrap_err().to_string().contains("fixture failure"));
        return;
    }
    let (rows, _) = queue
        .read_messages_from_dlq(-1, i64::MAX, 100, &[])
        .await
        .unwrap();
    let stored = rows.iter().find(|row| row.data == label.as_bytes()).unwrap();
    println!("reported={} stored={}", result.unwrap(), stored.id);
}

// Only the disposable PostgreSQL trigger assigns IDs for this adapter.
async fn committed_id(payload: &str) -> Result<i64, sqlx::Error> {
    use sqlx::{Connection, PgConnection};

    let mut conn = PgConnection::connect(
        "postgres://dlq_fixture:disposable@127.0.0.1:55432/dlq_fixture?sslmode=disable",
    )
    .await?;
    let mut tx = conn.begin().await?;
    let id = sqlx::query_scalar::<_, i64>(
        "INSERT INTO queue (queue_type,message_id,message_payload,message_encoding) \
         VALUES (-1,0,$1,'Proto3') RETURNING message_id",
    )
    .bind(payload.as_bytes())
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(id)
}
