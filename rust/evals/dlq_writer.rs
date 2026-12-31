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
