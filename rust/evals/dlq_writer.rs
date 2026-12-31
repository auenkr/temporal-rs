//! Actions-only helper for the private SQLite file owned by TestMixedWriterFloor.
use temporal_config::Sql;
use temporal_persistence::{DataBlob, sql::SqlFactory, store::DataStoreFactory};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    let dir = std::env::current_dir().unwrap();
    assert!(dir.starts_with(std::env::temp_dir()));
    assert!(dir.to_string_lossy().contains("TestMixedWriterFloor"));
    let path = dir.join("fixture.db");
    assert_eq!(path.canonicalize().unwrap(), path);
    let cfg = Sql {
        plugin_name: "sqlite".into(),
        database_name: path.to_str().unwrap().into(),
        connect_attributes: [("mode".into(), "rw".into())].into(),
        ..Sql::default()
    };
    let factory = SqlFactory::new(&cfg, "fixture").await.unwrap();
    let queue = factory.new_queue(1).unwrap();
    let label = std::env::args().nth(1).unwrap();
    let result = queue
        .enqueue_message_to_dlq(&DataBlob::proto3(label.as_bytes()))
        .await;
    if label == "fail" {
        assert!(result.unwrap_err().to_string().contains("fixture failure"));
        return;
    }
    let (rows, _) = queue.read_messages_from_dlq(-1, 100, 100, &[]).await.unwrap();
    let last = rows.last().unwrap();
    assert_eq!(last.data, label.as_bytes());
    println!("reported={} stored={}", result.unwrap(), last.id);
}
