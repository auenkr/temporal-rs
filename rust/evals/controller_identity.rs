//! One fake delivery per accepted request. The intent column is a proposed
//! producer envelope, unavailable to the pinned Lambda handler.
use std::{env, fs, path::Path};

fn main() {
    let trace = fs::read_to_string(env::var("TRACE").unwrap()).unwrap();
    let rows: Vec<_> = trace
        .lines()
        .map(|line| line.split('\t').collect::<Vec<_>>())
        .collect();
    let phases: Vec<_> = rows.iter().map(|row| row[0]).collect();
    let expected = ["first", "first", "restart", "distinct"];
    assert_eq!(
        rows.len(),
        match env::var("PHASE").unwrap().as_str() {
            "first" => 2,
            "restart" => 3,
            "distinct" => 4,
            _ => panic!(),
        }
    );
    assert_eq!(phases, expected[..phases.len()]);
    let mut sdk = std::collections::HashSet::new();
    let mut target = std::collections::HashSet::new();
    let mut effects = 0;
    for row in &rows {
        assert_eq!(row.len(), 4);
        assert_eq!(
            row[1],
            if row[0] == "distinct" {
                "launch-b"
            } else {
                "launch-a"
            }
        );
        assert!(!row[2].is_empty());
        sdk.insert(row[2]);
        target.insert(row[3]);
        // File creation itself is the effect. Replaying the entire trace in
        // another process must not repeat it, even after losing all memory.
        let path = Path::new("effects").join(row[1]);
        match fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
        {
            Ok(_) => effects += 1,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
            Err(e) => panic!("{e}"),
        }
    }
    let total = fs::read_dir("effects").unwrap().count();
    assert_eq!(target.len(), 1);
    assert_eq!(total, if rows.len() == 4 { 2 } else { 1 });
    if rows.len() >= 3 {
        assert_ne!(rows[1][2], rows[2][2]);
    }
    if rows.len() == 4 {
        assert_ne!(rows[2][2], rows[3][2]);
    }
    println!(
        "accepted={} simulated_deliveries={} sdk_ids={} same_sdk_retry_id={} target_keys={} new_keyed_effects={effects} total_keyed_effects={total}",
        rows.len(),
        rows.len(),
        sdk.len(),
        rows[0][2] == rows[1][2],
        target.len()
    );
}
