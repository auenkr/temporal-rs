//! Only the fixture's canonical envelope and the legacy empty event are supported.
use std::{env, fs, path::Path};

fn decode(payload: &str) -> Result<Option<&str>, ()> {
    if payload.is_empty() {
        return Ok(None);
    }
    let id = payload
        .strip_prefix(r#"{"v":1,"launch_id":""#)
        .and_then(|s| s.strip_suffix("\"}"))
        .ok_or(())?;
    if id.is_empty()
        || id.len() > 255
        || id.len() % 2 != 0
        || !id.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(());
    }
    Ok(Some(id))
}

fn main() {
    assert_eq!(decode(""), Ok(None));
    assert!(decode(r#"{"v":2,"launch_id":"aa"}"#).is_err());
    assert!(decode(r#"{"v":1,"launch_id":""}"#).is_err());
    let trace = fs::read_to_string(env::var("TRACE").unwrap()).unwrap();
    let mut ids = Vec::new();
    let mut effects = 0;
    for (index, line) in trace.lines().enumerate() {
        let (phase, body) = line.split_once('\t').unwrap();
        assert_eq!(phase, ["first", "first", "restart", "distinct"][index]);
        let id = decode(body).unwrap().unwrap();
        let raw = fs::read(Path::new(&env::var("SCHEDULE").unwrap()).join(phase)).unwrap();
        assert_eq!(
            id,
            raw.iter().map(|b| format!("{b:02x}")).collect::<String>()
        );
        ids.push(id);
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(Path::new("launch-effects").join(id))
        {
            Ok(_) => effects += 1,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
            Err(e) => panic!("{e}"),
        }
    }
    assert_eq!(ids.len(), 4);
    assert_eq!(ids[0], ids[1]);
    assert_eq!(ids[1], ids[2]);
    assert_ne!(ids[2], ids[3]);
    assert_eq!(fs::read_dir("launch-effects").unwrap().count(), 2);
    println!(
        "legacy=unkeyed sdk_retry=same takeover=same distinct=different deliveries=4 new_effects={effects} total_effects=2"
    );
}
