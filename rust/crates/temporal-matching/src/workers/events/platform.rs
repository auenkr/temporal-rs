use super::*;
use serde_json::Value;
use temporal_proto::temporal::api::worker::v1::environment_info::platform::Variant;

fn tag(name: &str, prefix: &str, fallback: &str) -> String {
    let suffix = name.trim_start_matches(prefix);
    if suffix == "UNSPECIFIED" {
        fallback.to_owned()
    } else {
        suffix.to_ascii_lowercase()
    }
}

pub(super) fn fields(h: &WorkerHeartbeat) -> Value {
    let env = h.environment.as_ref();
    let runtimes: BTreeMap<_, _> = env
        .into_iter()
        .flat_map(|e| &e.runtimes)
        .map(|r| {
            (
                tag(r.r#type().as_str_name(), "RUNTIME_TYPE_", "unknown"),
                &r.version,
            )
        })
        .collect();
    let hosts: BTreeMap<_, _> = env
        .into_iter()
        .flat_map(|e| &e.hosting_environments)
        .map(|r| {
            (
                tag(
                    r.r#type().as_str_name(),
                    "HOSTING_ENVIRONMENT_TYPE_",
                    "unknown",
                ),
                &r.version,
            )
        })
        .collect();
    let plugins: BTreeMap<_, _> = h.plugins.iter().map(|p| (&p.name, &p.version)).collect();
    let drivers: Vec<_> = h.drivers.iter().map(|d| &d.r#type).collect();
    let start = h
        .start_time
        .as_ref()
        .and_then(|t| chrono::DateTime::from_timestamp(t.seconds, 0))
        .map(|t| t.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_default();
    let (os, version, arch, libc) = match env
        .and_then(|e| e.platform.as_ref())
        .and_then(|p| p.variant.as_ref())
    {
        Some(Variant::Linux(p)) => (
            "linux",
            p.version.as_str(),
            p.architecture().as_str_name(),
            tag(p.libc().as_str_name(), "LIBC_", ""),
        ),
        Some(Variant::Macos(p)) => (
            "macos",
            p.version.as_str(),
            p.architecture().as_str_name(),
            String::new(),
        ),
        Some(Variant::Windows(p)) => (
            "windows",
            p.version.as_str(),
            p.architecture().as_str_name(),
            tag(p.crt().as_str_name(), "CRT_", ""),
        ),
        None => ("unknown", "", "UNSPECIFIED", String::new()),
    };
    serde_json::json!({"os":os,"os_version":version,"architecture":tag(arch,"ARCHITECTURE_","unknown"),"libc":libc,"runtimes":runtimes,"hosting_environments":hosts,"plugins":plugins,"drivers":drivers,"start_time":start})
}

#[test]
fn matching_telemetry_platforms() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use prost::Message;
    assert_eq!(fields(&WorkerHeartbeat::default())["os"], "unknown");
    if let Ok(path) = std::env::var("MATCHING_REFERENCE") {
        let cases: Vec<(String, Value)> =
            serde_json::from_slice(&std::fs::read(format!("{path}.platform")).unwrap()).unwrap();
        assert_eq!(cases.len(), 7);
        for (wire, expected) in cases {
            let heartbeat =
                WorkerHeartbeat::decode(STANDARD.decode(wire).unwrap().as_slice()).unwrap();
            assert_eq!(fields(&heartbeat), expected);
        }
    }
}
