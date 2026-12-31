use std::sync::Arc;

use temporal_dynamicconfig::{Collection, StaticClient, keys, yaml_loader};

#[test]
fn retry_stamp_readiness_exports() {
    for (name, expected) in [
        ("absent", false),
        ("disabled", false),
        ("enabled", true),
        ("global", true),
    ] {
        let path = format!(
            "{}/../../../evals/cmd/evals/testdata/stamps/{name}.yaml",
            env!("CARGO_MANIFEST_DIR")
        );
        let loaded = yaml_loader::load(&std::fs::read_to_string(path).unwrap());
        assert!(loaded.errors.is_empty(), "{name}: {:?}", loaded.errors);
        let collection = Collection::new(Arc::new(StaticClient::new(loaded.values)));
        let stamp = keys::ENABLE_ACTIVITY_RETRY_STAMP_INCREMENT.get(&collection);
        assert_eq!(stamp.get(), expected, "{name}");
    }
}
