//! Dynamic configuration (`common/dynamicconfig`).

use temporal_common::go::Duration;

temporal_common::yaml_struct! {
    /// The `dynamicConfigClient` section of the server configuration.
    #[derive(Eq)]
    pub struct FileBasedClientConfig {
        pub filepath: String = "filepath",
        /// At least five seconds.
        pub poll_interval: Duration = "pollInterval",
    }
}
