//! Logging (`common/log`).

crate::yaml_struct! {
    /// The `log` section of the server configuration.
    #[derive(Eq)]
    pub struct Config {
        /// Log to standard output instead of standard error.
        pub stdout: bool = "stdout",
        pub level: String = "level",
        pub output_file: String = "outputFile",
        /// `json` (the default) or `console`.
        pub format: String = "format",
        pub development: bool = "development",
    }
}
