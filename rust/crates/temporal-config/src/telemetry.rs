//! OpenTelemetry exporters (`common/telemetry`).

use std::collections::BTreeMap;

use temporal_common::go::Duration;
use temporal_common::go::yaml::{self, Decode, Decoder, NodeId, ToJson};

temporal_common::yaml_struct! {
    pub struct Metadata {
        pub name: String = "name",
        pub labels: BTreeMap<String, String> = "labels",
    }

    pub struct ExporterKind {
        /// `trace`, `traces`, `metric` or `metrics`.
        pub signal: String = "signal",
        pub model: String = "model",
        pub protocol: String = "protocol",
    }

    /// Zero values stand for the defaults of the gRPC library.
    pub struct GrpcConnection {
        pub endpoint: String = "endpoint",
        pub block: bool = "block",
        pub connect_params: ConnectParams = "connect_params",
        pub user_agent: String = "user_agent",
        pub read_buffer_size: i64 = "read_buffer_size",
        pub write_buffer_size: i64 = "write_buffer_size",
        pub authority: String = "authority",
        pub insecure: bool = "insecure",
    }

    pub struct ConnectParams {
        pub min_connect_timeout: Duration = "min_connect_timeout",
        pub backoff: ConnectBackoff = "backoff",
    }

    pub struct ConnectBackoff {
        pub base_delay: Duration = "base_delay",
        pub multiplier: f64 = "multiplier",
        pub jitter: f64 = "jitter",
        pub max_delay: Duration = "max_delay",
    }

    pub struct OtlpGrpcExporter {
        /// Name of a shared connection to use instead of `connection`.
        pub connection_name: String = "connection_name",
        pub connection: GrpcConnection = "connection",
        pub headers: BTreeMap<String, String> = "headers",
        pub timeout: Duration = "timeout",
        pub retry: Retry = "retry",
    }

    pub struct Retry {
        pub enabled: bool = "enabled",
        pub initial_interval: Duration = "initial_interval",
        pub max_interval: Duration = "max_interval",
        pub max_elapsed_time: Duration = "max_elapsed_time",
    }

    /// The `otel` section of the server configuration.
    pub struct Exporters {
        pub connections: Vec<Connection> = "connections",
        pub exporters: Vec<Exporter> = "exporters",
    }
}

/// A connection that exporters can share. `grpc` is the only kind.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Connection {
    pub kind: String,
    pub metadata: Metadata,
    pub spec: GrpcConnection,
}

/// OTLP over gRPC is the only supported model and protocol.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Exporter {
    pub kind: ExporterKind,
    pub metadata: Metadata,
    pub spec: OtlpGrpcExporter,
}

impl Exporter {
    pub fn is_trace(&self) -> bool {
        self.kind.signal.starts_with("trace")
    }
}

impl Decode for Connection {
    fn go_type() -> String {
        "telemetry.connection".into()
    }

    fn decode_mapping(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, yaml::Error> {
        let mut spec = None;
        d.struct_fields(node, self, |d, out: &mut Self, name, value| {
            match name {
                "kind" => d.unmarshal(value, &mut out.kind)?,
                "metadata" => d.unmarshal(value, &mut out.metadata)?,
                "spec" => {
                    spec = Some(value);
                    true
                }
                _ => true,
            };
            Ok(())
        })?;
        if self.kind != "grpc" {
            return Err(yaml::Error::new(format!(
                "unsupported connection kind: {:?}",
                self.kind
            )));
        }
        if let Some(spec) = spec {
            d.unmarshal(spec, &mut self.spec)?;
        }
        Ok(true)
    }
}

impl Decode for Exporter {
    fn go_type() -> String {
        "telemetry.exporter".into()
    }

    fn decode_mapping(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, yaml::Error> {
        let mut spec = None;
        d.struct_fields(node, self, |d, out: &mut Self, name, value| {
            match name {
                "kind" => d.unmarshal(value, &mut out.kind)?,
                "metadata" => d.unmarshal(value, &mut out.metadata)?,
                "spec" => {
                    spec = Some(value);
                    true
                }
                _ => true,
            };
            Ok(())
        })?;
        let ExporterKind {
            signal,
            model,
            protocol,
        } = &self.kind;
        if !matches!(signal.as_str(), "trace" | "traces" | "metric" | "metrics")
            || model != "otlp"
            || protocol != "grpc"
        {
            return Err(yaml::Error::new(format!(
                "unsupported exporter kind: signal={signal:?}; model={model:?}; protocol={protocol:?}"
            )));
        }
        if let Some(spec) = spec {
            d.unmarshal(spec, &mut self.spec)?;
        }
        Ok(true)
    }
}

impl ToJson for Connection {
    fn to_json(&self) -> yaml::JsonValue {
        [
            ("kind".to_owned(), self.kind.to_json()),
            ("metadata".to_owned(), self.metadata.to_json()),
            ("spec".to_owned(), self.spec.to_json()),
        ]
        .into_iter()
        .collect()
    }
}

impl ToJson for Exporter {
    fn to_json(&self) -> yaml::JsonValue {
        [
            ("kind".to_owned(), self.kind.to_json()),
            ("metadata".to_owned(), self.metadata.to_json()),
            ("spec".to_owned(), self.spec.to_json()),
        ]
        .into_iter()
        .collect()
    }
}

/// Wraps [`Exporters`], which Go leaves out when it prints the configuration.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ExportConfig(pub Exporters);

impl Decode for ExportConfig {
    fn go_type() -> String {
        "telemetry.ExportConfig".into()
    }

    fn decode_mapping(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, yaml::Error> {
        self.0.decode_mapping(d, node)
    }
}

impl ToJson for ExportConfig {
    fn to_json(&self) -> yaml::JsonValue {
        yaml::JsonValue::Object(Default::default())
    }
}
