//! Elasticsearch visibility store settings (`esconfig`).

use std::collections::BTreeMap;

use temporal_common::go::{
    Duration,
    yaml::{self, Decode, Decoder, JsonValue, NodeId, ToJson},
};

use crate::{Error, Tls};

temporal_common::yaml_struct! {
    pub struct Config {
        pub version: String = "version",
        pub url: Url = "url",
        pub urls: Vec<Url> = "urls",
        pub username: String = "username",
        pub password: String = "password",
        pub indices: BTreeMap<String, String> = "indices",
        pub log_level: String = "logLevel",
        pub aws_request_signing: AwsRequestSigning = "aws-request-signing",
        pub close_idle_connections_interval: Duration = "closeIdleConnectionsInterval",
        pub enable_sniff: bool = "enableSniff",
        pub enable_healthcheck: bool = "enableHealthcheck",
        pub tls: Option<Tls> = "tls",
        pub disable_gzip: bool = "disableGzip",
    }

    /// Go decodes `url.URL` field by field, so a URL is a mapping rather than a string.
    #[derive(Eq)]
    pub struct Url {
        pub scheme: String = "scheme",
        pub opaque: String = "opaque",
        pub user: Option<Userinfo> = "user",
        pub host: String = "host",
        pub path: String = "path",
        pub raw_path: String = "rawpath",
        pub omit_host: bool = "omithost",
        pub force_query: bool = "forcequery",
        pub raw_query: String = "rawquery",
        pub fragment: String = "fragment",
        pub raw_fragment: String = "rawfragment",
    }

    pub struct AwsRequestSigning {
        pub enabled: bool = "enabled",
        pub region: String = "region",
        pub credential_provider: String = "credentialProvider",
        pub static_credentials: AwsStaticCredentials = "static",
    }

    pub struct AwsStaticCredentials {
        pub access_key_id: String = "accessKeyID",
        pub secret_access_key: String = "secretAccessKey",
        pub token: String = "token",
    }
}

/// Go's `url.Userinfo`. It has no exported fields, so YAML can neither set nor show its content.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Userinfo;

impl Decode for Userinfo {
    fn go_type() -> String {
        "url.Userinfo".into()
    }

    fn decode_mapping(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, yaml::Error> {
        d.struct_fields(node, self, |_, _, _, _| Ok(()))
    }
}

impl ToJson for Userinfo {
    fn to_json(&self) -> JsonValue {
        JsonValue::Object(Default::default())
    }
}

/// Key of [`Config::indices`] for the visibility index.
pub const VISIBILITY_INDEX: &str = "visibility";
/// Key of [`Config::indices`] for the secondary visibility index.
pub const SECONDARY_VISIBILITY_INDEX: &str = "secondary_visibility";

impl Config {
    pub fn visibility_index(&self) -> &str {
        self.indices
            .get(VISIBILITY_INDEX)
            .map_or("", String::as_str)
    }

    pub fn secondary_visibility_index(&self) -> &str {
        self.indices
            .get(SECONDARY_VISIBILITY_INDEX)
            .map_or("", String::as_str)
    }

    pub fn validate(&self) -> Result<(), Error> {
        if self.indices.is_empty() {
            return Err(Error::new("elasticsearch config: missing indices"));
        }
        if self.visibility_index().is_empty() {
            return Err(Error::new(
                "elasticsearch config: indices configuration: missing \"visibility\" key",
            ));
        }
        Ok(())
    }
}
