//! Visibility in Elasticsearch and OpenSearch. An index can be shared with Go servers.

mod client;
mod document;
mod processor;
mod query;
mod store;
mod tls;

pub use client::{Client, ClientError};
pub use processor::ProcessorConfig;
pub use query::{BoolQuery, EsQuery, EsQueryConverter, RangeQuery};
pub use store::{ElasticsearchConfig, ElasticsearchStore};
