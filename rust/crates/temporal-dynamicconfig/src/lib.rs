//! Dynamic configuration (`common/dynamicconfig`).
//!
//! [`keys`] has every setting of the Go server under the name of its Go variable. It is generated
//! from the Go source. Components look settings up through a [`Collection`]:
//!
//! ```
//! use temporal_dynamicconfig::{Collection, keys};
//!
//! let collection = Collection::noop();
//! let limit = keys::BLOB_SIZE_LIMIT_ERROR.get(&collection);
//! assert_eq!(limit.value("some-namespace"), 2 * 1024 * 1024);
//! ```
//!
//! Tests use a [`MemoryClient`] or [`Property::fixed`].

pub mod client;
mod collection;
mod constraints;
pub mod convert;
pub mod converters;
pub mod file_client;
pub mod gradual;
pub mod keys;
mod registry;
mod setting;
pub mod structure;
mod values;
pub mod yaml_loader;

pub use client::{Client, MemoryClient, StaticClient};
pub use collection::{Collection, Subscription};
pub use constraints::{
    ChasmTaskType, Constraints, ConstraintsRef, Destination, Global, HistoryTaskType, Namespace,
    NamespaceId, Precedence, ShardId, TaskQueue,
};
pub use file_client::{FileBasedClient, FileBasedClientConfig};
pub use gradual::GradualChange;
pub use registry::{all, find};
pub use setting::{GenericSetting, Property, Setting, SettingType};
pub use temporal_common::go::Value;
pub use values::{ConstrainedValue, Raw, ValueMap, Values};

impl From<keys::CacheBackgroundEvictSettings> for temporal_common::cache::BackgroundEvict {
    fn from(settings: keys::CacheBackgroundEvictSettings) -> Self {
        Self {
            enabled: settings.enabled,
            loop_interval: settings.loop_interval,
            max_entry_per_call: settings.max_entry_per_call,
        }
    }
}
