// Placeholder until the first run of the generator.
use crate::{GenericSetting, Global, Setting};
use temporal_common::go::Duration;

pub static DYNAMIC_CONFIG_SUBSCRIPTION_POLL_INTERVAL: Setting<Duration, Global> = Setting::new(
    "system.dynamicConfigSubscriptionPollInterval",
    || Duration::from_mins(1),
    "",
);
pub static ALL: &[&dyn GenericSetting] = &[&DYNAMIC_CONFIG_SUBSCRIPTION_POLL_INTERVAL];
