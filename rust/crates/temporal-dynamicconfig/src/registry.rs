use std::collections::HashMap;
use std::sync::LazyLock;

use crate::keys;
use crate::setting::GenericSetting;

static BY_KEY: LazyLock<HashMap<&'static str, &'static dyn GenericSetting>> =
    LazyLock::new(|| keys::ALL.iter().map(|s| (s.key(), *s)).collect());

/// The setting with this lower-case key.
pub fn find(key: &str) -> Option<&'static dyn GenericSetting> {
    BY_KEY.get(key).copied()
}

/// Every setting, sorted by key.
pub fn all() -> &'static [&'static dyn GenericSetting] {
    keys::ALL
}
