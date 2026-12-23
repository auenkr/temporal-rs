//! Cache of single history events and notifications of new events
//! (`go/service/history/events`).

mod cache;
mod notifier;

pub use cache::{EventCache, EventKey, HistoryReader};
pub use notifier::{Notification, Notifier, Subscription};
