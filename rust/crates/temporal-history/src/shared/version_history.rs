//! The part of `go/common/persistence/versionhistory` that mutable state needs.
// TODO(shared): replace with `temporal_persistence::version_history` (M3).
// The callers arrive with mutable state.
#![allow(dead_code)]

use temporal_proto::temporal::server::api::history::v1::{
    VersionHistories, VersionHistory, VersionHistoryItem,
};

use crate::constants::FIRST_EVENT_ID;
use crate::error::{Error, Result};

pub(crate) fn item(event_id: i64, version: i64) -> VersionHistoryItem {
    VersionHistoryItem { event_id, version }
}

pub(crate) fn add_or_update_item(v: &mut VersionHistory, item: &VersionHistoryItem) -> Result<()> {
    let Some(last) = v.items.last_mut() else {
        v.items.push(*item);
        return Ok(());
    };
    if item.version < last.version {
        return Err(Error::internal(format!(
            "cannot update version history with a lower version {}. Last version: {}",
            item.version, last.version
        )));
    }
    if item.event_id <= last.event_id {
        return Err(Error::internal(format!(
            "cannot add version history with a lower event id {}. Last event id: {}",
            item.event_id, last.event_id
        )));
    }
    if item.version > last.version {
        v.items.push(*item);
    } else {
        last.event_id = item.event_id;
    }
    Ok(())
}

pub(crate) fn first_item(v: &VersionHistory) -> Result<VersionHistoryItem> {
    let first = v.items.first().copied();
    first.ok_or_else(|| Error::internal("version history is empty."))
}

pub(crate) fn last_item(v: &VersionHistory) -> Result<VersionHistoryItem> {
    let last = v.items.last().copied();
    last.ok_or_else(|| Error::internal("version history is empty."))
}

/// The version of the cluster that wrote the event.
pub(crate) fn event_version(v: &VersionHistory, event_id: i64) -> Result<i64> {
    last_item(v)?;
    v.items
        .iter()
        .find(|item| (FIRST_EVENT_ID..=item.event_id).contains(&event_id))
        .map(|item| item.version)
        .ok_or_else(|| {
            Error::internal(format!(
                "input event ID is not in range, eventID: {event_id}"
            ))
        })
}

pub(crate) fn new_histories(history: VersionHistory) -> VersionHistories {
    VersionHistories {
        current_version_history_index: 0,
        histories: vec![history],
    }
}

fn index(h: &VersionHistories) -> Result<usize> {
    usize::try_from(h.current_version_history_index)
        .ok()
        .filter(|index| *index < h.histories.len())
        .ok_or_else(|| Error::internal("version histories index is out of range."))
}

pub(crate) fn current(h: &VersionHistories) -> Result<&VersionHistory> {
    Ok(&h.histories[index(h)?])
}

pub(crate) fn current_mut(h: &mut VersionHistories) -> Result<&mut VersionHistory> {
    let index = index(h)?;
    Ok(&mut h.histories[index])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn items() {
        let mut v = VersionHistory::default();
        assert!(first_item(&v).is_err() && last_item(&v).is_err());
        assert!(event_version(&v, 1).is_err());
        for (event_id, version) in [(3, 0), (6, 4), (8, 4)] {
            add_or_update_item(&mut v, &item(event_id, version)).unwrap();
        }
        assert_eq!(v.items, [item(3, 0), item(8, 4)]);
        assert!(add_or_update_item(&mut v, &item(9, 3)).is_err());
        assert!(add_or_update_item(&mut v, &item(8, 5)).is_err());
        assert_eq!(
            (first_item(&v), last_item(&v)),
            (Ok(item(3, 0)), Ok(item(8, 4)))
        );
        assert_eq!((event_version(&v, 3), event_version(&v, 4)), (Ok(0), Ok(4)));
        assert!(event_version(&v, 0).is_err());
        assert!(event_version(&v, 9).is_err());
    }

    #[test]
    fn current_history() {
        let mut h = new_histories(VersionHistory::default());
        add_or_update_item(current_mut(&mut h).unwrap(), &item(1, 1)).unwrap();
        assert_eq!(last_item(current(&h).unwrap()), Ok(item(1, 1)));
        for invalid in [-1, 1] {
            h.current_version_history_index = invalid;
            assert!(current(&h).is_err() && current_mut(&mut h).is_err());
        }
    }
}
