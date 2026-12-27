//! Version histories: which cluster versions wrote which events of a branch
//! (`go/common/persistence/versionhistory`).
//!
//! Items are ordered by event ID and version. An item covers the events after the previous one up
//! to its own event ID. An event ID or version below 0 is a programming error and panics in Go;
//! here nothing checks it.

use std::cmp::Ordering;

use temporal_proto::temporal::server::api::history::v1::{
    VersionHistories, VersionHistory, VersionHistoryItem,
};

use crate::error::{PersistenceError, Result};
use crate::serialization::FIRST_EVENT_ID;

fn internal<T>(msg: impl Into<String>) -> Result<T> {
    Err(PersistenceError::Internal(msg.into()))
}

pub fn item(event_id: i64, version: i64) -> VersionHistoryItem {
    VersionHistoryItem { event_id, version }
}

/// Orders by version, then by event ID.
pub fn compare_items(a: &VersionHistoryItem, b: &VersionHistoryItem) -> Ordering {
    (a.version, a.event_id).cmp(&(b.version, b.event_id))
}

pub fn new_history(
    branch_token: impl Into<bytes::Bytes>,
    items: Vec<VersionHistoryItem>,
) -> VersionHistory {
    VersionHistory {
        branch_token: branch_token.into(),
        items,
    }
}

/// The history up to and including a lowest common ancestor, without a branch token.
pub fn copy_until_lca(v: &VersionHistory, lca: &VersionHistoryItem) -> Result<VersionHistory> {
    let mut copy = VersionHistory::default();
    for item in &v.items {
        match item.version.cmp(&lca.version) {
            Ordering::Less => add_or_update_item(&mut copy, item)?,
            Ordering::Equal if lca.event_id <= item.event_id => {
                add_or_update_item(&mut copy, lca)?;
                return Ok(copy);
            }
            _ => break,
        }
    }
    internal("version history does not contains the LCA item.")
}

pub fn add_or_update_item(v: &mut VersionHistory, item: &VersionHistoryItem) -> Result<()> {
    let Some(last) = v.items.last_mut() else {
        v.items.push(*item);
        return Ok(());
    };
    if item.version < last.version {
        return internal(format!(
            "cannot update version history with a lower version {}. Last version: {}",
            item.version, last.version
        ));
    }
    if item.event_id <= last.event_id {
        return internal(format!(
            "cannot add version history with a lower event id {}. Last event id: {}",
            item.event_id, last.event_id
        ));
    }
    if item.version > last.version {
        v.items.push(*item);
    } else {
        last.event_id = item.event_id;
    }
    Ok(())
}

pub fn contains_item(v: &VersionHistory, item: &VersionHistoryItem) -> bool {
    let mut previous = FIRST_EVENT_ID - 1;
    for current in &v.items {
        match item.version.cmp(&current.version) {
            Ordering::Equal if previous < item.event_id && item.event_id <= current.event_id => {
                return true;
            }
            Ordering::Less => return false,
            _ => previous = current.event_id,
        }
    }
    false
}

/// The lowest common ancestor of two item lists.
pub fn find_lca_item(
    a: &[VersionHistoryItem],
    b: &[VersionHistoryItem],
) -> Result<VersionHistoryItem> {
    let (mut a, mut b) = (a, b);
    while let ([rest_a @ .., last_a], [rest_b @ .., last_b]) = (a, b) {
        match last_a.version.cmp(&last_b.version) {
            Ordering::Equal => {
                return Ok(if last_a.event_id > last_b.event_id {
                    *last_b
                } else {
                    *last_a
                });
            }
            Ordering::Greater => a = rest_a,
            Ordering::Less => b = rest_b,
        }
    }
    internal("version history is malformed. No joint point found.")
}

/// The best common ancestor of `remote` with any of the local histories, and the index of that
/// history. Prefers a higher event ID, then a shorter history.
///
/// Without local histories this is an error; Go panics.
pub fn find_lca_item_and_index<'a>(
    local: impl IntoIterator<Item = &'a [VersionHistoryItem]>,
    remote: &[VersionHistoryItem],
) -> Result<(VersionHistoryItem, i32)> {
    let mut best: Option<(VersionHistoryItem, i32, usize)> = None;
    for (index, items) in local.into_iter().enumerate() {
        let item = find_lca_item(items, remote)?;
        let better = best.is_none_or(|(best, _, len)| {
            item.event_id > best.event_id || item.event_id == best.event_id && items.len() < len
        });
        if better {
            best = Some((item, index as i32, items.len()));
        }
    }
    match best {
        Some((item, index, _)) => Ok((item, index)),
        None => internal("version histories are empty."),
    }
}

/// Whether one list is a continuation of the other.
pub fn in_same_branch(a: &[VersionHistoryItem], b: &[VersionHistoryItem]) -> bool {
    match (find_lca_item(a, b), a.last(), b.last()) {
        (Ok(lca), Some(last_a), Some(last_b)) => lca == *last_a || lca == *last_b,
        _ => false,
    }
}

/// Splits after the last item that the cluster with this initial failover version generated.
pub fn split_by_last_local_item(
    items: &[VersionHistoryItem],
    initial_failover_version: i64,
    failover_version_increment: i64,
) -> (&[VersionHistoryItem], &[VersionHistoryItem]) {
    let local = items
        .iter()
        .rposition(|item| item.version % failover_version_increment == initial_failover_version);
    items.split_at(local.map_or(0, |i| i + 1))
}

/// Whether events can be appended to the history after a lowest common ancestor. False for an
/// empty history; Go panics.
pub fn is_lca_appendable(v: &VersionHistory, lca: &VersionHistoryItem) -> bool {
    v.items.last() == Some(lca)
}

pub fn first_item(v: &VersionHistory) -> Result<VersionHistoryItem> {
    v.items
        .first()
        .copied()
        .map_or_else(|| internal("version history is empty."), Ok)
}

pub fn last_item(v: &VersionHistory) -> Result<VersionHistoryItem> {
    v.items
        .last()
        .copied()
        .map_or_else(|| internal("version history is empty."), Ok)
}

pub fn event_version(v: &VersionHistory, event_id: i64) -> Result<i64> {
    let last = last_item(v)?;
    v.items
        .iter()
        .find(|item| event_id <= item.event_id)
        .filter(|_| (FIRST_EVENT_ID..=last.event_id).contains(&event_id))
        .map_or_else(
            || {
                internal(format!(
                    "input event ID is not in range, eventID: {event_id}"
                ))
            },
            |item| Ok(item.version),
        )
}

pub fn compare(a: &VersionHistory, b: &VersionHistory) -> Result<Ordering> {
    Ok(compare_items(&last_item(a)?, &last_item(b)?))
}

pub fn new_histories(history: VersionHistory) -> VersionHistories {
    VersionHistories {
        current_version_history_index: 0,
        histories: vec![history],
    }
}

fn index(h: &VersionHistories, index: i32) -> Option<usize> {
    usize::try_from(index)
        .ok()
        .filter(|i| *i < h.histories.len())
}

pub fn get(h: &VersionHistories, i: i32) -> Result<&VersionHistory> {
    index(h, i).map_or_else(
        || internal("version histories index is out of range."),
        |i| Ok(&h.histories[i]),
    )
}

pub fn get_mut(h: &mut VersionHistories, i: i32) -> Result<&mut VersionHistory> {
    index(h, i).map_or_else(
        || internal("version histories index is out of range."),
        |i| Ok(&mut h.histories[i]),
    )
}

pub fn current(h: &VersionHistories) -> Result<&VersionHistory> {
    get(h, h.current_version_history_index)
}

pub fn current_mut(h: &mut VersionHistories) -> Result<&mut VersionHistory> {
    get_mut(h, h.current_version_history_index)
}

pub fn set_current_index(h: &mut VersionHistories, i: i32) -> Result<()> {
    if index(h, i).is_none() {
        return internal("invalid current version history index.");
    }
    h.current_version_history_index = i;
    Ok(())
}

/// Returns the index of an empty history, which is added if there is none.
pub fn add_empty(h: &mut VersionHistories) -> i32 {
    let existing = h.histories.iter().position(|v| v.items.is_empty());
    existing.unwrap_or_else(|| {
        h.histories.push(VersionHistory::default());
        h.histories.len() - 1
    }) as i32
}

/// Returns the index of the added history.
pub fn add(h: &mut VersionHistories, v: VersionHistory) -> Result<i32> {
    if first_item(&v)?.version != first_item(current(h)?)?.version {
        return internal("version history first item does not match.");
    }
    h.histories.push(v);
    Ok(h.histories.len() as i32 - 1)
}

/// Adds a history and makes it the current one if its last version is higher. Returns whether it
/// did, and the index. Only for event-based replication: with state-based replication a history
/// with a lower version can be the current one.
pub fn add_and_switch(h: &mut VersionHistories, v: VersionHistory) -> Result<(bool, i32)> {
    let new_version = last_item(&v)?.version;
    let index = add(h, v)?;
    let switch = new_version > last_item(current(h)?)?.version;
    if switch {
        h.current_version_history_index = index;
    }
    Ok((switch, index))
}

fn item_text(item: &VersionHistoryItem) -> String {
    let mut fields = Vec::new();
    if item.event_id != 0 {
        fields.push(format!("event_id:{}", item.event_id));
    }
    if item.version != 0 {
        fields.push(format!("version:{}", item.version));
    }
    fields.join("  ")
}

fn histories_text(histories: &VersionHistories) -> String {
    let mut fields = Vec::new();
    let index = histories.current_version_history_index;
    if index != 0 {
        fields.push(format!("current_version_history_index:{index}"));
    }
    for history in &histories.histories {
        let mut branch = Vec::new();
        if !history.branch_token.is_empty() {
            let mut token = String::new();
            for chunk in history.branch_token.utf8_chunks() {
                for character in chunk.valid().chars() {
                    if character.is_ascii() && character != '\'' {
                        token.extend(std::ascii::escape_default(character as u8).map(char::from));
                    } else {
                        token.push(character);
                    }
                }
                for &byte in chunk.invalid() {
                    token.extend(std::ascii::escape_default(byte).map(char::from));
                }
            }
            branch.push(format!("branch_token:\"{token}\""));
        }
        for item in &history.items {
            branch.push(format!("items:{{{}}}", item_text(item)));
        }
        fields.push(format!("histories:{{{}}}", branch.join("  ")));
    }
    fields.join("  ")
}

pub fn find_first_index_with_item(h: &VersionHistories, item: &VersionHistoryItem) -> Result<i32> {
    h.histories
        .iter()
        .position(|v| contains_item(v, item))
        .map_or_else(
            || {
                internal(format!(
                    "version histories does not contains given item: {}, {}",
                    item_text(item),
                    histories_text(h)
                ))
            },
            |i| Ok(i as i32),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn history(items: &[(i64, i64)]) -> VersionHistory {
        new_history(
            &b"token"[..],
            items.iter().map(|(e, v)| item(*e, *v)).collect(),
        )
    }

    #[test]
    fn items() {
        let mut v = history(&[(3, 0), (6, 4)]);
        assert!(add_or_update_item(&mut v, &item(8, 3)).is_err());
        assert!(add_or_update_item(&mut v, &item(6, 5)).is_err());
        add_or_update_item(&mut v, &item(8, 4)).unwrap();
        add_or_update_item(&mut v, &item(9, 5)).unwrap();
        assert_eq!(v, history(&[(3, 0), (8, 4), (9, 5)]));

        assert!(contains_item(&v, &item(4, 4)));
        assert!(!contains_item(&v, &item(3, 4)));
        assert!(!contains_item(&v, &item(9, 4)));
        assert!(!contains_item(&v, &item(0, 0)));

        assert_eq!(event_version(&v, 3).unwrap(), 0);
        assert_eq!(event_version(&v, 4).unwrap(), 4);
        assert!(event_version(&v, 0).is_err());
        assert!(event_version(&v, 10).is_err());
    }

    #[test]
    fn lowest_common_ancestor() {
        let local = history(&[(5, 4), (7, 6), (9, 10)]);
        let remote = history(&[(5, 4), (8, 6), (11, 12)]);
        let lca = find_lca_item(&local.items, &remote.items).unwrap();
        assert_eq!(lca, item(7, 6));
        assert!(find_lca_item(&local.items, &history(&[(3, 1)]).items).is_err());
        assert!(!in_same_branch(&local.items, &remote.items));
        assert!(in_same_branch(
            &local.items,
            &history(&[(5, 4), (6, 6)]).items
        ));

        let prefix = copy_until_lca(&local, &lca).unwrap();
        assert_eq!(prefix.items, [item(5, 4), item(7, 6)]);
        assert!(copy_until_lca(&local, &item(8, 6)).is_err());
        assert!(is_lca_appendable(&prefix, &lca));
        assert!(!is_lca_appendable(&local, &lca));

        // Equal ancestors: the shorter history wins.
        let found = find_lca_item_and_index(
            [local.items.as_slice(), prefix.items.as_slice()],
            &remote.items,
        );
        assert_eq!(found.unwrap(), (lca, 1));
    }

    #[test]
    fn split() {
        let v = history(&[(5, 1), (7, 12), (9, 21), (10, 32)]);
        let (local, remote) = split_by_last_local_item(&v.items, 1, 10);
        assert_eq!((local.len(), remote.len()), (3, 1));
        let (local, remote) = split_by_last_local_item(&v.items, 5, 10);
        assert_eq!((local.len(), remote.len()), (0, 4));
    }

    #[test]
    fn histories() {
        let mut h = new_histories(history(&[(5, 4), (7, 6)]));
        assert!(add_and_switch(&mut h, history(&[(5, 3)])).is_err());
        let lower = add_and_switch(&mut h, history(&[(6, 4)])).unwrap();
        assert_eq!(lower, (false, 1));
        let higher = add_and_switch(&mut h, history(&[(5, 4), (7, 8)])).unwrap();
        assert_eq!(higher, (true, 2));
        assert_eq!(last_item(current(&h).unwrap()).unwrap(), item(7, 8));
        assert_eq!(find_first_index_with_item(&h, &item(6, 4)).unwrap(), 1);
        assert_eq!(add_empty(&mut h), 3);
        assert_eq!(add_empty(&mut h), 3);
        assert!(set_current_index(&mut h, 4).is_err());
        assert!(get(&h, -1).is_err());
    }
}
