//! `go/common/persistence/queue_v2_util.go`, shared by every QueueV2 implementation.

use prost::Message;

use crate::error::{PersistenceError, Result};
use crate::wire::{ListQueuesNextPageToken, Queue, QueuePartition, ReadQueueMessagesNextPageToken};

pub const FIRST_QUEUE_MESSAGE_ID: i64 = 0;

/// Keeps a token for ID 0 from being empty, which clients would read as "no more pages".
const PAGE_TOKEN_PREFIX: u8 = 0;

fn token(message: &impl Message) -> Vec<u8> {
    let mut out = vec![PAGE_TOKEN_PREFIX];
    out.extend(message.encode_to_vec());
    out
}

pub fn next_read_messages_token(last_message_id: Option<i64>) -> Vec<u8> {
    last_message_id.map_or_else(Vec::new, |id| {
        token(&ReadQueueMessagesNextPageToken {
            last_read_message_id: id,
        })
    })
}

pub fn min_message_id_to_read(
    queue_type: i32,
    queue_name: &str,
    page_token: &[u8],
    queue: &Queue,
) -> Result<i64> {
    let Some((_, body)) = page_token.split_first() else {
        return Ok(partition(queue_type, queue_name, queue)?.min_message_id);
    };
    let token = ReadQueueMessagesNextPageToken::decode(body).map_err(|e| {
        PersistenceError::InvalidPersistenceRequest(format!(
            "invalid next-page token for reading queue messages: {page_token:?}: {e}"
        ))
    })?;
    Ok(token.last_read_message_id + 1)
}

pub fn next_list_queues_token(queue_number: i64) -> Vec<u8> {
    token(&ListQueuesNextPageToken {
        last_read_queue_number: queue_number,
    })
}

pub fn list_queues_offset(page_token: &[u8]) -> Result<i64> {
    let Some((_, body)) = page_token.split_first() else {
        return Ok(0);
    };
    let token = ListQueuesNextPageToken::decode(body).map_err(|e| {
        PersistenceError::InvalidPersistenceRequest(format!(
            "invalid next-page token for listing queues: {page_token:?}: {e}"
        ))
    })?;
    if token.last_read_queue_number < 0 {
        return Err(PersistenceError::InvalidPersistenceRequest(
            "negative offset for listing queues".into(),
        ));
    }
    Ok(token.last_read_queue_number)
}

pub fn partition(queue_type: i32, queue_name: &str, queue: &Queue) -> Result<QueuePartition> {
    let n = queue.partitions.len();
    match queue.partitions.get(&0) {
        Some(partition) if n == 1 => Ok(partition.clone()),
        _ => Err(PersistenceError::Internal(format!(
            "queue without single partition detected. queue with type {queue_type} and queueName \
             {queue_name} has {n} partitions, but this implementation only supports queues with 1 \
             partition. Did you downgrade your Temporal server?"
        ))),
    }
}

/// The metadata of a queue whose only partition starts at `min_message_id`.
pub fn encode_queue(min_message_id: i64) -> Vec<u8> {
    Queue {
        partitions: [(0, QueuePartition { min_message_id })].into(),
    }
    .encode_to_vec()
}

/// Whether the payload has only the fields this version knows. Go keeps unknown fields when it
/// rewrites queue metadata and prost drops them, so a rewrite must be refused if this is false.
pub fn has_only_known_fields(payload: &[u8]) -> bool {
    fn varint(b: &mut &[u8]) -> Option<u64> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let (first, rest) = b.split_first()?;
            *b = rest;
            value |= u64::from(first & 0x7f) << shift;
            if first & 0x80 == 0 {
                return Some(value);
            }
        }
        None
    }
    fn message<'a>(b: &mut &'a [u8]) -> Option<&'a [u8]> {
        let n = usize::try_from(varint(b)?).ok()?;
        if n > b.len() {
            return None;
        }
        let (head, tail) = b.split_at(n);
        *b = tail;
        Some(head)
    }
    const FIELD_1_VARINT: u64 = 1 << 3;
    const FIELD_1_MESSAGE: u64 = (1 << 3) | 2;
    const FIELD_2_MESSAGE: u64 = (2 << 3) | 2;

    fn check(mut queue: &[u8]) -> Option<()> {
        while !queue.is_empty() {
            if varint(&mut queue)? != FIELD_1_MESSAGE {
                return None;
            }
            let mut entry = message(&mut queue)?;
            while !entry.is_empty() {
                match varint(&mut entry)? {
                    FIELD_1_VARINT => {
                        varint(&mut entry)?;
                    }
                    FIELD_2_MESSAGE => {
                        let mut partition = message(&mut entry)?;
                        while !partition.is_empty() {
                            if varint(&mut partition)? != FIELD_1_VARINT {
                                return None;
                            }
                            varint(&mut partition)?;
                        }
                    }
                    _ => return None,
                }
            }
        }
        Some(())
    }
    check(payload).is_some()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeleteRange {
    pub min_message_id: i64,
    pub max_message_id: i64,
    pub new_min_message_id: i64,
    pub messages_to_delete: i64,
}

/// `None` when there is nothing to delete. The last message is never deleted, because its ID is
/// where the next enqueue continues from.
pub fn delete_range(
    last_to_delete: i64,
    min_existing: i64,
    max_existing: i64,
) -> Option<DeleteRange> {
    if last_to_delete < min_existing {
        return None;
    }
    let last = last_to_delete.min(max_existing);
    Some(DeleteRange {
        min_message_id: min_existing,
        max_message_id: last_to_delete.min(max_existing - 1),
        new_min_message_id: last + 1,
        messages_to_delete: last - min_existing + 1,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_never_empty() {
        assert_eq!(next_read_messages_token(None), Vec::<u8>::new());
        assert_eq!(next_read_messages_token(Some(0)), [0]);
        let queue = Queue::decode(encode_queue(4).as_slice()).unwrap();
        assert_eq!(min_message_id_to_read(2, "q", &[], &queue).unwrap(), 4);
        assert_eq!(min_message_id_to_read(2, "q", &[0], &queue).unwrap(), 1);
        assert_eq!(list_queues_offset(&next_list_queues_token(9)).unwrap(), 9);
        assert!(list_queues_offset(&next_list_queues_token(-1)).is_err());
    }

    #[test]
    fn unknown_fields_are_detected() {
        assert!(has_only_known_fields(&encode_queue(300)));
        // As Go writes it, with the default key present.
        assert!(has_only_known_fields(&[10, 4, 8, 0, 18, 0]));
        assert!(!has_only_known_fields(&[10, 4, 8, 0, 18, 0, 16, 1]));
        assert!(!has_only_known_fields(&[10, 6, 8, 0, 18, 2, 16, 1]));
    }

    #[test]
    fn delete_range_keeps_last_message() {
        assert_eq!(delete_range(0, 1, 5), None);
        assert_eq!(
            delete_range(10, 1, 5),
            Some(DeleteRange {
                min_message_id: 1,
                max_message_id: 4,
                new_min_message_id: 6,
                messages_to_delete: 5,
            })
        );
    }
}
